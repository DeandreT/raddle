use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use chrono::Utc;
use futures_util::stream::{FuturesUnordered, StreamExt};
use raddle::wire::Codecs;

use super::{CALLOUT_QUEUE, CalloutHandler, ModelCallout, ModelProvider};
use crate::{Claim, DeliveryKind, Error, FailureDisposition, Store};

/// A bounded receiver for the durable SQLite callout queue.
///
/// It commits each claim before awaiting the provider, then uses the
/// existing SQLite execution fence to stage the answer and settle the claim
/// in one transaction. Multiple independent receivers are not a global
/// concurrency limiter. Lease takeover may invoke the provider again.
pub struct CalloutReceiver<P> {
    store: Store,
    handler: CalloutHandler<P>,
    concurrency: NonZeroUsize,
    idle: Duration,
    running: AtomicBool,
}

impl<P: ModelProvider> CalloutHandler<P> {
    /// Builds a hosted receiver with up to 64 admitted calls in flight and
    /// an idle polling interval of 1 ms to 60 seconds.
    ///
    /// Use this receiver for the callout queue instead of registering the
    /// transaction-scoped callout handler on a `Worker`. Other worker
    /// registrations, including answer handlers, keep their own lifecycle.
    pub fn hosted(
        self,
        store: Store,
        concurrency: NonZeroUsize,
        idle: Duration,
    ) -> Result<CalloutReceiver<P>, Error> {
        if self.routes.is_empty() {
            return Err(Error::Invalid("no model response routes configured"));
        }
        if concurrency.get() > 64
            || !(Duration::from_millis(1)..=Duration::from_secs(60)).contains(&idle)
        {
            return Err(Error::Invalid("invalid hosted model receiver bounds"));
        }
        Ok(CalloutReceiver {
            store,
            handler: self,
            concurrency,
            idle,
            running: AtomicBool::new(false),
        })
    }
}

impl<P: ModelProvider> CalloutReceiver<P> {
    /// Drives the receiver until the host signals shutdown or a storage
    /// error stops it. Work beyond the configured limit stays in the durable
    /// queue. Shutdown drops pending provider futures; their unsettled
    /// claims can be recovered after lease expiry. No detached tasks remain.
    pub async fn run(&self, shutdown: impl Future<Output = ()> + Send) -> Result<(), Error> {
        if self.running.swap(true, Ordering::AcqRel) {
            return Err(Error::Invalid("model receiver already running"));
        }
        let _running = RunGuard(&self.running);
        let mut lanes: FuturesUnordered<_> = (0..self.concurrency.get())
            .map(|_| self.run_lane())
            .collect();
        tokio::select! {
            biased;
            () = shutdown => Ok(()),
            result = lanes.next() => result.unwrap_or(Ok(())),
        }
    }

    async fn run_lane(&self) -> Result<(), Error> {
        let lease = self.handler.provider_timeout + Duration::from_secs(5);
        loop {
            let claim = self
                .store
                .claim_for(DeliveryKind::Local, CALLOUT_QUEUE, 1, lease, Utc::now())
                .await?
                .pop();
            if let Some(claim) = claim {
                match self.process(&claim).await {
                    Ok(()) | Err(Error::StaleClaim) => {}
                    Err(error) => return Err(error),
                }
            } else {
                tokio::time::sleep(self.idle).await;
            }
        }
    }

    async fn process(&self, claim: &Claim) -> Result<(), Error> {
        let incoming = match claim.envelope() {
            Ok(incoming) => incoming,
            Err(_) => {
                return self
                    .store
                    .fail(claim, FailureDisposition::Reject, Utc::now())
                    .await;
            }
        };
        let callout = match Codecs::default().decode::<ModelCallout>(&incoming) {
            Ok(callout) => callout,
            Err(_) => {
                return self
                    .store
                    .fail(claim, FailureDisposition::Reject, Utc::now())
                    .await;
            }
        };
        let (result, delivery) = match self.handler.answer(callout, &incoming).await {
            Ok(answer) => answer,
            Err(disposition) => return self.store.fail(claim, disposition, Utc::now()).await,
        };

        let mut scope = self.store.execution(claim, Utc::now()).await?;
        if scope
            .stage(CALLOUT_QUEUE, claim.tenant(), &result, &[delivery])
            .await
            .is_err()
        {
            scope.rollback().await?;
            return self
                .store
                .fail(claim, FailureDisposition::Retry, Utc::now())
                .await;
        }
        scope.commit(Utc::now()).await
    }
}

struct RunGuard<'a>(&'a AtomicBool);

impl Drop for RunGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}
