//! Listener-owned admission for immediate durable companion sends.
//! Providers keep the slot private, validate both routes and bind the exact
//! assignment to their own [`crate::Scope::stage_received_exclusive`] operation.

use std::sync::{Arc, Mutex};

use raddle::{transport::TransportError, wire::Envelope};
use tokio::{
    runtime::Handle,
    sync::{oneshot, watch},
    task::JoinSet,
};

type Admission = Result<(), TransportError>;
type Admit = dyn Fn(Envelope) -> futures_util::future::BoxFuture<'static, Admission> + Send + Sync;

struct Generation {
    runtime: Handle,
    shutdown: watch::Receiver<bool>,
    stopping: watch::Receiver<bool>,
    healthy: Box<dyn Fn() -> bool + Send + Sync>,
    admit: Arc<Admit>,
    tasks: JoinSet<()>,
    failed: bool,
    closing: bool,
}

/// One provider-owned slot. Share it only within a single topology and tenant.
#[derive(Default)]
pub struct Slot(Mutex<Option<Generation>>);

/// Unique withdrawal right. An abandoned generation blocks reactivation.
#[must_use = "drain before releasing the listener assignment"]
pub struct Accepting<'a> {
    slot: &'a Slot,
    joined: bool,
}

impl Slot {
    /// Call on the attached listener's runtime after verifying its assignment.
    /// Health is a synchronous, nonblocking provider check. Both stop signals
    /// are monotonic; closing either channel also stops local issuance.
    pub fn accept<F, Fut>(
        &self,
        shutdown: watch::Receiver<bool>,
        stopping: watch::Receiver<bool>,
        healthy: impl Fn() -> bool + Send + Sync + 'static,
        admit: F,
    ) -> Result<Accepting<'_>, TransportError>
    where
        F: Fn(Envelope) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Admission> + Send + 'static,
    {
        let mut slot = self.0.lock().map_err(|_| TransportError::Transient)?;
        if slot.is_some() {
            return Err(TransportError::Rejected);
        }
        *slot = Some(Generation {
            runtime: Handle::try_current().map_err(|_| TransportError::Transient)?,
            shutdown,
            stopping,
            healthy: Box::new(healthy),
            admit: Arc::new(move |message| Box::pin(admit(message))),
            tasks: JoinSet::new(),
            failed: false,
            closing: false,
        });
        Ok(Accepting {
            slot: self,
            joined: false,
        })
    }

    /// Only `Ok(None)` permits a broker hop. Once issued, the listener owns
    /// completion even if the sender disappears. A lost reply is uncertain.
    pub async fn try_local(&self, message: &Envelope) -> Result<Option<()>, TransportError> {
        let reply = {
            let mut slot = self.0.lock().map_err(|_| TransportError::Transient)?;
            let Some(active) = slot.as_mut() else {
                return Ok(None);
            };
            if active.closing {
                return Ok(None);
            }
            while let Some(result) = active.tasks.try_join_next() {
                active.failed |= result.is_err();
            }
            if active.failed {
                return Err(TransportError::Transient);
            }
            if [&active.shutdown, &active.stopping]
                .iter()
                .any(|stop| stop.has_changed().is_err() || *stop.borrow())
                || !(active.healthy)()
            {
                return Ok(None);
            }
            let (tx, rx) = oneshot::channel();
            let admit = active.admit.clone();
            let message = message.clone();
            active.tasks.spawn_on(
                async move {
                    let _ = tx.send(admit(message).await);
                },
                &active.runtime,
            );
            rx
        };
        reply.await.map_err(|_| TransportError::Transient)??;
        Ok(Some(()))
    }
}

impl Accepting<'_> {
    /// Stop issuance before joining. A timed-out wait can be resumed on this
    /// guard. Only a clean join frees the slot for its next generation.
    pub async fn drain(&mut self) -> Admission {
        if self.joined {
            return Ok(());
        }
        std::future::poll_fn(|cx| {
            let mut slot = self.slot.0.lock().map_err(|_| TransportError::Transient)?;
            let active = slot.as_mut().ok_or(TransportError::Transient)?;
            active.closing = true;
            while let Some(result) = std::task::ready!(active.tasks.poll_join_next(cx)) {
                active.failed |= result.is_err();
            }
            if active.failed {
                return std::task::Poll::Ready(Err(TransportError::Transient));
            }
            *slot = None;
            self.joined = true;
            std::task::Poll::Ready(Ok(()))
        })
        .await
    }
}

impl Drop for Accepting<'_> {
    fn drop(&mut self) {
        if !self.joined
            && let Ok(mut slot) = self.slot.0.lock()
            && let Some(active) = slot.as_mut()
        {
            active.closing = true;
        }
    }
}

#[cfg(test)]
mod tests;
