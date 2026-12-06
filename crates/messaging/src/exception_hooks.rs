use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use chrono::Utc;
use futures_util::FutureExt;
use raddle_postgres::{Claim, Scope, Store};
use tokio::time::Instant;

use crate::effects::{Effect, EffectError, Effects, IntoEffects, Outgoing};
use crate::scoped::{self, CommitReceipt, Failure, Flush};
use crate::{BoxFuture, MessageContext};

type Hook<E> = Box<
    dyn for<'a> Fn(
            &'a E,
            &'a MessageContext,
        ) -> BoxFuture<'a, Result<Option<Effects<()>>, EffectError>>
        + Send
        + Sync,
>;

/// Ordered, typed application-error hooks for a scoped policy handler.
///
/// A hook returns `None` when it does not handle the error. Returning `Some`
/// handles it and contributes outgoing effects; `Some(())` handles it without
/// publishing. Every matching hook runs before the endpoint's retry policy.
pub struct ExceptionHooks<E> {
    hooks: Vec<Hook<E>>,
}

impl<E> Default for ExceptionHooks<E> {
    fn default() -> Self {
        Self { hooks: Vec::new() }
    }
}

impl<E: std::error::Error + Send + Sync + 'static> ExceptionHooks<E> {
    /// Registers one hook. Single, optional, tuple and collection effects use
    /// the usual return budget. Inline work belongs in the original handler
    /// transaction and is not accepted from these post-rollback hooks.
    pub fn add<F, T>(&mut self, hook: F)
    where
        F: for<'a> Fn(&'a E, &'a MessageContext) -> BoxFuture<'a, Result<Option<T>, EffectError>>
            + Send
            + Sync
            + 'static,
        T: IntoEffects<()> + Send + 'static,
    {
        self.hooks.push(Box::new(move |error, context| {
            let output = hook(error, context);
            Box::pin(async move { output.await?.map(Effects::returned).transpose() })
        }));
    }

    async fn outgoing(
        &self,
        error: &E,
        context: &MessageContext,
    ) -> Result<Option<Vec<Outgoing>>, EffectError> {
        let mut matched = false;
        let mut effects = Effects::default();
        for hook in &self.hooks {
            if let Some(returned) = hook(error, context).await? {
                matched = true;
                for effect in returned.into_items() {
                    effects.push(effect)?;
                }
            }
        }
        let mut outgoing = Vec::new();
        for effect in effects.into_items() {
            match effect {
                Effect::Outgoing(intent) => outgoing.push(intent),
                Effect::Nothing => {}
                _ => {
                    return Err(EffectError::Failed(
                        "exception hooks accept only outgoing effects",
                    ));
                }
            }
        }
        Ok(matched.then_some(outgoing))
    }

    pub(crate) async fn recover(
        &self,
        error: &E,
        store: &Store,
        claim: &Claim,
        context: &MessageContext,
        deadline: Instant,
        flush: Arc<dyn Flush>,
    ) -> Result<bool, Failure<E>> {
        let Some(outgoing) = self.bounded_outgoing(error, context, deadline).await? else {
            return Ok(false);
        };
        // The failed handler has already joined a proven rollback. Re-enroll
        // the same claim, so its completion and compensating messages commit
        // together and neither can survive stale custody.
        let scope = scoped::bounded(deadline, context, async {
            store
                .policy_execution(claim, Utc::now())
                .await
                .map_err(Failure::Database)
        })
        .await?;
        let receipt = commit_outgoing::<E>(scope, context, deadline, outgoing).await?;
        if !flush_succeeded(flush.as_ref(), &receipt).await {
            tracing::warn!(job_id = %claim.id(), "handled exception committed; outgoing flush is pending");
        }
        Ok(true)
    }

    pub(crate) async fn recover_buffered(
        &self,
        error: &E,
        store: &Store,
        context: &MessageContext,
        deadline: Instant,
        flush: &dyn Flush,
    ) -> Result<bool, Failure<E>> {
        let Some(outgoing) = self.bounded_outgoing(error, context, deadline).await? else {
            return Ok(false);
        };
        if outgoing.is_empty() {
            return Ok(true);
        }
        // The queue owns the original work in memory. Only its returned
        // envelopes enter durable custody, in a fresh transaction after rollback.
        let scope = scoped::bounded(deadline, context, async {
            store.begin().await.map_err(Failure::Database)
        })
        .await?;
        let receipt = commit_outgoing::<E>(scope, context, deadline, outgoing).await?;
        if !flush_succeeded(flush, &receipt).await {
            tracing::warn!(message_id = %context.envelope().id(), "handled exception committed; outgoing flush is pending");
        }
        Ok(true)
    }

    async fn bounded_outgoing(
        &self,
        error: &E,
        context: &MessageContext,
        deadline: Instant,
    ) -> Result<Option<Vec<Outgoing>>, Failure<E>> {
        scoped::bounded(deadline, context, async {
            self.outgoing(error, context).await.map_err(Failure::Effect)
        })
        .await
    }
}

async fn commit_outgoing<E: std::error::Error + 'static>(
    mut scope: Scope<'static>,
    context: &MessageContext,
    deadline: Instant,
    outgoing: Vec<Outgoing>,
) -> Result<CommitReceipt, Failure<E>> {
    let receipt = scoped::bounded(deadline, context, async {
        scoped::stage_outgoing(&mut scope, context, outgoing).await
    })
    .await;
    let receipt = match receipt {
        Ok(receipt) => receipt,
        Err(error) => {
            scope.rollback().await.map_err(Failure::UncertainDatabase)?;
            return Err(error);
        }
    };
    scope.commit(Utc::now()).await.map_err(|error| {
        if matches!(error, raddle_postgres::Error::StaleClaim) {
            Failure::Database(error)
        } else {
            scoped::strict_commit_failure(error)
        }
    })?;
    Ok(receipt)
}

async fn flush_succeeded(flush: &dyn Flush, receipt: &CommitReceipt) -> bool {
    matches!(
        AssertUnwindSafe(async { flush.flush(receipt).await })
            .catch_unwind()
            .await,
        Ok(Ok(()))
    )
}
