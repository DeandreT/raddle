use std::panic::AssertUnwindSafe;

use chrono::Utc;
use futures_util::FutureExt;
use raddle_postgres::{Claim, Store};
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

    pub(crate) async fn outgoing(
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
        flush: &dyn Flush,
    ) -> Result<bool, Failure<E>> {
        let outgoing = scoped::bounded(deadline, context, async {
            self.outgoing(error, context).await.map_err(Failure::Effect)
        })
        .await?;
        let Some(outgoing) = outgoing else {
            return Ok(false);
        };
        // The failed handler has already joined a proven rollback. Re-enroll
        // the same claim, so its completion and compensating messages commit
        // together and neither can survive stale custody.
        let mut scope = scoped::bounded(deadline, context, async {
            store
                .policy_execution(claim, Utc::now())
                .await
                .map_err(Failure::Database)
        })
        .await?;
        let mut receipt = CommitReceipt {
            tenant: context.origin().tenant().to_owned(),
            ..Default::default()
        };
        let staged = scoped::bounded(deadline, context, async {
            scoped::stage_outgoing(&mut scope, context, &mut receipt, outgoing).await
        })
        .await;
        if let Err(error) = staged {
            scope.rollback().await.map_err(Failure::UncertainDatabase)?;
            return Err(error);
        }
        scope.commit(Utc::now()).await.map_err(|error| {
            if matches!(
                error,
                raddle_postgres::Error::StaleClaim | raddle_postgres::Error::RollbackOnly
            ) {
                Failure::Database(error)
            } else {
                scoped::strict_commit_failure(error)
            }
        })?;
        if !matches!(
            AssertUnwindSafe(async { flush.flush(&receipt).await })
                .catch_unwind()
                .await,
            Ok(Ok(()))
        ) {
            tracing::warn!(job_id = %claim.id(), "handled exception committed; outgoing flush is pending");
        }
        Ok(true)
    }
}
