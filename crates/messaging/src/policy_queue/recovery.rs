use super::*;
use crate::effects::EffectError;
use crate::scoped::{CommitReceipt, Failure};
use tokio::time::Instant;

// False returns the original application error to the typed policy selector.
pub(super) async fn handle<E: std::error::Error + Send + Sync + 'static>(
    hooks: &ExceptionHooks<E>,
    error: &E,
    store: &Store,
    context: &MessageContext,
    deadline: Instant,
    flush: &dyn Flush,
) -> Result<bool, AttemptFailure> {
    let outgoing = scoped::bounded::<_, E>(deadline, context, async {
        hooks
            .outgoing(error, context)
            .await
            .map_err(Failure::Effect)
    })
    .await;
    let outgoing = match outgoing {
        Ok(Some(items)) => items,
        Ok(None) | Err(Failure::Effect(EffectError::Failed(_) | EffectError::Capacity)) => {
            return Ok(false);
        }
        Err(Failure::Effect(EffectError::Cancelled)) => return Err(AttemptFailure::Cancelled),
        Err(other) => return Err(AttemptFailure::scoped(other)),
    };
    let mut scope = scoped::bounded::<_, E>(deadline, context, async {
        store.begin().await.map_err(Failure::Database)
    })
    .await
    .map_err(AttemptFailure::scoped)?;
    let mut receipt = CommitReceipt {
        tenant: context.origin().tenant().to_owned(),
        ..Default::default()
    };
    let staged = scoped::bounded::<_, E>(deadline, context, async {
        scoped::stage_outgoing(&mut scope, context, &mut receipt, outgoing).await?;
        if context.cancellation().is_cancelled() {
            return Err(Failure::Cancelled);
        }
        Ok(())
    })
    .await;
    if let Err(failure) = staged {
        scope.rollback().await.map_err(AttemptFailure::Uncertain)?;
        // Correlation can push a valid child over the wire limit. The
        // incoming parent already decoded and its typed failure still applies.
        if matches!(failure, Failure::Wire(_)) {
            return Ok(false);
        }
        return rejected(failure);
    }
    // Join COMMIT even if shutdown arrives. A failed flush leaves durable jobs.
    if let Err(error) = scope.commit(chrono::Utc::now()).await {
        return rejected::<E>(match error {
            raddle_postgres::Error::RollbackOnly => Failure::Database(error),
            _ => scoped::strict_commit_failure(error),
        });
    }
    if !matches!(
        AssertUnwindSafe(async { flush.flush(&receipt).await })
            .catch_unwind()
            .await,
        Ok(Ok(()))
    ) {
        tracing::warn!(message_id = %context.envelope().id(), "buffered recovery committed; outgoing flush is pending");
    }
    Ok(true)
}

fn rejected<E: std::error::Error + Send + Sync + 'static>(
    failure: Failure<E>,
) -> Result<bool, AttemptFailure> {
    let database = matches!(failure, Failure::Database(_));
    match AttemptFailure::scoped(failure) {
        AttemptFailure::Application(_) if database => Ok(false),
        other => Err(other),
    }
}
