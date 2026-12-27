use std::{future::Future, pin::Pin, sync::Arc};

use raddle::{
    SubscriptionName,
    wire::{Codecs, Envelope, WireMessage},
};
use serde::{Serialize, de::DeserializeOwned};
use uuid::Uuid;

use super::{Error, HandlerFailure, Scope, Worker};

pub(super) const SAGA_ID_HEADER: &str = "saga-id";

/// JSON state for one named saga kind within an authorized tenant.
pub trait SagaState: Serialize + DeserializeOwned + Send + 'static {
    /// Stable saga kind, independent of the Rust type name.
    const NAME: &'static str;
}

/// State disposition after a successful registered saga handler.
pub enum SagaTransition<S> {
    /// Insert a new instance or update the one locked by the handler.
    Save(S),
    /// Delete existing state, or finish without persisting a new instance.
    Complete,
}

/// A transition using the same InnoDB transaction as recipient settlement.
pub type SagaFuture<'scope, S> =
    Pin<Box<dyn Future<Output = Result<SagaTransition<S>, HandlerFailure>> + Send + 'scope>>;

impl Worker {
    /// Registers a typed saga handler on this worker's configured recipient.
    ///
    /// The application extracts a non-nil correlation UUID from the decoded
    /// message. The store uses the trusted worker tenant, saga kind and
    /// correlation UUID, independently of envelope routing headers.
    ///
    /// The handler receives the locked state or `None` and chooses whether to
    /// start, save or finish. Completion removes stored state; a subsequent
    /// message for this correlation sees `None`. State changes and handler
    /// InnoDB writes commit with successful inbox settlement. A rejection
    /// rolls them back under the normal durable recipient policy.
    pub fn handle_saga<M, S, C, F>(
        &mut self,
        codecs: Codecs,
        correlate: C,
        handle: F,
    ) -> Result<(), Error>
    where
        M: WireMessage,
        S: SagaState,
        C: Fn(&M) -> Uuid + Send + Sync + 'static,
        F: for<'scope> Fn(M, Option<S>, Scope<'scope>) -> SagaFuture<'scope, S>
            + Send
            + Sync
            + 'static,
    {
        self.register_saga(
            codecs,
            move |message, _| Some(correlate(message)),
            handle,
            false,
        )
    }

    /// Registers a typed saga with an explicit identity selector. Returning
    /// `None` selects the incoming `saga-id` if it is a non-nil UUID.
    /// A selector can also use the envelope ID explicitly. The worker's
    /// trusted tenant always scopes the state. Cascades staged by this
    /// registration inherit the resolved ID when they omit the header.
    pub fn handle_saga_with_identity<M, S, C, F>(
        &mut self,
        codecs: Codecs,
        correlate: C,
        handle: F,
    ) -> Result<(), Error>
    where
        M: WireMessage,
        S: SagaState,
        C: Fn(&M, &Envelope) -> Option<Uuid> + Send + Sync + 'static,
        F: for<'scope> Fn(M, Option<S>, Scope<'scope>) -> SagaFuture<'scope, S>
            + Send
            + Sync
            + 'static,
    {
        self.register_saga(codecs, correlate, handle, true)
    }

    fn register_saga<M, S, C, F>(
        &mut self,
        codecs: Codecs,
        correlate: C,
        handle: F,
        inherit_saga_id: bool,
    ) -> Result<(), Error>
    where
        M: WireMessage,
        S: SagaState,
        C: Fn(&M, &Envelope) -> Option<Uuid> + Send + Sync + 'static,
        F: for<'scope> Fn(M, Option<S>, Scope<'scope>) -> SagaFuture<'scope, S>
            + Send
            + Sync
            + 'static,
    {
        SubscriptionName::try_new(S::NAME).map_err(|_| Error::Invalid("invalid saga kind"))?;
        let handle = Arc::new(handle);
        self.handle::<M, _>(codecs, move |message, mut scope| {
            let envelope = scope.envelope();
            let id = correlate(&message, envelope).or_else(|| {
                envelope
                    .headers()
                    .get(SAGA_ID_HEADER)
                    .and_then(|id| Uuid::parse_str(id).ok())
            });
            let handle = Arc::clone(&handle);
            Box::pin(async move {
                let id = id.filter(|id| !id.is_nil()).ok_or(HandlerFailure::Reject)?;
                // The handler may write business DML, but it cannot release the
                // state lock or settle its inbox row independently.
                let tenant = scope.tenant().as_bytes().to_vec();
                let kind = S::NAME.as_bytes();
                let state: Option<String> = sqlx::query_scalar(
                    "SELECT CAST(state AS CHAR CHARACTER SET utf8mb4) FROM raddle_mysql_sagas
                     WHERE tenant=? AND kind=? AND correlation_id=? FOR UPDATE",
                )
                .bind(&tenant)
                .bind(kind)
                .bind(id)
                .fetch_optional(scope.connection())
                .await?;
                let existing = state.is_some();
                let state = state
                    .map(|json| serde_json::from_str::<S>(&json))
                    .transpose()
                    .map_err(|error| sqlx::Error::Decode(Box::new(error)))?;
                scope.saga_id = inherit_saga_id.then_some(id);
                let transition = handle(message, state, scope.reborrow()).await?;
                match transition {
                    SagaTransition::Save(state) => {
                        let json = serde_json::to_string(&state)
                            .map_err(|error| sqlx::Error::Encode(Box::new(error)))?;
                        let statement = if existing {
                            "UPDATE raddle_mysql_sagas SET state=?
                             WHERE tenant=? AND kind=? AND correlation_id=?"
                        } else {
                            "INSERT INTO raddle_mysql_sagas (state,tenant,kind,correlation_id)
                             VALUES (?,?,?,?)"
                        };
                        sqlx::query(statement)
                            .bind(json)
                            .bind(&tenant)
                            .bind(kind)
                            .bind(id)
                            .execute(scope.connection())
                            .await?;
                    }
                    SagaTransition::Complete if existing => {
                        sqlx::query(
                            "DELETE FROM raddle_mysql_sagas
                             WHERE tenant=? AND kind=? AND correlation_id=?",
                        )
                        .bind(&tenant)
                        .bind(kind)
                        .bind(id)
                        .execute(scope.connection())
                        .await?;
                    }
                    SagaTransition::Complete => {}
                }
                Ok(())
            })
        })
    }
}
