use raddle::SubscriptionName;
use raddle_postgres::Scope;
use serde::{Serialize, de::DeserializeOwned};

use super::{EffectError, Storage, StorageAction};
use crate::{BoxFuture, MessageContext};

/// Typed PostgreSQL documents in an explicitly configured collection.
///
/// Tenant and transaction come from the handler scope. The identity selector
/// supports application-specific member names without reflection. `Store`
/// and `Update` require an existing document; `Upsert` is explicit.
pub struct PostgresDocuments<T> {
    collection: SubscriptionName,
    identity: fn(&T) -> &str,
}

impl<T> PostgresDocuments<T> {
    /// Binds a stable collection and document identity selector.
    pub fn new(collection: SubscriptionName, identity: fn(&T) -> &str) -> Self {
        Self {
            collection,
            identity,
        }
    }
}

impl<T: DeserializeOwned> PostgresDocuments<T> {
    /// Loads a document by exact identity in the trusted tenant, locking it
    /// until the caller's transaction ends. Absent documents return `None`.
    pub async fn load(
        &self,
        scope: &mut Scope<'_>,
        context: &MessageContext,
        id: &str,
    ) -> Result<Option<T>, EffectError> {
        let tenant = tenant(scope, context)?;
        validate_id(id)?;
        let body = sqlx::query_scalar::<_, Vec<u8>>(
            "SELECT document FROM raddle_documents
             WHERE tenant=$1 AND collection=$2 AND document_id=$3 FOR UPDATE",
        )
        .bind(tenant)
        .bind(self.collection.as_str())
        .bind(id)
        .fetch_optional(scope.connection())
        .await
        .map_err(raddle_postgres::Error::from)?;
        body.map(|bytes| {
            serde_json::from_slice(&bytes)
                .map_err(|_| EffectError::Failed("invalid document bytes"))
        })
        .transpose()
    }

    /// Like [`Self::load`], but reports a missing required document. Use this
    /// in resource creation to stop before the handler when a record is absent.
    pub async fn require(
        &self,
        scope: &mut Scope<'_>,
        context: &MessageContext,
        id: &str,
    ) -> Result<T, EffectError> {
        self.load(scope, context, id)
            .await?
            .ok_or(EffectError::Failed("required document is missing"))
    }
}

impl<T: Serialize + Send, S> Storage<T, S> for PostgresDocuments<T> {
    fn apply<'a>(
        &'a self,
        action: StorageAction<T>,
        _: &'a mut S,
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), EffectError>> {
        Box::pin(async move {
            let (item, statement, must_exist) = match action {
                StorageAction::Nothing => return Ok(()),
                StorageAction::Delete(item) => {
                    let tenant = tenant(scope, context)?;
                    let id = (self.identity)(&item);
                    validate_id(id)?;
                    sqlx::query(
                        "DELETE FROM raddle_documents WHERE tenant=$1 AND collection=$2 AND document_id=$3",
                    )
                    .bind(tenant).bind(self.collection.as_str()).bind(id)
                    .execute(scope.connection()).await.map_err(raddle_postgres::Error::from)?;
                    return Ok(());
                }
                StorageAction::Insert(item) => (
                    item,
                    "INSERT INTO raddle_documents(tenant,collection,document_id,document)
                     VALUES($1,$2,$3,$4)",
                    false,
                ),
                StorageAction::Update(item) | StorageAction::Store(item) => (
                    item,
                    "UPDATE raddle_documents SET document=$4 WHERE tenant=$1 AND collection=$2 AND document_id=$3",
                    true,
                ),
                StorageAction::Upsert(item) => (
                    item,
                    "INSERT INTO raddle_documents(tenant,collection,document_id,document)
                     VALUES($1,$2,$3,$4) ON CONFLICT (tenant,collection,document_id) DO UPDATE
                       SET document=EXCLUDED.document",
                    false,
                ),
                _ => return Err(EffectError::Failed("unsupported document action")),
            };
            let tenant = tenant(scope, context)?;
            let id = (self.identity)(&item);
            validate_id(id)?;
            let body = serde_json::to_vec(&item)
                .map_err(|_| EffectError::Failed("cannot encode document"))?;
            if body.len() > 1_048_576 {
                return Err(EffectError::Capacity);
            }
            let result = sqlx::query(statement)
                .bind(tenant)
                .bind(self.collection.as_str())
                .bind(id)
                .bind(body)
                .execute(scope.connection())
                .await
                .map_err(raddle_postgres::Error::from)?;
            if must_exist && result.rows_affected() != 1 {
                return Err(EffectError::Failed("required document is missing"));
            }
            Ok(())
        })
    }
}

fn tenant<'a>(scope: &Scope<'_>, context: &'a MessageContext) -> Result<&'a str, EffectError> {
    let tenant = context.origin().tenant();
    if scope.tenant().is_some_and(|claimed| claimed != tenant) {
        return Err(EffectError::Failed(
            "document tenant differs from execution scope",
        ));
    }
    Ok(tenant)
}

fn validate_id(id: &str) -> Result<(), EffectError> {
    if id.is_empty() || id.len() > 128 || id.chars().any(char::is_control) {
        return Err(EffectError::Failed("invalid document identity"));
    }
    Ok(())
}
