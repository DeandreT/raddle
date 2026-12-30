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
    /// Selects optimistic updates for values kept beyond a transaction.
    pub fn revisioned(&self) -> RevisionedDocuments<T> {
        RevisionedDocuments(Self {
            collection: self.collection.clone(),
            identity: self.identity,
        })
    }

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
            let body = encode(&item)?;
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

fn encode<T: Serialize>(item: &T) -> Result<Vec<u8>, EffectError> {
    let body =
        serde_json::to_vec(item).map_err(|_| EffectError::Failed("cannot encode document"))?;
    if body.len() > 1_048_576 {
        return Err(EffectError::Capacity);
    }
    Ok(body)
}

/// A detached value with the original key and database-issued write precondition.
#[derive(Clone)]
pub struct RevisionedDocument<T> {
    /// Editable document. Its identity must remain unchanged.
    pub value: T,
    tenant: String,
    collection: SubscriptionName,
    id: String,
    revision: i64,
    token: uuid::Uuid,
}

impl<T> RevisionedDocument<T> {
    /// Revision observed at load, starting at one for each document lifetime.
    pub fn revision(&self) -> i64 {
        self.revision
    }
}

/// Revision-checked updates for an existing PostgreSQL document collection.
pub struct RevisionedDocuments<T>(PostgresDocuments<T>);

impl<T: DeserializeOwned> RevisionedDocuments<T> {
    /// Reads without locking. The returned snapshot can cross transactions.
    pub async fn load(
        &self,
        scope: &mut Scope<'_>,
        context: &MessageContext,
        id: &str,
    ) -> Result<Option<RevisionedDocument<T>>, EffectError> {
        let tenant = tenant(scope, context)?;
        validate_id(id)?;
        let row = sqlx::query_as::<_, (Vec<u8>, i64, uuid::Uuid)>(
            "SELECT document, revision, write_token FROM raddle_documents
             WHERE tenant=$1 AND collection=$2 AND document_id=$3",
        )
        .bind(tenant)
        .bind(self.0.collection.as_str())
        .bind(id)
        .fetch_optional(scope.connection())
        .await
        .map_err(raddle_postgres::Error::from)?;
        row.map(|(body, revision, token)| {
            Ok(RevisionedDocument {
                value: serde_json::from_slice(&body)
                    .map_err(|_| EffectError::Failed("invalid document bytes"))?,
                tenant: tenant.to_owned(),
                collection: self.0.collection.clone(),
                id: id.to_owned(),
                revision,
                token,
            })
        })
        .transpose()
    }
}

impl<T: Serialize> RevisionedDocuments<T> {
    /// Updates exactly the loaded version in this scope, returning its tentative
    /// new revision. Commit the scope and reload before editing again.
    pub async fn update(
        &self,
        scope: &mut Scope<'_>,
        context: &MessageContext,
        snapshot: RevisionedDocument<T>,
    ) -> Result<i64, EffectError> {
        let tenant = tenant(scope, context)?;
        if snapshot.tenant != tenant
            || snapshot.collection != self.0.collection
            || (self.0.identity)(&snapshot.value) != snapshot.id
        {
            return Err(EffectError::Failed("document scope or identity changed"));
        }
        sqlx::query_scalar(
            "UPDATE raddle_documents SET document=$4
             WHERE tenant=$1 AND collection=$2 AND document_id=$3
               AND revision=$5 AND write_token=$6 RETURNING revision",
        )
        .bind(tenant)
        .bind(self.0.collection.as_str())
        .bind(snapshot.id)
        .bind(encode(&snapshot.value)?)
        .bind(snapshot.revision)
        .bind(snapshot.token)
        .fetch_optional(scope.connection())
        .await
        .map_err(raddle_postgres::Error::from)?
        .ok_or(EffectError::DocumentConflict)
    }
}

impl<T: Serialize + Send, S> Storage<RevisionedDocument<T>, S> for RevisionedDocuments<T> {
    fn apply<'a>(
        &'a self,
        action: StorageAction<RevisionedDocument<T>>,
        _: &'a mut S,
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), EffectError>> {
        Box::pin(async move {
            match action {
                StorageAction::Nothing => Ok(()),
                StorageAction::Update(snapshot) | StorageAction::Store(snapshot) => {
                    self.update(scope, context, snapshot).await.map(|_| ())
                }
                _ => Err(EffectError::Failed(
                    "unsupported revisioned document action",
                )),
            }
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
