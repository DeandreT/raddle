use raddle::{SubscriptionName, storage::StorageAction};
use serde::{Serialize, de::DeserializeOwned};
use uuid::Uuid;

use super::Scope;
use crate::Error;

/// On-disk typed documents enrolled in an existing SQLite scope.
pub struct Documents<T> {
    collection: SubscriptionName,
    identity: fn(&T) -> &str,
}

impl<T> Documents<T> {
    /// Constructs a collection with an explicit stable identity selector.
    pub fn new(collection: SubscriptionName, identity: fn(&T) -> &str) -> Self {
        Self {
            collection,
            identity,
        }
    }
}

impl<T: DeserializeOwned> Documents<T> {
    /// Loads `(value, revision, write_token)` for use across transactions.
    /// Keep both version fields unchanged when editing the value. The random
    /// token distinguishes independent databases and reused keys at revision one.
    pub async fn load_revisioned(
        &self,
        scope: &mut Scope<'_>,
        tenant: &str,
        id: &str,
    ) -> Result<Option<(T, i64, Uuid)>, Error> {
        validate_tenant(scope, tenant)?;
        validate_id(id)?;
        let row = sqlx::query_as::<_, (Vec<u8>, i64, Vec<u8>)>(
            "SELECT document, revision, write_token FROM raddle_documents
             JOIN raddle_document_revisions USING (tenant, collection, document_id)
             WHERE tenant=? AND collection=? AND document_id=?",
        )
        .bind(tenant)
        .bind(self.collection.as_str())
        .bind(id)
        .fetch_optional(scope.connection())
        .await?;
        row.map(|(body, revision, token)| {
            let value = serde_json::from_slice(&body)
                .map_err(|_| Error::Invalid("invalid document bytes"))?;
            let token =
                Uuid::from_slice(&token).map_err(|_| Error::Invalid("invalid document token"))?;
            Ok((value, revision, token))
        })
        .transpose()
    }

    /// Loads an optional document in the authorized tenant and current scope.
    /// A handler scope requires the supplied tenant to equal its custody tenant.
    pub async fn load(
        &self,
        scope: &mut Scope<'_>,
        tenant: &str,
        id: &str,
    ) -> Result<Option<T>, Error> {
        validate_tenant(scope, tenant)?;
        validate_id(id)?;
        let body = sqlx::query_scalar::<_, Vec<u8>>(
            "SELECT document FROM raddle_documents WHERE tenant=? AND collection=? AND document_id=?",
        )
        .bind(tenant).bind(self.collection.as_str()).bind(id)
        .fetch_optional(scope.connection()).await?;
        body.map(|bytes| {
            serde_json::from_slice(&bytes).map_err(|_| Error::Invalid("invalid document bytes"))
        })
        .transpose()
    }

    /// Loads a required document, returning a missing-document error if absent.
    pub async fn require(&self, scope: &mut Scope<'_>, tenant: &str, id: &str) -> Result<T, Error> {
        self.load(scope, tenant, id)
            .await?
            .ok_or(Error::MissingDocument)
    }
}

impl<T: Serialize> Documents<T> {
    /// Compare and update a loaded value. The new revision is provisional
    /// until commit. Reload before editing again. Conflicts poison the scope.
    pub async fn update_revisioned(
        &self,
        scope: &mut Scope<'_>,
        tenant: &str,
        snapshot: &(T, i64, Uuid),
    ) -> Result<i64, Error> {
        let operation = scope.write_operation()?;
        let result = self.compare_update(operation.scope, tenant, snapshot).await;
        operation.finish(result)
    }

    /// Apply returned Update, Store or Nothing decisions in the caller's
    /// transaction. A stale or deleted version rolls back the entire batch.
    pub async fn apply_revisioned(
        &self,
        scope: &mut Scope<'_>,
        tenant: &str,
        actions: &[StorageAction<(T, i64, Uuid)>],
    ) -> Result<(), Error> {
        let operation = scope.write_operation()?;
        let result = async {
            validate_tenant(operation.scope, tenant)?;
            if actions.len() > 256 {
                return Err(Error::Invalid("too many document actions"));
            }
            for action in actions {
                match action {
                    StorageAction::Update(snapshot) | StorageAction::Store(snapshot) => {
                        self.compare_update(operation.scope, tenant, snapshot)
                            .await?;
                    }
                    StorageAction::Nothing => (),
                    _ => return Err(Error::Invalid("unsupported revisioned document action")),
                }
            }
            Ok(())
        }
        .await;
        operation.finish(result)
    }

    async fn compare_update(
        &self,
        scope: &mut Scope<'_>,
        tenant: &str,
        (item, revision, token): &(T, i64, Uuid),
    ) -> Result<i64, Error> {
        validate_tenant(scope, tenant)?;
        let id = (self.identity)(item);
        validate_id(id)?;
        let result = sqlx::query(
            "UPDATE raddle_documents SET document=?4
             WHERE tenant=?1 AND collection=?2 AND document_id=?3
             AND EXISTS (SELECT 1 FROM raddle_document_revisions
                         WHERE tenant=?1 AND collection=?2 AND document_id=?3
                         AND revision=?5 AND write_token=?6)",
        )
        .bind(tenant)
        .bind(self.collection.as_str())
        .bind(id)
        .bind(encode(item)?)
        .bind(*revision)
        .bind(token.as_bytes().as_slice())
        .execute(scope.connection())
        .await?;
        if result.rows_affected() != 1 {
            return Err(Error::DocumentConflict);
        }
        Ok(revision + 1)
    }

    /// Applies a bounded ordered list of typed decisions on the caller's SQL
    /// transaction. A failure or a cancelled borrowed future makes the scope
    /// rollback-only, including prior decisions and staged outgoing deliveries.
    pub async fn apply(
        &self,
        scope: &mut Scope<'_>,
        tenant: &str,
        actions: &[StorageAction<T>],
    ) -> Result<(), Error> {
        let operation = scope.write_operation()?;
        let result = async {
            validate_tenant(operation.scope, tenant)?;
            if actions.len() > 256 {
                return Err(Error::Invalid("too many document actions"));
            }
            for action in actions {
                self.apply_one(operation.scope, tenant, action).await?;
            }
            Ok(())
        }
        .await;
        operation.finish(result)
    }

    async fn apply_one(
        &self,
        scope: &mut Scope<'_>,
        tenant: &str,
        action: &StorageAction<T>,
    ) -> Result<(), Error> {
        let (item, sql, require_existing) = match action {
            StorageAction::Insert(item) => (
                item, "INSERT INTO raddle_documents(tenant,collection,document_id,document) VALUES(?,?,?,?)", false,
            ),
            StorageAction::Update(item) | StorageAction::Store(item) => (
                item, "UPDATE raddle_documents SET document=?4 WHERE tenant=?1 AND collection=?2 AND document_id=?3", true,
            ),
            StorageAction::Upsert(item) => (
                item, "INSERT INTO raddle_documents(tenant,collection,document_id,document) VALUES(?,?,?,?)
                       ON CONFLICT (tenant,collection,document_id) DO UPDATE SET document=excluded.document", false,
            ),
            StorageAction::Delete(item) => {
                let id = (self.identity)(item);
                validate_id(id)?;
                sqlx::query("DELETE FROM raddle_documents WHERE tenant=? AND collection=? AND document_id=?")
                    .bind(tenant).bind(self.collection.as_str()).bind(id)
                    .execute(scope.connection()).await?;
                return Ok(());
            }
            StorageAction::Nothing => return Ok(()),
            _ => return Err(Error::Invalid("unsupported document action")),
        };
        let id = (self.identity)(item);
        validate_id(id)?;
        let bytes = encode(item)?;
        let result = sqlx::query(sql)
            .bind(tenant)
            .bind(self.collection.as_str())
            .bind(id)
            .bind(bytes)
            .execute(scope.connection())
            .await?;
        if require_existing && result.rows_affected() != 1 {
            return Err(Error::MissingDocument);
        }
        Ok(())
    }
}

fn encode(item: &impl Serialize) -> Result<Vec<u8>, Error> {
    let bytes = serde_json::to_vec(item).map_err(|_| Error::Invalid("cannot encode document"))?;
    if bytes.len() > 1_048_576 {
        return Err(Error::Invalid("document exceeds the byte limit"));
    }
    Ok(bytes)
}

fn validate_tenant(scope: &Scope<'_>, tenant: &str) -> Result<(), Error> {
    if tenant.is_empty()
        || tenant.len() > 128
        || scope.tenant().is_some_and(|claimed| claimed != tenant)
    {
        return Err(Error::Invalid("invalid document tenant"));
    }
    Ok(())
}

fn validate_id(id: &str) -> Result<(), Error> {
    if id.is_empty() || id.len() > 128 || id.chars().any(char::is_control) {
        return Err(Error::Invalid("invalid document identity"));
    }
    Ok(())
}
