use std::time::Duration;

use chrono::{DateTime, NaiveDateTime, Utc};
use sqlx::{Connection, Row};
use uuid::Uuid;

use super::{Error, source_id};
use crate::{Store, external_tables::bounded};

const OPERATION_TIMEOUT: Duration = Duration::from_secs(30);

/// A payload-free view of one current terminal failure.
///
/// The identity and episode are bound to the authorized source when read.
#[derive(Debug)]
pub struct DeadLetter {
    tenant: String,
    source: String,
    source_id: u64,
    id: Uuid,
    episode: u64,
    failed_at: DateTime<Utc>,
    code: String,
}

impl DeadLetter {
    /// The original canonical message identity.
    pub fn id(&self) -> Uuid {
        self.id
    }

    /// Terminal episode for this identity within its source.
    pub fn episode(&self) -> u64 {
        self.episode
    }

    /// Database UTC time at the terminal transition.
    pub fn failed_at(&self) -> DateTime<Utc> {
        self.failed_at
    }

    /// The fixed failure classification. It contains no handler error text.
    pub fn code(&self) -> &str {
        &self.code
    }
}

impl Store {
    /// Reads a current terminal failure after the application authorizes the
    /// tenant and source. Raw quarantine occurrences are separate.
    pub async fn dead_letter(
        &self,
        tenant: &str,
        source: &str,
        id: Uuid,
    ) -> Result<Option<DeadLetter>, Error> {
        if !bounded(tenant, 128) || !bounded(source, 128) || id.is_nil() {
            return Err(Error::Invalid("invalid dead-letter lookup"));
        }
        tokio::time::timeout(OPERATION_TIMEOUT, async {
            let mut connection = self.pool.acquire().await?;
            let Some(source_id) = source_id(&mut connection, tenant, source).await? else {
                return Ok(None);
            };
            let row = sqlx::query(
                "SELECT failure_episode, failed_at, failure_code
                 FROM raddle_mysql_external_inbox
                 WHERE source_id=? AND input_id=? AND work_state='dead'",
            )
            .bind(source_id)
            .bind(id.as_bytes().as_slice())
            .fetch_optional(&mut *connection)
            .await?;
            row.map(|row| {
                let code: Vec<u8> = row.try_get("failure_code")?;
                let failed_at: NaiveDateTime = row.try_get("failed_at")?;
                Ok(DeadLetter {
                    tenant: tenant.into(),
                    source: source.into(),
                    source_id,
                    id,
                    episode: row.try_get("failure_episode")?,
                    failed_at: failed_at.and_utc(),
                    code: String::from_utf8(code).map_err(|_| Error::Conflict)?,
                })
            })
            .transpose()
        })
        .await
        .map_err(|_| Error::Timeout)?
    }

    /// Requeues exactly the confirmed terminal episode, preserving the
    /// original envelope and recording the operator audit in the same
    /// transaction. The application must authorize this action separately
    /// from reading the failure. A wrong tenant or stale episode returns false.
    ///
    /// A database error or timeout does not confirm an action's commit status.
    pub async fn replay_dead_letter(
        &self,
        tenant: &str,
        failure: &DeadLetter,
        actor: &str,
        reason: &str,
    ) -> Result<bool, Error> {
        if !bounded(tenant, 128) || !bounded(actor, 128) || !bounded(reason, 512) {
            return Err(Error::Invalid("invalid dead-letter replay audit"));
        }
        if tenant != failure.tenant {
            return Ok(false);
        }
        tokio::time::timeout(OPERATION_TIMEOUT, async {
            let mut connection = self.pool.acquire().await?;
            connection.close_on_drop();
            if source_id(&mut connection, tenant, &failure.source).await? != Some(failure.source_id)
            {
                return Ok(false);
            }
            let mut tx = connection.begin().await?;
            let id = failure.id.as_bytes().as_slice();
            let result = sqlx::query(
                "UPDATE raddle_mysql_external_inbox
                 SET work_state='ready', failed_at=NULL, failure_code=NULL
                 WHERE source_id=? AND input_id=? AND work_state='dead' AND failure_episode=?",
            )
            .bind(failure.source_id)
            .bind(id)
            .bind(failure.episode)
            .execute(&mut *tx)
            .await?;
            if result.rows_affected() == 0 {
                tx.rollback().await?;
                return Ok(false);
            }
            let audit = sqlx::query(
                "INSERT INTO raddle_mysql_inbox_replay_audit
                    (source_id,input_id,failure_episode,replayed_at,actor,reason)
                 VALUES (?,?,?,UTC_TIMESTAMP(6),?,?)",
            )
            .bind(failure.source_id)
            .bind(id)
            .bind(failure.episode)
            .bind(actor.as_bytes())
            .bind(reason.as_bytes())
            .execute(&mut *tx)
            .await?;
            if audit.rows_affected() != 1 {
                return Err(Error::Conflict);
            }
            tx.commit().await?;
            Ok(true)
        })
        .await
        .map_err(|_| Error::Timeout)?
    }
}
