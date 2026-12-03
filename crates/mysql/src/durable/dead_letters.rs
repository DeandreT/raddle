use std::time::Duration;

use chrono::{DateTime, NaiveDateTime, Utc};
use sqlx::{Connection, Row, mysql::MySqlRow};
use uuid::Uuid;

use super::{Error, source_id};
use crate::{Store, external_tables::bounded, outbox::NativeQueue};

const OPERATION_TIMEOUT: Duration = Duration::from_secs(30);

/// A payload-free view of one current terminal failure.
///
/// The identity and episode are bound to the authorized inbox when read.
#[derive(Debug)]
pub struct DeadLetter {
    tenant: String,
    binding: Binding,
    id: Uuid,
    episode: u64,
    failed_at: DateTime<Utc>,
    code: String,
}

#[derive(Debug)]
enum Binding {
    External { source: String, source_id: u64 },
    Native { destination: String },
}

impl DeadLetter {
    fn from_row(tenant: &str, binding: Binding, id: Uuid, row: MySqlRow) -> Result<Self, Error> {
        let code: Vec<u8> = row.try_get("failure_code")?;
        let failed_at: NaiveDateTime = row.try_get("failed_at")?;
        Ok(Self {
            tenant: tenant.into(),
            binding,
            id,
            episode: row.try_get("failure_episode")?,
            failed_at: failed_at.and_utc(),
            code: String::from_utf8(code).map_err(|_| Error::Conflict)?,
        })
    }

    /// The original canonical message identity.
    pub fn id(&self) -> Uuid {
        self.id
    }

    /// Terminal episode for this identity within its inbox.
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

impl NativeQueue {
    /// Reads a terminal failure for this configured tenant and destination.
    /// Authorize the binding before looking up the delivery. Use
    /// [`Store::replay_dead_letter`] to reopen this exact failure episode.
    pub async fn dead_letter(&self, id: Uuid) -> Result<Option<DeadLetter>, Error> {
        if id.is_nil() {
            return Err(Error::Invalid("invalid dead-letter lookup"));
        }
        tokio::time::timeout(OPERATION_TIMEOUT, async {
            let row = sqlx::query(
                "SELECT failure_episode, failed_at, failure_code
                 FROM raddle_mysql_native_queue_items
                 WHERE tenant=? AND destination=? AND envelope_id=? AND work_state='dead'",
            )
            .bind(self.tenant.as_bytes())
            .bind(self.destination.as_bytes())
            .bind(id)
            .fetch_optional(&self.store.pool)
            .await?;
            row.map(|row| {
                DeadLetter::from_row(
                    &self.tenant,
                    Binding::Native {
                        destination: self.destination.clone(),
                    },
                    id,
                    row,
                )
            })
            .transpose()
        })
        .await
        .map_err(|_| Error::Timeout)?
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
                DeadLetter::from_row(
                    tenant,
                    Binding::External {
                        source: source.into(),
                        source_id,
                    },
                    id,
                    row,
                )
            })
            .transpose()
        })
        .await
        .map_err(|_| Error::Timeout)?
    }

    /// Returns exactly the confirmed external or native terminal episode to
    /// the same inbox, preserving the original envelope and recording the
    /// operator audit in the same transaction. The application must authorize
    /// this action separately from reading the failure. A wrong tenant or
    /// stale failure returns false.
    ///
    /// A native selection is value-based: replay checks the current failure
    /// in this store, but matching values do not prove which database the
    /// selection came from. Use the store for the authorized queue.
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
            if let Binding::External { source, source_id: expected } = &failure.binding
                && source_id(&mut connection, tenant, source).await? != Some(*expected)
            {
                return Ok(false);
            }
            let mut tx = connection.begin().await?;
            let (reopen, audit) = match &failure.binding {
                Binding::External { source_id, .. } => (
                    sqlx::query(
                        "UPDATE raddle_mysql_external_inbox
                         SET work_state='ready', failed_at=NULL, failure_code=NULL
                         WHERE source_id=? AND input_id=? AND work_state='dead' AND failure_episode=?",
                    )
                    .bind(*source_id)
                    .bind(failure.id),
                    sqlx::query(
                        "INSERT INTO raddle_mysql_inbox_replay_audit
                            (source_id,input_id,failure_episode,replayed_at,actor,reason)
                         VALUES (?,?,?,UTC_TIMESTAMP(6),?,?)",
                    )
                    .bind(*source_id)
                    .bind(failure.id),
                ),
                Binding::Native { destination } => {
                    let destination = destination.as_bytes();
                    let current_failed_at: Option<NaiveDateTime> = sqlx::query_scalar(
                        "SELECT failed_at FROM raddle_mysql_native_queue_items
                         WHERE tenant=? AND destination=? AND envelope_id=? AND work_state='dead'
                               AND failure_episode=? AND failed_at=? AND failure_code=?
                         FOR UPDATE",
                    )
                    .bind(tenant.as_bytes())
                    .bind(destination)
                    .bind(failure.id)
                    .bind(failure.episode)
                    .bind(failure.failed_at.naive_utc())
                    .bind(failure.code.as_bytes())
                    .fetch_optional(&mut *tx)
                    .await?;
                    let Some(current_failed_at) = current_failed_at else {
                        tx.rollback().await?;
                        return Ok(false);
                    };

                    (
                        sqlx::query(
                            "UPDATE raddle_mysql_native_queue_items
                             SET work_state='ready', failed_at=NULL, failure_code=NULL
                             WHERE tenant=? AND destination=? AND envelope_id=? AND work_state='dead'
                                   AND failure_episode=?",
                        )
                        .bind(tenant.as_bytes())
                        .bind(destination)
                        .bind(failure.id),
                        sqlx::query(
                            "INSERT INTO raddle_mysql_native_replay_audit
                                (tenant,destination,envelope_id,failed_at,failure_episode,replayed_at,actor,reason)
                             VALUES (?,?,?,?,?,UTC_TIMESTAMP(6),?,?)",
                        )
                        .bind(tenant.as_bytes())
                        .bind(destination)
                        .bind(failure.id)
                        .bind(current_failed_at),
                    )
                }
            };
            let result = reopen.bind(failure.episode).execute(&mut *tx).await?;
            if result.rows_affected() == 0 {
                tx.rollback().await?;
                return Ok(false);
            }
            let audit = audit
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
