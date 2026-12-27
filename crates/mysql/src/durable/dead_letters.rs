use std::time::Duration;

use chrono::{DateTime, NaiveDateTime, Utc};
use raddle::{
    SubscriptionName,
    wire::{Envelope, EnvelopeLimits},
};
use sqlx::{Connection, MySqlConnection, Row, mysql::MySqlRow};
use uuid::Uuid;

use super::{Error, source_id};
use crate::{Store, external_tables::bounded, outbox::NativeQueue};

mod archive;
mod diagnostics;
mod history;
mod query;

pub use diagnostics::{Diagnostic, DiagnosticText, FailureGroup};
pub use history::ReplayRecord;
pub use query::{ArchiveFilter, DeadLetterFilter, DeadLetterPage, DeadLetterSummary};

const OPERATION_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_PAGE_SIZE: u32 = 10;
const REPLAY_SCAN_BATCH_SIZE: u32 = 10;

#[derive(Clone, Copy)]
enum ReplayAction {
    Reopen,
    Request,
}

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
    recorded_failed_at: Option<NaiveDateTime>,
    code: String,
    archived_at: Option<DateTime<Utc>>,
    archive_revision: u64,
}

#[derive(Debug)]
enum Binding {
    External { source: String, source_id: u64 },
    Native { destination: String },
}

impl DeadLetter {
    fn from_row(tenant: &str, binding: Binding, id: Uuid, row: MySqlRow) -> Result<Self, Error> {
        let code: Vec<u8> = row.try_get("failure_code")?;
        let recorded_failed_at: Option<NaiveDateTime> = row.try_get("failed_at")?;
        let failed_at = match recorded_failed_at {
            Some(time) => time.and_utc(),
            None if matches!(binding, Binding::Native { .. }) => {
                let bytes: Option<&[u8]> = row.try_get("envelope")?;
                bytes
                    .and_then(|bytes| Envelope::from_slice(bytes, EnvelopeLimits::default()).ok())
                    .filter(|envelope| envelope.id() == id)
                    .map(|envelope| envelope.created_at())
                    .ok_or(Error::Conflict)?
            }
            None => return Err(Error::Conflict),
        };
        let (archived_at, archive_revision) = match binding {
            Binding::Native { .. } => (
                row.try_get::<Option<NaiveDateTime>, _>("archived_at")?
                    .map(|time| time.and_utc()),
                row.try_get("archive_revision")?,
            ),
            Binding::External { .. } => (None, 0),
        };
        Ok(Self {
            tenant: tenant.into(),
            binding,
            id,
            episode: row.try_get("failure_episode")?,
            failed_at,
            recorded_failed_at,
            code: String::from_utf8(code).map_err(|_| Error::Conflict)?,
            archived_at,
            archive_revision,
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

    /// Database UTC time at the terminal transition, or the legacy message
    /// creation time when no failure time was recorded.
    pub fn failed_at(&self) -> DateTime<Utc> {
        self.failed_at
    }

    /// The fixed failure classification. It contains no handler error text.
    pub fn code(&self) -> &str {
        &self.code
    }

    /// Native archive timestamp, if this episode is currently archived.
    pub fn archived_at(&self) -> Option<DateTime<Utc>> {
        self.archived_at
    }
}

/// A read-only preview of terminal episodes in one configured native queue.
///
/// The page retains its queue binding so replay uses the same store, tenant
/// and destination that produced the preview.
pub struct NativeDeadLetterPage<'queue> {
    queue: &'queue NativeQueue,
    items: Vec<DeadLetter>,
    next_after: Option<Uuid>,
}

impl NativeDeadLetterPage<'_> {
    /// The matching terminal episodes, ordered by original UUID.
    pub fn items(&self) -> &[DeadLetter] {
        &self.items
    }

    /// Exclusive UUID cursor for the next page, if another match was observed.
    pub fn next_after(&self) -> Option<Uuid> {
        self.next_after
    }

    /// Reopens the still-current episodes in this preview, and returns their UUIDs.
    ///
    /// The caller must authorize replay separately from listing. Every reopen
    /// and its audit commit in one transaction, preserving the original envelope.
    /// Stale episodes are skipped. A database error or timeout does not confirm
    /// the commit outcome.
    pub async fn replay(&self, actor: &str, reason: &str) -> Result<Vec<Uuid>, Error> {
        validate_replay_audit(actor, reason)?;
        if self.items.is_empty() {
            return Ok(Vec::new());
        }

        tokio::time::timeout(OPERATION_TIMEOUT, async {
            let mut connection = self.queue.store.pool.acquire().await?;
            connection.close_on_drop();
            let mut tx = connection.begin().await?;
            let mut reopened = Vec::with_capacity(self.items.len());
            for failure in &self.items {
                if reopen_native(
                    &mut tx,
                    &self.queue.tenant,
                    &self.queue.destination,
                    failure,
                    actor,
                    reason,
                )
                .await?
                {
                    reopened.push(failure.id);
                }
            }
            tx.commit().await?;
            Ok(reopened)
        })
        .await
        .map_err(|_| Error::Timeout)?
    }
}

impl NativeQueue {
    /// Reads a terminal failure by identity, including an archived one, for
    /// this configured tenant and destination. Authorize the binding before
    /// looking up the delivery. Active failures can use
    /// [`Store::replay_dead_letter`] to reopen this exact failure episode.
    pub async fn dead_letter(&self, id: Uuid) -> Result<Option<DeadLetter>, Error> {
        if id.is_nil() {
            return Err(Error::Invalid("invalid dead-letter lookup"));
        }
        tokio::time::timeout(OPERATION_TIMEOUT, async {
            let row = sqlx::query(
                "SELECT failure_episode, failed_at, failure_code, archived_at, archive_revision,
                        CASE WHEN failed_at IS NULL AND OCTET_LENGTH(envelope)<=? THEN envelope END AS envelope
                 FROM raddle_mysql_native_queue_items
                 WHERE tenant=? AND destination=? AND envelope_id=? AND work_state='dead'",
            )
            .bind(EnvelopeLimits::default().max_bytes as u64)
            .bind(self.tenant.as_bytes())
            .bind(self.destination.as_bytes())
            .bind(id)
            .fetch_optional(&self.store.pool)
            .await?;
            row.map(|row| self.terminal_episode(id, row)).transpose()
        })
        .await
        .map_err(|_| Error::Timeout)?
    }

    /// Lists one page of active dead letters with an exact stored failure code.
    ///
    /// Authorize this queue before listing. A page contains at most ten
    /// payload-free episodes. Start with `after = None`; continue using
    /// [`NativeDeadLetterPage::next_after`] and the same code. Pages are live
    /// reads, so start a fresh scan to see new failures at or before the cursor.
    pub async fn dead_letters_by_code(
        &self,
        code: &str,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<NativeDeadLetterPage<'_>, Error> {
        if !bounded(code, 32) || !(1..=MAX_PAGE_SIZE).contains(&limit) {
            return Err(Error::Invalid("invalid native dead-letter query"));
        }
        tokio::time::timeout(OPERATION_TIMEOUT, async {
            let rows = sqlx::query(
                "SELECT envelope_id, failure_episode, failed_at, failure_code, archived_at, archive_revision,
                        CASE WHEN failed_at IS NULL AND OCTET_LENGTH(envelope)<=? THEN envelope END AS envelope
                 FROM raddle_mysql_native_queue_items
                 WHERE tenant=? AND destination=? AND work_state='dead' AND failure_code=?
                       AND archived_at IS NULL AND envelope_id>?
                 ORDER BY envelope_id LIMIT ?",
            )
            .bind(EnvelopeLimits::default().max_bytes as u64)
            .bind(self.tenant.as_bytes())
            .bind(self.destination.as_bytes())
            .bind(code.as_bytes())
            .bind(after.unwrap_or(Uuid::nil()))
            .bind(limit + 1)
            .fetch_all(&self.store.pool)
            .await?;
            let has_more = rows.len() > limit as usize;
            let items = rows
                .into_iter()
                .take(limit as usize)
                .map(|row| self.terminal_episode(row.try_get("envelope_id")?, row))
                .collect::<Result<Vec<_>, Error>>()?;
            let next_after = items.last().filter(|_| has_more).map(DeadLetter::id);
            Ok(NativeDeadLetterPage {
                queue: self,
                items,
                next_after,
            })
        })
        .await
        .map_err(|_| Error::Timeout)?
    }

    /// Reopens all current native terminal episodes whose stored wire contract
    /// matches exactly, and returns the number committed. The caller must
    /// separately authorize all-matches replay for this configured queue.
    ///
    /// The first read establishes the selection snapshot. Only valid retained
    /// envelopes with the same UUID as their queue row can match. Each matched
    /// episode is rechecked before reopening; episodes that changed since the
    /// snapshot are skipped. The reopens and their audits commit together.
    /// The originals are ready for a worker after commit.
    ///
    /// A retry takes a fresh snapshot and can select new or newly failed
    /// episodes. A database error or timeout does not confirm the commit outcome.
    pub async fn replay_all_dead_letters_by_contract(
        &self,
        contract: &str,
        actor: &str,
        reason: &str,
    ) -> Result<u64, Error> {
        self.apply_replay_by_contract(contract, actor, reason, ReplayAction::Reopen)
            .await
    }

    /// Persists replay requests for current terminal episodes of this exact
    /// wire contract in the configured queue, without making them ready.
    ///
    /// Authorize this operation separately. The returned count is the number
    /// of newly marked episodes committed by this call. Repeating a request
    /// leaves existing marks and their audit inputs intact. Each call uses a
    /// fresh snapshot, so a newer failure episode can be marked on a later call.
    /// As with immediate replay, an error or timeout does not confirm commit.
    pub async fn request_replay_all_dead_letters_by_contract(
        &self,
        contract: &str,
        actor: &str,
        reason: &str,
    ) -> Result<u64, Error> {
        self.apply_replay_by_contract(contract, actor, reason, ReplayAction::Request)
            .await
    }

    /// Returns the committed UTC request time for this currently marked native
    /// dead letter, or `None` when there is no pending request for the UUID.
    /// Authorize read access to the configured queue before calling.
    pub async fn replay_requested_at(&self, id: Uuid) -> Result<Option<DateTime<Utc>>, Error> {
        if id.is_nil() {
            return Err(Error::Invalid("invalid dead-letter lookup"));
        }
        let marked: Option<NaiveDateTime> = tokio::time::timeout(
            OPERATION_TIMEOUT,
            sqlx::query_scalar(
                "SELECT replay_requested_at FROM raddle_mysql_native_queue_items
                 WHERE tenant=? AND destination=? AND envelope_id=? AND work_state='dead'
                       AND archived_at IS NULL AND replay_requested_at IS NOT NULL",
            )
            .bind(self.tenant.as_bytes())
            .bind(self.destination.as_bytes())
            .bind(id)
            .fetch_optional(&self.store.pool),
        )
        .await
        .map_err(|_| Error::Timeout)??;
        Ok(marked.map(|time| time.and_utc()))
    }

    /// Lists up to ten currently marked, active terminal episodes in this
    /// queue, in UUID order, without reading envelope bytes or audit inputs.
    ///
    /// Authorize read access before calling. Start with `None` and continue
    /// after the last UUID. Recovery can remove marks between pages; a fresh
    /// scan sees new marks at or before the old cursor.
    pub async fn pending_replays(
        &self,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<Vec<DeadLetter>, Error> {
        if !(1..=MAX_PAGE_SIZE).contains(&limit) {
            return Err(Error::Invalid("invalid pending replay page size"));
        }
        tokio::time::timeout(OPERATION_TIMEOUT, async {
            let rows = sqlx::query(
                "SELECT envelope_id, failure_episode, failed_at, failure_code, archived_at, archive_revision
                 FROM raddle_mysql_native_queue_items
                 WHERE tenant=? AND destination=? AND work_state='dead'
                       AND archived_at IS NULL AND replay_requested_at IS NOT NULL AND envelope_id>?
                 ORDER BY envelope_id LIMIT ?",
            )
            .bind(self.tenant.as_bytes())
            .bind(self.destination.as_bytes())
            .bind(after.unwrap_or(Uuid::nil()))
            .bind(limit)
            .fetch_all(&self.store.pool)
            .await?;
            rows.into_iter()
                .map(|row| self.terminal_episode(row.try_get("envelope_id")?, row))
                .collect()
        })
        .await
        .map_err(|_| Error::Timeout)?
    }

    /// Recovers one unlocked requested episode for this configured queue.
    ///
    /// A caller authorized to run this queue's recovery polls it separately
    /// from admission and handler execution. The original row becomes Ready,
    /// its request is consumed, and its replay audit is written in one commit.
    /// `None` means no requested row was available to lock. An error or timeout
    /// does not confirm whether an already submitted commit succeeded.
    pub async fn recover_replay_once(&self) -> Result<Option<Uuid>, Error> {
        tokio::time::timeout(OPERATION_TIMEOUT, async {
            let mut connection = self.store.pool.acquire().await?;
            connection.close_on_drop();
            let mut tx = connection.begin().await?;
            let row = sqlx::query(
                "SELECT envelope_id, failure_episode, failed_at, failure_code, archived_at, archive_revision,
                        replay_requested_by, replay_requested_reason,
                        CASE WHEN failed_at IS NULL AND OCTET_LENGTH(envelope)<=? THEN envelope END AS envelope
                 FROM raddle_mysql_native_queue_items
                 WHERE tenant=? AND destination=? AND work_state='dead'
                       AND archived_at IS NULL AND replay_requested_at IS NOT NULL
                 ORDER BY replay_requested_at, envelope_id LIMIT 1 FOR UPDATE SKIP LOCKED",
            )
            .bind(EnvelopeLimits::default().max_bytes as u64)
            .bind(self.tenant.as_bytes())
            .bind(self.destination.as_bytes())
            .fetch_optional(&mut *tx)
            .await?;
            let Some(row) = row else {
                tx.rollback().await?;
                return Ok(None);
            };
            let id = row.try_get("envelope_id")?;
            let actor: Vec<u8> = row.try_get("replay_requested_by")?;
            let reason: Vec<u8> = row.try_get("replay_requested_reason")?;
            let failure = self.terminal_episode(id, row)?;
            if !apply_native_replay(
                &mut tx,
                &self.tenant,
                &self.destination,
                &failure,
                &actor,
                &reason,
                ReplayAction::Reopen,
            )
            .await?
            {
                return Err(Error::Conflict);
            }
            tx.commit().await?;
            Ok(Some(id))
        })
        .await
        .map_err(|_| Error::Timeout)?
    }

    async fn apply_replay_by_contract(
        &self,
        contract: &str,
        actor: &str,
        reason: &str,
        action: ReplayAction,
    ) -> Result<u64, Error> {
        let contract = SubscriptionName::try_new(contract)
            .map_err(|_| Error::Invalid("invalid native dead-letter contract"))?;
        validate_replay_audit(actor, reason)?;

        tokio::time::timeout(OPERATION_TIMEOUT, async {
            let mut connection = self.store.pool.acquire().await?;
            connection.close_on_drop();
            // Keep selection fixed even when the pool's default isolation is
            // READ COMMITTED. The guarded UPDATE checks the latest row version.
            sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                .execute(&mut *connection)
                .await?;
            let mut tx = connection.begin().await?;
            let limits = EnvelopeLimits::default();
            let mut after = Uuid::nil();
            let mut affected = 0;
            loop {
                let rows = sqlx::query(
                    "SELECT envelope_id, failure_episode, failed_at, failure_code, archived_at, archive_revision,
                            CASE WHEN OCTET_LENGTH(envelope)<=? THEN envelope END AS envelope
                     FROM raddle_mysql_native_queue_items
                     WHERE tenant=? AND destination=? AND work_state='dead'
                           AND archived_at IS NULL AND envelope_id>?
                     ORDER BY envelope_id LIMIT ?",
                )
                .bind(limits.max_bytes as u64)
                .bind(self.tenant.as_bytes())
                .bind(self.destination.as_bytes())
                .bind(after)
                .bind(REPLAY_SCAN_BATCH_SIZE)
                .fetch_all(&mut *tx)
                .await?;
                let last_batch = rows.len() < REPLAY_SCAN_BATCH_SIZE as usize;
                for row in rows {
                    let id: Uuid = row.try_get("envelope_id")?;
                    after = id;
                    let bytes: Option<&[u8]> = row.try_get("envelope")?;
                    let matches = bytes
                        .and_then(|bytes| Envelope::from_slice(bytes, limits).ok())
                        .is_some_and(|envelope| {
                            envelope.id() == id && envelope.contract() == contract.as_str()
                        });
                    if !matches {
                        continue;
                    }
                    let failure = self.terminal_episode(id, row)?;
                    if apply_native_replay(
                        &mut tx,
                        &self.tenant,
                        &self.destination,
                        &failure,
                        actor.as_bytes(),
                        reason.as_bytes(),
                        action,
                    )
                    .await?
                    {
                        affected += 1;
                    }
                }
                if last_batch {
                    break;
                }
            }
            tx.commit().await?;
            Ok(affected)
        })
        .await
        .map_err(|_| Error::Timeout)?
    }

    fn terminal_episode(&self, id: Uuid, row: MySqlRow) -> Result<DeadLetter, Error> {
        DeadLetter::from_row(
            &self.tenant,
            Binding::Native {
                destination: self.destination.clone(),
            },
            id,
            row,
        )
    }
}

fn validate_replay_audit(actor: &str, reason: &str) -> Result<(), Error> {
    if !bounded(actor, 128) || !bounded(reason, 512) {
        return Err(Error::Invalid("invalid dead-letter replay audit"));
    }
    Ok(())
}

async fn reopen_native(
    tx: &mut MySqlConnection,
    tenant: &str,
    destination: &str,
    failure: &DeadLetter,
    actor: &str,
    reason: &str,
) -> Result<bool, Error> {
    apply_native_replay(
        tx,
        tenant,
        destination,
        failure,
        actor.as_bytes(),
        reason.as_bytes(),
        ReplayAction::Reopen,
    )
    .await
}

async fn apply_native_replay(
    tx: &mut MySqlConnection,
    tenant: &str,
    destination: &str,
    failure: &DeadLetter,
    actor: &[u8],
    reason: &[u8],
    action: ReplayAction,
) -> Result<bool, Error> {
    let change = match action {
        ReplayAction::Reopen => sqlx::query(
            "UPDATE raddle_mysql_native_queue_items
             SET work_state='ready', failed_at=NULL, failure_code=NULL,
                 diagnostic_category=NULL, diagnostic_message=NULL, failure_fingerprint=NULL,
                 replay_requested_at=NULL, replay_requested_by=NULL, replay_requested_reason=NULL
             WHERE tenant=? AND destination=? AND envelope_id=? AND work_state='dead'
                    AND failure_episode=? AND failed_at <=> ? AND failure_code=?
                   AND archived_at IS NULL AND archive_revision=?",
        ),
        ReplayAction::Request => sqlx::query(
            "UPDATE raddle_mysql_native_queue_items
             SET replay_requested_at=UTC_TIMESTAMP(6), replay_requested_by=?, replay_requested_reason=?
             WHERE tenant=? AND destination=? AND envelope_id=? AND work_state='dead'
                    AND failure_episode=? AND failed_at <=> ? AND failure_code=?
                   AND archived_at IS NULL AND archive_revision=? AND replay_requested_at IS NULL",
        )
        .bind(actor)
        .bind(reason),
    };
    let result = change
        .bind(tenant.as_bytes())
        .bind(destination.as_bytes())
        .bind(failure.id)
        .bind(failure.episode)
        .bind(failure.recorded_failed_at)
        .bind(failure.code.as_bytes())
        .bind(failure.archive_revision)
        .execute(&mut *tx)
        .await?;
    let changed = result.rows_affected() == 1;
    if !changed || matches!(action, ReplayAction::Request) {
        return Ok(changed);
    }
    let audit = sqlx::query(
        "INSERT INTO raddle_mysql_native_replay_audit
            (tenant,destination,envelope_id,failed_at,failure_episode,replayed_at,actor,reason)
         VALUES (?,?,?,?,?,UTC_TIMESTAMP(6),?,?)",
    )
    .bind(tenant.as_bytes())
    .bind(destination.as_bytes())
    .bind(failure.id)
    .bind(failure.failed_at.naive_utc())
    .bind(failure.episode)
    .bind(actor)
    .bind(reason)
    .execute(tx)
    .await?;
    if audit.rows_affected() != 1 {
        return Err(Error::Conflict);
    }
    Ok(true)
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
        if !bounded(tenant, 128) {
            return Err(Error::Invalid("invalid dead-letter replay audit"));
        }
        validate_replay_audit(actor, reason)?;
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
                    let reopened =
                        reopen_native(&mut tx, tenant, destination, failure, actor, reason).await?;
                    if reopened {
                        tx.commit().await?;
                    } else {
                        tx.rollback().await?;
                    }
                    return Ok(reopened);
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
