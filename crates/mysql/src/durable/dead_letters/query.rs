use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use raddle::wire::{Envelope, EnvelopeLimits};
use sqlx::{Connection, MySql, QueryBuilder, Row, mysql::MySqlRow};
use uuid::Uuid;

use super::{
    DeadLetter, DiagnosticText, Error, FailureGroup, NativeQueue, OPERATION_TIMEOUT,
    REPLAY_SCAN_BATCH_SIZE, ReplayAction, apply_native_replay, validate_replay_audit,
};
use crate::external_tables::bounded;

/// Visibility of archived episodes in a native dead-letter query.
#[derive(Clone, Copy, Debug, Default)]
pub enum ArchiveFilter {
    /// Select unarchived records.
    #[default]
    Active,
    /// Select archived records.
    Archived,
    /// Select either state.
    Any,
}

/// Composable filters within one independently authorized native queue.
#[derive(Clone, Debug, Default)]
pub struct DeadLetterFilter {
    /// Original envelope IDs. An empty list matches nothing.
    pub ids: Option<Vec<Uuid>>,
    /// Exact native contract.
    pub contract: Option<String>,
    /// Exact stored terminal code.
    pub code: Option<String>,
    /// Exact persisted fingerprint, legacy category, or terminal-only group.
    pub group: Option<FailureGroup>,
    /// Exact or substring match against an operator-supplied diagnostic.
    pub diagnostic: Option<DiagnosticText>,
    /// Exact original header key/value pairs (all required).
    pub headers: BTreeMap<String, String>,
    /// Include failures at or after this UTC instant.
    pub failed_from: Option<DateTime<Utc>>,
    /// Include failures at or before this UTC instant.
    pub failed_until: Option<DateTime<Utc>>,
    /// Selection by persisted replay request.
    pub replayable: Option<bool>,
    /// Whether archived failures are eligible.
    pub archive: ArchiveFilter,
}

/// One query page and the total within its read snapshot.
pub struct DeadLetterPage {
    /// Episodes ordered by original envelope UUID.
    pub items: Vec<DeadLetter>,
    /// Exclusive cursor for the next page, if there were additional matches.
    pub next_after: Option<Uuid>,
    /// Total matches before paging.
    pub total: u64,
}

/// Count for one native contract and terminal code in the bound queue.
pub struct DeadLetterSummary {
    /// The original contract, if the retained envelope decoded.
    pub contract: Option<String>,
    /// The terminal code, independent of the contract.
    pub code: String,
    /// The queue endpoint these failures belong to.
    pub destination: String,
    /// Persisted diagnostic fingerprint or legacy grouping fallback.
    pub group: FailureGroup,
    /// Number of matching episodes in this group.
    pub count: u64,
}

enum Mutation<'a> {
    RequestReplay { actor: &'a str, reason: &'a str },
    Discard,
}

impl NativeQueue {
    /// Applies every filter before producing a bounded page and coherent total.
    pub async fn query_dead_letters(
        &self,
        filter: &DeadLetterFilter,
        after: Option<Uuid>,
        limit: u32,
    ) -> Result<DeadLetterPage, Error> {
        if !(1..=100).contains(&limit) {
            return Err(Error::Invalid("invalid native dead-letter page"));
        }
        let mut items = Vec::new();
        let mut more = false;
        let total = self
            .scan_dead_letters(filter, |failure, _, _| {
                if failure.id > after.unwrap_or(Uuid::nil()) {
                    if items.len() < limit as usize {
                        items.push(failure);
                    } else {
                        more = true;
                    }
                }
            })
            .await?;
        Ok(DeadLetterPage {
            next_after: items.last().filter(|_| more).map(DeadLetter::id),
            items,
            total,
        })
    }

    /// Counts by wire contract and category for the configured tenant/queue.
    pub async fn summarize_dead_letters(
        &self,
        filter: &DeadLetterFilter,
    ) -> Result<Vec<DeadLetterSummary>, Error> {
        let mut counts = BTreeMap::new();
        self.scan_dead_letters(filter, |failure, envelope, group| {
            let contract = envelope.map(|value| value.contract().to_owned());
            *counts.entry((contract, failure.code, group)).or_insert(0) += 1;
        })
        .await?;
        Ok(counts
            .into_iter()
            .map(|((contract, code, group), count)| DeadLetterSummary {
                contract,
                code,
                destination: self.destination.clone(),
                group,
                count,
            })
            .collect())
    }

    /// Marks matching active episodes for recovery in one transaction. All
    /// predicates and the guarded replay transition apply to the exact
    /// episode, not merely to a UUID carried forward from an earlier query.
    pub async fn request_replay_matching(
        &self,
        filter: &DeadLetterFilter,
        actor: &str,
        reason: &str,
    ) -> Result<u64, Error> {
        validate_replay_audit(actor, reason)?;
        self.mutate_dead_letters(filter, Mutation::RequestReplay { actor, reason })
            .await
    }

    /// Deletes the matching current terminal episodes in one transaction.
    /// Authorize discard separately from listing. Set the archive filter
    /// explicitly to discard archived episodes; replay history is retained.
    pub async fn discard_dead_letters(&self, filter: &DeadLetterFilter) -> Result<u64, Error> {
        self.mutate_dead_letters(filter, Mutation::Discard).await
    }

    async fn mutate_dead_letters(
        &self,
        filter: &DeadLetterFilter,
        mutation: Mutation<'_>,
    ) -> Result<u64, Error> {
        validate(filter)?;
        tokio::time::timeout(OPERATION_TIMEOUT, async {
            let mut connection = self.store.pool.acquire().await?;
            connection.close_on_drop();
            start_snapshot(&mut connection).await?;
            let mut tx = connection.begin().await?;
            let mut after = Uuid::nil();
            let mut affected = 0;
            loop {
                let rows = self.dead_letter_rows(filter, after, &mut tx).await?;
                let full = rows.len() == REPLAY_SCAN_BATCH_SIZE as usize;
                for row in rows {
                    after = row.try_get("envelope_id")?;
                    let envelope = decode(&row, after)?;
                    if !matches_envelope(filter, envelope.as_ref()) {
                        continue;
                    }
                    let failure = self.terminal_episode(after, row)?;
                    if !matches_time(filter, failure.failed_at()) {
                        continue;
                    }
                    let changed = match mutation {
                        Mutation::RequestReplay { actor, reason } => u64::from(
                            apply_native_replay(
                                &mut tx,
                                &self.tenant,
                                &self.destination,
                                &failure,
                                actor.as_bytes(),
                                reason.as_bytes(),
                                ReplayAction::Request,
                            )
                            .await?,
                        ),
                        Mutation::Discard => sqlx::query(
                            "DELETE FROM raddle_mysql_native_queue_items
                             WHERE tenant=? AND destination=? AND envelope_id=?
                                   AND work_state='dead' AND failure_episode=?
                                   AND failed_at <=> ? AND archive_revision=?
                                   AND (? IS NULL OR (replay_requested_at IS NOT NULL)=?)",
                        )
                        .bind(self.tenant.as_bytes())
                        .bind(self.destination.as_bytes())
                        .bind(failure.id)
                        .bind(failure.episode)
                        .bind(failure.recorded_failed_at)
                        .bind(failure.archive_revision)
                        .bind(filter.replayable)
                        .bind(filter.replayable)
                        .execute(&mut *tx)
                        .await?
                        .rows_affected(),
                    };
                    affected += changed;
                }
                if !full {
                    break;
                }
            }
            tx.commit().await?;
            Ok(affected)
        })
        .await
        .map_err(|_| Error::Timeout)?
    }

    async fn scan_dead_letters(
        &self,
        filter: &DeadLetterFilter,
        mut visit: impl FnMut(DeadLetter, Option<Envelope>, FailureGroup),
    ) -> Result<u64, Error> {
        validate(filter)?;
        tokio::time::timeout(OPERATION_TIMEOUT, async {
            let mut connection = self.store.pool.acquire().await?;
            connection.close_on_drop();
            start_snapshot(&mut connection).await?;
            let mut tx = connection.begin().await?;
            let mut total = 0;
            let mut after = Uuid::nil();
            loop {
                let rows = self.dead_letter_rows(filter, after, &mut tx).await?;
                let full = rows.len() == REPLAY_SCAN_BATCH_SIZE as usize;
                for row in rows {
                    after = row.try_get("envelope_id")?;
                    let envelope = decode(&row, after)?;
                    if matches_envelope(filter, envelope.as_ref()) {
                        let group = read_group(&row)?;
                        let failure = self.terminal_episode(after, row)?;
                        if matches_time(filter, failure.failed_at()) {
                            total += 1;
                            visit(failure, envelope, group);
                        }
                    }
                }
                if !full {
                    break;
                }
            }
            tx.commit().await?;
            Ok(total)
        })
        .await
        .map_err(|_| Error::Timeout)?
    }

    async fn dead_letter_rows(
        &self,
        filter: &DeadLetterFilter,
        after: Uuid,
        connection: &mut sqlx::MySqlConnection,
    ) -> Result<Vec<MySqlRow>, Error> {
        let mut query = QueryBuilder::<MySql>::new(
            "SELECT envelope_id, failure_episode, failed_at, failure_code, archived_at, archive_revision,
                    diagnostic_category, failure_fingerprint,
                    CASE WHEN OCTET_LENGTH(envelope)<=",
        );
        query
            .push_bind(EnvelopeLimits::default().max_bytes as u64)
            .push(
                " THEN envelope END AS envelope
                   FROM raddle_mysql_native_queue_items
                   WHERE work_state='dead' AND tenant=",
            )
            .push_bind(self.tenant.as_bytes())
            .push(" AND destination=")
            .push_bind(self.destination.as_bytes())
            .push(" AND envelope_id>")
            .push_bind(after);
        match filter.archive {
            ArchiveFilter::Active => {
                query.push(" AND archived_at IS NULL");
            }
            ArchiveFilter::Archived => {
                query.push(" AND archived_at IS NOT NULL");
            }
            ArchiveFilter::Any => {}
        }
        if let Some(ids) = &filter.ids {
            if ids.is_empty() {
                return Ok(Vec::new());
            }
            query.push(" AND envelope_id IN (");
            let mut ids_list = query.separated(", ");
            for id in ids {
                ids_list.push_bind(*id);
            }
            ids_list.push_unseparated(")");
        }
        if let Some(code) = &filter.code {
            query.push(" AND failure_code=").push_bind(code.as_bytes());
        }
        match &filter.group {
            Some(FailureGroup::Fingerprint(hash)) => {
                query
                    .push(" AND failure_fingerprint=")
                    .push_bind(hash.as_slice());
            }
            Some(FailureGroup::Category(category)) => {
                query
                    .push(" AND failure_fingerprint IS NULL AND diagnostic_category=")
                    .push_bind(category.as_bytes());
            }
            Some(FailureGroup::Code(code)) => {
                query.push(" AND failure_fingerprint IS NULL AND diagnostic_category IS NULL AND failure_code=")
                    .push_bind(code.as_bytes());
            }
            None => {}
        }
        match &filter.diagnostic {
            Some(DiagnosticText::Exact(text)) => {
                query
                    .push(" AND diagnostic_message=")
                    .push_bind(text.as_bytes());
            }
            Some(DiagnosticText::Contains(text)) => {
                query
                    .push(" AND LOCATE(")
                    .push_bind(text.as_bytes())
                    .push(", diagnostic_message)>0");
            }
            None => {}
        }
        if let Some(from) = filter.failed_from {
            query
                .push(" AND (failed_at IS NULL OR failed_at>=")
                .push_bind(from.naive_utc())
                .push(")");
        }
        if let Some(until) = filter.failed_until {
            query
                .push(" AND (failed_at IS NULL OR failed_at<=")
                .push_bind(until.naive_utc())
                .push(")");
        }
        if let Some(marked) = filter.replayable {
            query
                .push(" AND (replay_requested_at IS NOT NULL)=")
                .push_bind(marked);
        }
        Ok(query
            .push(" ORDER BY envelope_id LIMIT ")
            .push_bind(REPLAY_SCAN_BATCH_SIZE)
            .build()
            .fetch_all(connection)
            .await?)
    }
}

async fn start_snapshot(connection: &mut sqlx::MySqlConnection) -> Result<(), Error> {
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(connection)
        .await?;
    Ok(())
}

fn validate(filter: &DeadLetterFilter) -> Result<(), Error> {
    if filter
        .ids
        .as_ref()
        .is_some_and(|ids| ids.len() > 256 || ids.iter().any(Uuid::is_nil))
        || filter
            .contract
            .as_ref()
            .is_some_and(|contract| raddle::SubscriptionName::try_new(contract).is_err())
        || filter.code.as_ref().is_some_and(|code| !bounded(code, 32))
        || matches!(&filter.group, Some(FailureGroup::Category(value)) if !bounded(value, 128))
        || matches!(&filter.group, Some(FailureGroup::Code(value)) if !bounded(value, 32))
        || matches!(&filter.diagnostic, Some(DiagnosticText::Exact(value) | DiagnosticText::Contains(value)) if value.len() > 2048)
        || filter.headers.len() > 16
        || filter
            .headers
            .iter()
            .any(|(key, value)| key.is_empty() || key.len() > 64 || value.len() > 2048)
        || matches!((filter.failed_from, filter.failed_until), (Some(from), Some(until)) if from > until)
    {
        return Err(Error::Invalid("invalid native dead-letter filter"));
    }
    Ok(())
}

fn read_group(row: &MySqlRow) -> Result<FailureGroup, Error> {
    if let Some(fingerprint) = row.try_get::<Option<&[u8]>, _>("failure_fingerprint")? {
        return Ok(FailureGroup::Fingerprint(
            fingerprint.try_into().map_err(|_| Error::Conflict)?,
        ));
    }
    if let Some(category) = row.try_get::<Option<Vec<u8>>, _>("diagnostic_category")? {
        return Ok(FailureGroup::Category(
            String::from_utf8(category).map_err(|_| Error::Conflict)?,
        ));
    }
    Ok(FailureGroup::Code(
        String::from_utf8(row.try_get("failure_code")?).map_err(|_| Error::Conflict)?,
    ))
}

fn decode(row: &MySqlRow, id: Uuid) -> Result<Option<Envelope>, Error> {
    let bytes: Option<&[u8]> = row.try_get("envelope")?;
    Ok(bytes
        .and_then(|bytes| Envelope::from_slice(bytes, EnvelopeLimits::default()).ok())
        .filter(|envelope| envelope.id() == id))
}

fn matches_envelope(filter: &DeadLetterFilter, envelope: Option<&Envelope>) -> bool {
    if filter.contract.is_none() && filter.headers.is_empty() {
        return true;
    }
    envelope.is_some_and(|value| {
        filter
            .contract
            .as_ref()
            .is_none_or(|contract| value.contract() == contract)
            && filter
                .headers
                .iter()
                .all(|(key, expected)| value.headers().get(key) == Some(expected))
    })
}

fn matches_time(filter: &DeadLetterFilter, time: DateTime<Utc>) -> bool {
    filter.failed_from.is_none_or(|from| time >= from)
        && filter.failed_until.is_none_or(|until| time <= until)
}
