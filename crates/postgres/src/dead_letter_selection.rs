use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::{Postgres, QueryBuilder, Row};
use uuid::Uuid;

use crate::dead_letter_archive::change_archive_locked;
use crate::dead_letter_history::{classifier, valid_group};
use crate::dead_letters::{bounded, discard_locked, readable_envelope};
use crate::store::{lock_replay_quota, pending_count, replay_locked};
use crate::{DiagnosticFilter, Error, FailureFingerprint, Store};

/// Time field used by the half-open summary window.
#[derive(Clone, Copy, Default)]
pub enum DeadLetterTime {
    /// Recorded terminal transition; a legacy row falls back to its sent time.
    #[default]
    Failure,
    /// Creation time in the validated retained envelope.
    Sent,
}

/// Archive visibility for a bounded dead-letter summary.
#[derive(Clone, Copy, Default)]
pub enum DeadLetterArchiveFilter {
    /// Include only ordinary dead letters.
    #[default]
    Active,
    /// Include only archived dead letters.
    Archived,
    /// Include both ordinary and archived dead letters.
    Any,
}

impl DeadLetterArchiveFilter {
    fn predicate(self) -> &'static str {
        match self {
            Self::Active => " AND j.archived_at IS NULL",
            Self::Archived => " AND j.archived_at IS NOT NULL",
            Self::Any => "",
        }
    }
}

/// Filters for one bounded page of current dead letters. Filters intersect.
pub struct DeadLetterSelection<'a> {
    /// Exclusive live job sequence cursor; zero starts the scan.
    pub after: i64,
    /// Candidate budget, from one through ten.
    pub limit: u32,
    /// Optional exact destination alias.
    pub destination: Option<&'a str>,
    /// Optional exact native wire contract.
    pub contract: Option<&'a str>,
    /// Optional exact native failure classifier.
    pub failure_group: Option<&'a str>,
    /// Optional exact application header name and value.
    pub header: Option<(&'a str, &'a str)>,
    /// Optional message-ID subset, at most 100 IDs. Empty means unfiltered.
    pub message_ids: &'a [Uuid],
    /// Optional replay eligibility filter. Expired and unresolved policy attempts are ineligible.
    pub replayable: Option<bool>,
    /// Time field used for filtering.
    pub time: DeadLetterTime,
    /// Inclusive lower bound.
    pub from: Option<DateTime<Utc>>,
    /// Exclusive upper bound.
    pub until: Option<DateTime<Utc>>,
}

impl Default for DeadLetterSelection<'_> {
    fn default() -> Self {
        Self {
            after: 0,
            limit: 10,
            destination: None,
            contract: None,
            failure_group: None,
            header: None,
            message_ids: &[],
            replayable: None,
            time: DeadLetterTime::Failure,
            from: None,
            until: None,
        }
    }
}

impl DeadLetterSelection<'_> {
    fn narrowed(&self) -> bool {
        self.destination.is_some()
            || self.contract.is_some()
            || self.failure_group.is_some()
            || self.header.is_some()
            || !self.message_ids.is_empty()
            || self.replayable.is_some()
            || self.from.is_some()
            || self.until.is_some()
    }

    fn validate(&self, tenant: &str) -> Result<(), Error> {
        if !bounded(tenant, 128)
            || !(1..=10).contains(&self.limit)
            || self.after < 0
            || self.destination.is_some_and(|s| !bounded(s, 128))
            || self.contract.is_some_and(|s| !bounded(s, 128))
            || self.failure_group.is_some_and(|s| !valid_group(s))
            || self.header.is_some_and(|(name, value)| {
                name.is_empty()
                    || name.len() > 64
                    || !name.bytes().all(|byte| {
                        byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-'
                    })
                    || value.len() > 2048
            })
            || self.message_ids.len() > 100
            || self.message_ids.iter().any(Uuid::is_nil)
            || self
                .from
                .zip(self.until)
                .is_some_and(|(from, until)| from >= until)
        {
            return Err(Error::Invalid("invalid dead-letter selection"));
        }
        Ok(())
    }
}

/// Payload-free count for one destination/contract/classifier intersection.
#[derive(Debug, Serialize)]
pub struct DeadLetterSummaryCount {
    /// Configured destination.
    pub destination: String,
    /// Canonical contract, when the retained envelope was readable.
    pub contract: Option<String>,
    /// Native terminal code or unclassified. Diagnostic summaries instead
    /// prefix keys with `fingerprint:` or `code:` for legacy failures.
    pub failure_group: String,
    /// Matching jobs in this page.
    pub count: u32,
}

#[derive(Serialize)]
struct SelectedJob {
    id: Uuid,
    #[serde(skip_serializing_if = "Option::is_none")]
    archived_at: Option<DateTime<Utc>>,
    #[serde(skip)]
    generation: i64,
    #[serde(skip)]
    episode: Option<i64>,
}

/// Payload-free preview with an exact, store-bound set of observed job episodes.
#[derive(Serialize)]
pub struct DeadLetterSummaryPage {
    /// Counts for this candidate page. Accumulate pages for a full scan.
    pub groups: Vec<DeadLetterSummaryCount>,
    /// Number of matches in this candidate page.
    pub matched: u32,
    /// Number of unreadable envelopes examined in this candidate page.
    pub unreadable: u32,
    /// Exclusive next cursor, even when the current page has no matches.
    pub next_after: Option<i64>,
    #[serde(skip)]
    store: Store,
    #[serde(skip)]
    tenant: String,
    #[serde(skip)]
    targeted: bool,
    #[serde(skip)]
    replayable: Option<bool>,
    #[serde(rename = "targets")]
    selected: Vec<SelectedJob>,
}

/// Explicit bounded operator action on a preview, without deleting payloads or history.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeadLetterAction {
    /// Requeue the original identity under the normal admission quota and audit.
    Replay,
    /// Retire the job as an audited terminal tombstone.
    Discard,
    /// Hide a dead letter from ordinary reads and replay while retaining custody.
    Archive,
    /// Make an archived dead letter visible again without replaying it.
    Restore,
}

/// Result of applying one confirmed preview. On SQL or commit error, no count is asserted.
#[derive(Debug, Serialize)]
pub struct DeadLetterActionCount {
    /// Confirmed rows changed and audited.
    pub changed: u32,
    /// Stale, unavailable, locked, expired or policy-fenced rows left alone.
    pub unchanged: u32,
}

impl Store {
    /// Summarizes current dead letters under an independently authorized tenant.
    ///
    /// Reads at most ten envelopes on each call. SQL applies tenant, cursor,
    /// destination, and ID predicates; remaining predicates run only inside that
    /// candidate page. No snapshot is held across calls.
    pub async fn summarize_dead_letters(
        &self,
        tenant: &str,
        filter: &DeadLetterSelection<'_>,
    ) -> Result<DeadLetterSummaryPage, Error> {
        self.summarize_dead_letters_in(tenant, filter, DeadLetterArchiveFilter::Active)
            .await
    }

    /// Runs the same bounded summary with an explicit archive visibility filter.
    /// Archived items are never replayable. Viewing them requires the same
    /// independently authorized tenant as viewing the ordinary dead letters.
    pub async fn summarize_dead_letters_in(
        &self,
        tenant: &str,
        filter: &DeadLetterSelection<'_>,
        archive: DeadLetterArchiveFilter,
    ) -> Result<DeadLetterSummaryPage, Error> {
        self.summary_page(tenant, filter, archive, None).await
    }

    /// Groups by diagnostic fingerprint, falling back to the terminal code.
    /// `filter.failure_group` still tests the original terminal code. The
    /// diagnostic predicates apply to the latest episode inside each bounded
    /// candidate page; follow `next_after` even when the page is empty.
    /// The summary never returns diagnostic messages.
    pub async fn summarize_dead_letters_with_diagnostics(
        &self,
        tenant: &str,
        filter: &DeadLetterSelection<'_>,
        archive: DeadLetterArchiveFilter,
        diagnostics: DiagnosticFilter<'_>,
    ) -> Result<DeadLetterSummaryPage, Error> {
        diagnostics.validate()?;
        self.summary_page(tenant, filter, archive, Some(diagnostics))
            .await
    }

    async fn summary_page(
        &self,
        tenant: &str,
        filter: &DeadLetterSelection<'_>,
        archive: DeadLetterArchiveFilter,
        diagnostics: Option<DiagnosticFilter<'_>>,
    ) -> Result<DeadLetterSummaryPage, Error> {
        filter.validate(tenant)?;
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        sqlx::query("SET LOCAL statement_timeout='2s'")
            .execute(&mut *tx)
            .await?;
        let mut candidates = QueryBuilder::<Postgres>::new(
            "SELECT j.id,j.message_id,j.sequence,j.destination,j.envelope,j.generation,j.archived_at,
                    j.last_error,history.sequence AS episode,history.failed_at,history.failure_group AS recorded_group,
                    (j.archived_at IS NULL AND (j.expires_at IS NULL OR j.expires_at>statement_timestamp()) AND NOT EXISTS (
                         SELECT 1 FROM raddle_policy_attempts p WHERE p.job_id=j.id AND p.uncertain
                    )) AS replayable",
        );
        if diagnostics.is_some() {
            candidates.push(",history.failure_fingerprint,history.diagnostic_message");
        }
        candidates.push(
            " FROM raddle_jobs j LEFT JOIN LATERAL (
                 SELECT h.sequence,h.failed_at,h.failure_group",
        );
        if diagnostics.is_some() {
            candidates.push(",h.failure_fingerprint,h.diagnostic_message");
        }
        candidates.push(
            " FROM raddle_dead_letter_history h
                 WHERE h.tenant=j.tenant AND h.job_id=j.id ORDER BY h.sequence DESC LIMIT 1
             ) history ON TRUE
             WHERE j.status='dead' AND j.tenant=",
        );
        candidates
            .push_bind(tenant)
            .push(archive.predicate())
            .push(" AND j.sequence>")
            .push_bind(filter.after);
        if let Some(destination) = filter.destination {
            candidates
                .push(" AND j.destination=")
                .push_bind(destination);
        }
        if !filter.message_ids.is_empty() {
            candidates
                .push(" AND j.message_id=ANY(")
                .push_bind(filter.message_ids)
                .push(")");
        }
        // Include only a lightweight lookahead separately, without allocating an eleventh envelope.
        let mut remaining = QueryBuilder::<Postgres>::new(
            "SELECT EXISTS(SELECT 1 FROM raddle_jobs j WHERE j.status='dead' AND j.tenant=",
        );
        candidates
            .push(" ORDER BY j.sequence LIMIT ")
            .push_bind(i64::from(filter.limit));
        let rows = candidates.build().fetch_all(&mut *tx).await?;
        let mut last = filter.after;
        let mut groups = BTreeMap::new();
        let mut selected = Vec::new();
        let mut unreadable = 0;
        for row in rows {
            last = row.try_get("sequence")?;
            let code: Option<&str> = row.try_get("last_error")?;
            let recorded_group: Option<&str> = row.try_get("recorded_group")?;
            let group = recorded_group.unwrap_or_else(|| classifier(code));
            let replayable: bool = row.try_get("replayable")?;
            if filter
                .failure_group
                .is_some_and(|expected| expected != group)
                || filter
                    .replayable
                    .is_some_and(|expected| expected != replayable)
            {
                continue;
            }
            let summary_key = if let Some(diagnostics) = diagnostics {
                let fingerprint = row
                    .try_get::<Option<&[u8]>, _>("failure_fingerprint")?
                    .map(|bytes| {
                        bytes
                            .try_into()
                            .map(FailureFingerprint)
                            .map_err(|_| Error::Invalid("invalid stored failure fingerprint"))
                    })
                    .transpose()?;
                if !diagnostics.matches(fingerprint, row.try_get("diagnostic_message")?) {
                    continue;
                }
                fingerprint.map_or_else(|| format!("code:{group}"), |key| key.to_string())
            } else {
                group.to_owned()
            };
            let envelope = readable_envelope(row.try_get("envelope")?, row.try_get("message_id")?);
            unreadable += u32::from(envelope.is_none());
            let name = envelope.as_ref().map(|envelope| envelope.contract());
            if filter
                .contract
                .is_some_and(|expected| Some(expected) != name)
                || filter.header.is_some_and(|(key, value)| {
                    envelope
                        .as_ref()
                        .and_then(|envelope| envelope.headers().get(key))
                        .map(String::as_str)
                        != Some(value)
                })
            {
                continue;
            }
            let sent = envelope.as_ref().map(|envelope| envelope.created_at());
            let failed: Option<DateTime<Utc>> = row.try_get("failed_at")?;
            let observed = match filter.time {
                DeadLetterTime::Sent => sent,
                DeadLetterTime::Failure => failed.or(sent),
            };
            if filter
                .from
                .is_some_and(|from| observed.is_none_or(|at| at < from))
                || filter
                    .until
                    .is_some_and(|until| observed.is_none_or(|at| at >= until))
            {
                continue;
            }
            let destination: String = row.try_get("destination")?;
            *groups
                .entry((destination, name.map(str::to_owned), summary_key))
                .or_insert(0) += 1;
            if envelope.is_some() {
                selected.push(SelectedJob {
                    id: row.try_get("id")?,
                    archived_at: row.try_get("archived_at")?,
                    generation: row.try_get("generation")?,
                    episode: row.try_get("episode")?,
                });
            }
        }
        remaining
            .push_bind(tenant)
            .push(archive.predicate())
            .push(" AND j.sequence>")
            .push_bind(last);
        if let Some(destination) = filter.destination {
            remaining.push(" AND j.destination=").push_bind(destination);
        }
        if !filter.message_ids.is_empty() {
            remaining
                .push(" AND j.message_id=ANY(")
                .push_bind(filter.message_ids)
                .push(")");
        }
        remaining.push(")");
        let more: bool = remaining.build_query_scalar().fetch_one(&mut *tx).await?;
        tx.commit().await?;
        let groups: Vec<_> = groups
            .into_iter()
            .map(
                |((destination, contract, failure_group), count)| DeadLetterSummaryCount {
                    destination,
                    contract,
                    failure_group,
                    count,
                },
            )
            .collect();
        Ok(DeadLetterSummaryPage {
            matched: groups.iter().map(|group| group.count).sum(),
            groups,
            unreadable,
            next_after: more.then_some(last),
            store: self.clone(),
            tenant: tenant.into(),
            targeted: filter.narrowed()
                || diagnostics.is_some_and(|d| d.fingerprint.is_some() || d.message.is_some()),
            replayable: filter.replayable,
            selected,
        })
    }
}

impl DeadLetterSummaryPage {
    /// IDs whose observed episodes are eligible for explicit application.
    /// Unreadable envelopes never become action targets.
    pub fn job_ids(&self) -> impl ExactSizeIterator<Item = Uuid> + '_ {
        self.selected.iter().map(|target| target.id)
    }

    /// Archive timestamps of the page's readable targets.
    pub fn archived_jobs(&self) -> impl Iterator<Item = (Uuid, DateTime<Utc>)> + '_ {
        self.selected
            .iter()
            .filter_map(|target| target.archived_at.map(|at| (target.id, at)))
    }

    /// Applies one explicit action to this page's readable, unchanged episodes.
    ///
    /// The caller must authorize the action for `tenant` separately from viewing
    /// the preview. Unfiltered previews cannot be applied. Locks are skipped,
    /// and a job that was replayed, failed again, or no longer matches an
    /// explicit replayability filter stays untouched.
    /// A capacity, transaction, or audit failure rolls back the whole page.
    pub async fn apply(
        &self,
        tenant: &str,
        action: DeadLetterAction,
        actor: &str,
        reason: &str,
        now: DateTime<Utc>,
    ) -> Result<DeadLetterActionCount, Error> {
        if tenant != self.tenant || !self.targeted || !bounded(actor, 128) || !bounded(reason, 512)
        {
            return Err(Error::Invalid("invalid dead-letter action"));
        }
        let mut result = DeadLetterActionCount {
            changed: 0,
            unchanged: self.selected.len() as u32,
        };
        if self.selected.is_empty() {
            return Ok(result);
        }
        let mut tx = self.store.pool.begin().await?;
        sqlx::query(
            "SELECT set_config('statement_timeout','2s',true),set_config('lock_timeout','2s',true)",
        )
        .execute(&mut *tx)
        .await?;
        let replaying = action == DeadLetterAction::Replay;
        let archived = match action {
            DeadLetterAction::Replay | DeadLetterAction::Archive => Some(false),
            DeadLetterAction::Restore => Some(true),
            DeadLetterAction::Discard => None,
        };
        let remaining = if replaying {
            let capacity = lock_replay_quota(&mut tx, tenant).await?;
            i64::from(capacity) - pending_count(&mut tx, tenant).await?
        } else {
            i64::MAX
        };
        for target in &self.selected {
            let candidate: Option<Uuid> = sqlx::query_scalar(
                "SELECT id FROM raddle_jobs WHERE tenant=$1 AND id=$2 AND status='dead'
                 AND generation=$3 AND (NOT $4::boolean OR expires_at IS NULL OR expires_at>$5)
                 AND ($6::boolean IS NULL OR $6=(archived_at IS NOT NULL))
                 FOR UPDATE SKIP LOCKED",
            )
            .bind(tenant)
            .bind(target.id)
            .bind(target.generation)
            .bind(replaying)
            .bind(now)
            .bind(archived)
            .fetch_optional(&mut *tx)
            .await?;
            if candidate.is_none() {
                continue;
            }
            let current: bool = sqlx::query_scalar(
                "SELECT (SELECT sequence FROM raddle_dead_letter_history
                         WHERE tenant=$1 AND job_id=$2 ORDER BY sequence DESC LIMIT 1)
                         IS NOT DISTINCT FROM $3
                    AND (NOT $4::boolean OR state.replayable)
                    AND ($5::boolean IS NULL OR $5 = state.replayable)
                 FROM (
                     SELECT (j.archived_at IS NULL AND (j.expires_at IS NULL OR j.expires_at>statement_timestamp())
                         AND NOT EXISTS (SELECT 1 FROM raddle_policy_attempts
                                         WHERE job_id=j.id AND uncertain)) AS replayable
                     FROM raddle_jobs j WHERE j.tenant=$1 AND j.id=$2
                 ) state",
            )
            .bind(tenant)
            .bind(target.id)
            .bind(target.episode)
            .bind(replaying)
            .bind(self.replayable)
            .fetch_one(&mut *tx)
            .await?;
            if !current {
                continue;
            }
            if i64::from(result.changed) >= remaining {
                return Err(Error::Capacity);
            }
            let changed = match action {
                DeadLetterAction::Replay => {
                    replay_locked(&mut tx, tenant, target.id, actor, reason, now).await?
                }
                DeadLetterAction::Discard => {
                    discard_locked(&mut tx, tenant, target.id, actor, reason, now).await?
                }
                DeadLetterAction::Archive | DeadLetterAction::Restore => {
                    change_archive_locked(
                        &mut tx,
                        tenant,
                        target.id,
                        action == DeadLetterAction::Archive,
                        actor,
                        reason,
                    )
                    .await?
                }
            };
            result.changed += u32::from(changed);
        }
        tx.commit().await?;
        result.unchanged -= result.changed;
        Ok(result)
    }
}
