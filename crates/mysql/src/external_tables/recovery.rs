use chrono::{DateTime, NaiveDateTime, Utc};
use raddle::wire::Envelope;
use sha2::{Digest, Sha256};
use sqlx::{Connection, MySqlConnection, Row};
use uuid::Uuid;

use super::{Error, Listener, config::bounded, source::Input};

/// A bounded raw occurrence. It may contain private producer data.
pub struct QuarantinedInput {
    /// Stable occurrence cursor used for replay.
    pub sequence: u64,
    /// Original UUID text. Invalid identities are retained for diagnosis.
    pub source_key: String,
    /// Date stored by the source, for diagnostics only.
    pub diagnostic_time: Option<String>,
    /// Bounded classification of the raw failure.
    pub code: String,
    /// Original bytes if present and within the current bound.
    pub body: Option<Vec<u8>>,
    /// Original type alias if present and within the current bound.
    pub alias: Option<String>,
}

/// Replacement application body and optional registered alias, retaining the input identity.
pub struct Correction {
    /// UTF-8 JSON application body.
    pub body: Vec<u8>,
    /// Registered alias, or none to use the configured default.
    pub alias: Option<String>,
}

/// A committed disposition for one quarantine occurrence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ReplayOutcome {
    /// Canonical admission and the correction audit committed.
    Accepted,
    /// Equivalent input had custody; only the correction audit committed.
    Reconciled,
    /// This occurrence was already resolved.
    AlreadyResolved,
    /// No occurrence with this identity exists within the configured source.
    NotFound,
}

pub(super) enum Custody {
    Inserted,
    Duplicate,
    Conflict,
}

impl Listener {
    /// Reads one accepted envelope within the listener's persisted binding.
    pub async fn admitted(&self, id: Uuid) -> Result<Option<Envelope>, Error> {
        self.bounded(async {
            let mut connection = self.store.pool.acquire().await?;
            let Some(source) = self.bound_source(&mut connection).await? else {
                return Ok(None);
            };
            let bytes: Option<Vec<u8>> = sqlx::query_scalar(
                "SELECT envelope FROM raddle_mysql_external_inbox WHERE source_id=? AND input_id=?",
            )
            .bind(source)
            .bind(id.as_bytes().as_slice())
            .fetch_optional(&mut *connection)
            .await?;
            bytes
                .map(|bytes| Envelope::from_slice(&bytes, Default::default()).map_err(Error::from))
                .transpose()
        })
        .await
    }

    /// Reads up to ten unresolved raw occurrences after the exclusive cursor.
    /// Access to private payloads must be authorized by the application.
    pub async fn search_quarantine(
        &self,
        after: u64,
        limit: u32,
    ) -> Result<Vec<QuarantinedInput>, Error> {
        if !(1..=10).contains(&limit) {
            return Err(Error::Invalid("invalid quarantine page"));
        }
        self.bounded(async {
            let mut connection = self.store.pool.acquire().await?;
            let Some(source) = self.bound_source(&mut connection).await? else {
                return Ok(Vec::new());
            };
            let rows = sqlx::query(
                "SELECT sequence_id,source_key,diagnostic_time,code,
                  CASE WHEN OCTET_LENGTH(body)<=? THEN body END AS body,
                  CASE WHEN OCTET_LENGTH(alias_value)<=? THEN alias_value END AS alias_value
                 FROM raddle_mysql_external_quarantine
                 WHERE source_id=? AND sequence_id>? AND replayed_at IS NULL
                 ORDER BY sequence_id LIMIT ?",
            )
            .bind(self.options.body_bytes)
            .bind(self.options.alias_bytes)
            .bind(source)
            .bind(after)
            .bind(limit)
            .fetch_all(&mut *connection)
            .await?;
            rows.into_iter()
                .map(|row| {
                    let key: Vec<u8> = row.try_get("source_key")?;
                    let alias: Option<Vec<u8>> = row.try_get("alias_value")?;
                    Ok(QuarantinedInput {
                        sequence: row.try_get("sequence_id")?,
                        source_key: String::from_utf8(key).map_err(|_| Error::Schema)?,
                        diagnostic_time: row.try_get("diagnostic_time")?,
                        code: row.try_get("code")?,
                        body: row.try_get("body")?,
                        alias: alias
                            .map(String::from_utf8)
                            .transpose()
                            .map_err(|_| Error::Schema)?,
                    })
                })
                .collect()
        })
        .await
    }

    /// Performs explicit typed correction and atomically acquires canonical
    /// custody and resolves the raw occurrence. A missing/invalid original UUID
    /// cannot be replaced by this API.
    pub async fn replay_quarantined(
        &self,
        sequence: u64,
        correction: &Correction,
        actor: &str,
        reason: &str,
        now: DateTime<Utc>,
    ) -> Result<ReplayOutcome, Error> {
        if sequence == 0 || !bounded(actor, 128) || !bounded(reason, 512) {
            return Err(Error::Invalid("invalid quarantine replay audit"));
        }
        if correction.body.len() > self.options.body_bytes as usize
            || correction
                .alias
                .as_deref()
                .is_some_and(|alias| alias.len() > self.options.alias_bytes as usize)
            || (self.config.alias_column.is_none() && correction.alias.is_some())
        {
            return Err(Error::Invalid(
                "invalid replay correction bounds or mapping",
            ));
        }
        self.bounded(async {
            let Some(mut connection) = self.lock().await? else { return Err(Error::Busy) };
            let mut tx = connection.begin().await?;
            self.validate_on(&mut tx).await?;
            let mut outcome = ReplayOutcome::NotFound;
            if let Some(source) = self.bound_source(&mut tx).await?
                && let Some(row) = sqlx::query(
                    "SELECT source_key,first_seen,replayed_at FROM raddle_mysql_external_quarantine
                     WHERE source_id=? AND sequence_id=? FOR UPDATE",
                )
                .bind(source).bind(sequence).fetch_optional(&mut *tx).await?
            {
                let replayed: Option<NaiveDateTime> = row.try_get("replayed_at")?;
                outcome = ReplayOutcome::AlreadyResolved;
                if replayed.is_none() {
                    let key: Vec<u8> = row.try_get("source_key")?;
                    let first_seen: NaiveDateTime = row.try_get("first_seen")?;
                    let input = Input {
                        key: String::from_utf8(key).map_err(|_| Error::Schema)?,
                        body: Some(correction.body.clone()),
                        alias: correction.alias.clone(),
                        diagnostic_time: None,
                        oversized: false,
                    };
                    let envelope = self.decode_input(&input, first_seen.and_utc()).map_err(Error::Invalid)?;
                    let hash = input.fingerprint();
                    outcome = match self.custody(&mut tx, source, &hash, &envelope).await? {
                        Custody::Duplicate => ReplayOutcome::Reconciled,
                        Custody::Conflict => return Err(Error::Conflict),
                        Custody::Inserted => ReplayOutcome::Accepted,
                    };
                    sqlx::query(
                        "UPDATE raddle_mysql_external_quarantine SET replayed_at=?,replay_actor=?,replay_reason=?
                         WHERE source_id=? AND sequence_id=?",
                    )
                    .bind(now.naive_utc()).bind(actor.as_bytes()).bind(reason.as_bytes())
                    .bind(source).bind(sequence).execute(&mut *tx).await?;
                }
            }
            tx.commit().await?;
            connection.close().await?;
            Ok(outcome)
        }).await
    }

    pub(super) async fn custody(
        &self,
        tx: &mut MySqlConnection,
        source: u64,
        hash: &[u8; 32],
        envelope: &Envelope,
    ) -> Result<Custody, Error> {
        let canonical = Sha256::digest(envelope.content_bytes()?);
        let id = envelope.id();
        let prior: Option<(Vec<u8>, Vec<u8>)> = sqlx::query_as(
            "SELECT input_hash,canonical_hash FROM raddle_mysql_external_inbox
             WHERE source_id=? AND input_id=?",
        )
        .bind(source)
        .bind(id.as_bytes().as_slice())
        .fetch_optional(&mut *tx)
        .await?;
        if let Some((input, content)) = prior {
            return Ok(if input == *hash && content == canonical[..] {
                Custody::Duplicate
            } else {
                Custody::Conflict
            });
        }
        sqlx::query("INSERT INTO raddle_mysql_external_inbox (source_id,input_id,input_hash,canonical_hash,envelope) VALUES (?,?,?,?,?)")
            .bind(source).bind(id.as_bytes().as_slice()).bind(hash.as_slice()).bind(&canonical[..])
            .bind(envelope.to_vec()?).execute(tx).await?;
        Ok(Custody::Inserted)
    }

    pub(super) async fn quarantine(
        &self,
        tx: &mut MySqlConnection,
        source: u64,
        input: &Input,
        hash: &[u8; 32],
        code: &str,
        now: DateTime<Utc>,
    ) -> Result<bool, Error> {
        let (rows, bytes): (i64, u64) = sqlx::query_as(
            "SELECT COUNT(*), CAST(COALESCE(SUM(COALESCE(OCTET_LENGTH(body),0)
                    + COALESCE(OCTET_LENGTH(alias_value),0)),0) AS UNSIGNED)
             FROM raddle_mysql_external_quarantine WHERE source_id=?",
        )
        .bind(source)
        .fetch_one(&mut *tx)
        .await?;
        let additional =
            input.body.as_ref().map_or(0, Vec::len) + input.alias.as_ref().map_or(0, String::len);
        if rows >= i64::from(self.options.quarantine_rows)
            || bytes.saturating_add(additional as u64) > self.options.quarantine_bytes
        {
            return Ok(false);
        }
        sqlx::query(
            "INSERT INTO raddle_mysql_external_quarantine
             (source_id,source_key,input_hash,first_seen,diagnostic_time,code,body,alias_value)
             VALUES (?,?,?,?,?,?,?,?)",
        )
        .bind(source)
        .bind(input.key.as_bytes())
        .bind(hash.as_slice())
        .bind(now.naive_utc())
        .bind(&input.diagnostic_time)
        .bind(code)
        .bind(input.body.as_deref())
        .bind(input.alias.as_deref().map(str::as_bytes))
        .execute(tx)
        .await?;
        Ok(true)
    }
}
