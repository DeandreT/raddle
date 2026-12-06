use chrono::{DateTime, Utc};
use raddle::wire::Envelope;
use sqlx::{Connection, MySqlConnection};

use super::{Error, Listener, config::quote, recovery::Custody, source::Input};

/// Committed outcomes observed during one bounded poll.
#[derive(Debug, Default)]
pub struct PollReport {
    /// Candidate keys discovered.
    pub scanned: usize,
    /// New canonical envelopes admitted.
    pub accepted: usize,
    /// Equivalent previously admitted inputs removed.
    pub duplicates: usize,
    /// Malformed or identity-conflicting rows moved into raw quarantine.
    pub quarantined: usize,
    /// Source rows retained due to contention, bounds, or a row-local failure.
    pub deferred: usize,
    /// The source lock was held by another poll or replay.
    pub busy: bool,
}

enum Outcome {
    Accepted,
    Duplicate,
    Quarantined,
    Deferred,
}

impl Listener {
    /// Performs one bounded poll. Each row is locked and independently
    /// admitted or quarantined in the same transaction that deletes it.
    pub async fn poll_once(&self, now: DateTime<Utc>) -> Result<PollReport, Error> {
        self.bounded(async {
            let Some(mut connection) = self.lock().await? else {
                return Ok(PollReport {
                    busy: true,
                    ..PollReport::default()
                });
            };
            let (source, keys) = self.discover(&mut connection).await?;
            let mut report = PollReport {
                scanned: keys.len(),
                ..PollReport::default()
            };
            for key in keys {
                let mut tx = connection.begin().await?;
                let outcome = self.move_input(&mut tx, source, &key, now).await;
                let outcome = match outcome {
                    Ok(outcome) => {
                        tx.commit().await?;
                        outcome
                    }
                    Err(error) => {
                        tx.rollback().await?;
                        if row_local(&error) {
                            Outcome::Deferred
                        } else {
                            return Err(error);
                        }
                    }
                };
                match outcome {
                    Outcome::Accepted => report.accepted += 1,
                    Outcome::Duplicate => report.duplicates += 1,
                    Outcome::Quarantined => report.quarantined += 1,
                    Outcome::Deferred => report.deferred += 1,
                }
            }
            connection.close().await?;
            Ok(report)
        })
        .await
    }

    async fn discover(
        &self,
        connection: &mut MySqlConnection,
    ) -> Result<(u64, Vec<String>), Error> {
        let mut tx = connection.begin().await?;
        self.validate_on(&mut tx).await?;
        let source = self.bind_source(&mut tx).await?;
        let (cursor, high): (Option<Vec<u8>>, Option<Vec<u8>>) = sqlx::query_as(
            "SELECT cursor_key, high_key FROM raddle_mysql_external_sources WHERE source_id=?",
        )
        .bind(source)
        .fetch_one(&mut *tx)
        .await?;
        let mut cursor = key_text(cursor)?;
        let mut high = key_text(high)?;
        let table = self.config.qualified();
        let key = quote(&self.config.id_column);
        let projected = format!("CAST(CONVERT({key} USING utf8mb4) AS BINARY)");
        let mut keys = Vec::new();
        for _ in 0..2 {
            if high.is_none() {
                let latest = sqlx::query_scalar(&format!(
                    "SELECT {projected} FROM {table} ORDER BY {key} DESC LIMIT 1"
                ))
                .fetch_optional(&mut *tx)
                .await?;
                high = key_text(latest)?;
            }
            if high.is_none() {
                break;
            }
            keys = sqlx::query_scalar(&format!(
                "SELECT {projected} FROM {table} WHERE (? IS NULL OR {key}>?) AND {key}<=?
                 ORDER BY {key} LIMIT ?"
            ))
            .bind(&cursor)
            .bind(&cursor)
            .bind(&high)
            .bind(self.options.batch_size)
            .fetch_all(&mut *tx)
            .await?;
            if !keys.is_empty() {
                break;
            }
            cursor = None;
            high = None;
        }
        // Advisory serialization applies to the cursor, never to source writers.
        // A crash can skip a hint until wraparound but cannot acknowledge a row.
        sqlx::query(
            "UPDATE raddle_mysql_external_sources SET cursor_key=?, high_key=? WHERE source_id=?",
        )
        .bind(keys.last().map(Vec::as_slice))
        .bind(high.as_deref().map(str::as_bytes))
        .bind(source)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        let keys = keys
            .into_iter()
            .map(String::from_utf8)
            .collect::<Result<_, _>>()
            .map_err(|_| Error::Schema)?;
        Ok((source, keys))
    }

    async fn move_input(
        &self,
        tx: &mut MySqlConnection,
        source: u64,
        key: &str,
        now: DateTime<Utc>,
    ) -> Result<Outcome, Error> {
        self.validate_on(tx).await?;
        let Some(input) = self.lock_input(tx, key).await? else {
            return Ok(Outcome::Deferred);
        };
        if input.oversized {
            return Ok(Outcome::Deferred);
        }
        let hash = input.fingerprint();
        let witnessed: Option<Option<chrono::NaiveDateTime>> = sqlx::query_scalar(
            "SELECT replayed_at FROM raddle_mysql_external_quarantine
             WHERE source_id=? AND source_key=? AND input_hash=?",
        )
        .bind(source)
        .bind(key.as_bytes())
        .bind(hash.as_slice())
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(replayed) = witnessed {
            self.delete(tx, key).await?;
            return Ok(if replayed.is_some() {
                Outcome::Duplicate
            } else {
                Outcome::Quarantined
            });
        }
        let code = match self.decode_input(&input, now) {
            Ok(envelope) => match self.custody(tx, source, &hash, &envelope).await? {
                Custody::Duplicate => {
                    self.delete(tx, key).await?;
                    return Ok(Outcome::Duplicate);
                }
                Custody::Inserted => {
                    self.delete(tx, key).await?;
                    return Ok(Outcome::Accepted);
                }
                Custody::Conflict => "identity-conflict",
            },
            Err(reason) => reason,
        };
        if !self
            .quarantine(tx, source, &input, &hash, code, now)
            .await?
        {
            return Ok(Outcome::Deferred);
        }
        self.delete(tx, key).await?;
        Ok(Outcome::Quarantined)
    }

    pub(super) fn decode_input(
        &self,
        input: &Input,
        now: DateTime<Utc>,
    ) -> Result<Envelope, &'static str> {
        let alias = input
            .alias
            .as_deref()
            .filter(|alias| !alias.is_empty())
            .or(self.config.default_alias.as_deref());
        self.aliases.decode(
            alias,
            input.id()?,
            input.body.as_deref().ok_or("missing-body")?,
            now,
        )
    }
}

fn key_text(key: Option<Vec<u8>>) -> Result<Option<String>, Error> {
    key.map(String::from_utf8)
        .transpose()
        .map_err(|_| Error::Schema)
}

fn row_local(error: &Error) -> bool {
    match error {
        Error::Conflict => true,
        Error::Database(sqlx::Error::Database(error)) => {
            matches!(error.code().as_deref(), Some("23000" | "40001" | "45000"))
        }
        _ => false,
    }
}
