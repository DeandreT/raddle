use chrono::{DateTime, Utc};
use raddle::SubscriptionName;
use sha2::{Digest, Sha256};

use crate::dead_letters::bounded;
use crate::{Claim, Error, FailureDisposition, RetryPolicy, Store};

/// Caller-approved metadata for one terminal failure. Never supply raw errors,
/// credentials, message bodies or other sensitive values.
#[derive(Clone, Copy)]
pub struct DeadLetterDiagnostic<'a> {
    /// Stable, application-defined category.
    pub category: &'a SubscriptionName,
    /// Stable identifier of the failing operation.
    pub site: &'a SubscriptionName,
    /// Optional operator-safe text retained verbatim (1–512 bytes, no controls).
    pub message: Option<&'a str>,
}

/// Stable digest of an application's category and site, independent of the message.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FailureFingerprint(pub [u8; 32]);

impl std::fmt::Display for FailureFingerprint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("fingerprint:")?;
        for byte in self.0 {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl DeadLetterDiagnostic<'_> {
    /// Returns this site's native PostgreSQL grouping key.
    pub fn fingerprint(&self) -> FailureFingerprint {
        let digest = Sha256::new()
            .chain_update(b"raddle-postgres-failure-v1\0")
            .chain_update(self.category.as_str())
            .chain_update([0])
            .chain_update(self.site.as_str())
            .finalize();
        FailureFingerprint(digest.into())
    }
}

/// Case-sensitive literal comparison. `%` and `_` have no special meaning.
#[derive(Clone, Copy)]
pub enum DiagnosticText<'a> {
    /// Match the entire message.
    Exact(&'a str),
    /// Match a nonempty substring.
    Contains(&'a str),
}

/// Additional predicates for a diagnostic summary. All predicates intersect.
#[derive(Clone, Copy, Default)]
pub struct DiagnosticFilter<'a> {
    /// Match the recorded failure site and category.
    pub fingerprint: Option<FailureFingerprint>,
    /// Compare only the latest episode's operator-approved text.
    pub message: Option<DiagnosticText<'a>>,
}

impl DiagnosticFilter<'_> {
    pub(crate) fn validate(&self) -> Result<(), Error> {
        if let Some(DiagnosticText::Exact(text) | DiagnosticText::Contains(text)) = self.message {
            validate_message(text)?;
        }
        Ok(())
    }

    pub(crate) fn matches(
        &self,
        fingerprint: Option<FailureFingerprint>,
        text: Option<&str>,
    ) -> bool {
        self.fingerprint
            .is_none_or(|expected| Some(expected) == fingerprint)
            && match self.message {
                None => true,
                Some(DiagnosticText::Exact(value)) => text == Some(value),
                Some(DiagnosticText::Contains(value)) => text.is_some_and(|s| s.contains(value)),
            }
    }
}

fn validate_message(text: &str) -> Result<(), Error> {
    if !bounded(text, 512) {
        return Err(Error::Invalid("invalid dead-letter diagnostic"));
    }
    Ok(())
}

impl Store {
    /// Settles like [`Self::fail`], recording an approved diagnostic only if
    /// this attempt enters dead-letter custody. Retries retain no diagnostic.
    /// The failed transition and its history annotation commit together.
    pub async fn fail_with_diagnostic(
        &self,
        claim: &Claim,
        disposition: FailureDisposition,
        policy: RetryPolicy,
        code: &'static str,
        diagnostic: &DeadLetterDiagnostic<'_>,
        now: DateTime<Utc>,
    ) -> Result<(), Error> {
        if let Some(text) = diagnostic.message {
            validate_message(text)?;
        }
        let mut tx = self.pool.begin().await?;
        let now = if claim.grouping_mode.is_some() {
            // A grouped lease can expire while waiting for the job lock.
            sqlx::query("SELECT id FROM raddle_jobs WHERE id=$1 AND owner=$2 AND generation=$3 AND status='active' FOR UPDATE")
                .bind(claim.id).bind(claim.owner).bind(claim.generation)
                .fetch_optional(&mut *tx).await?.ok_or(Error::StaleClaim)?;
            sqlx::query_scalar("SELECT clock_timestamp()")
                .fetch_one(&mut *tx)
                .await?
        } else {
            now
        };
        Self::fail_on(&mut *tx, claim, disposition, policy, code, now).await?;
        if claim.terminal(disposition) {
            // fail_on holds the job lock until commit. The trigger has just
            // inserted the newest episode; no replay can intervene.
            sqlx::query(
                "UPDATE raddle_dead_letter_history
                 SET diagnostic_category=$3, diagnostic_site=$4, diagnostic_message=$5,
                     failure_fingerprint=$6
                 WHERE sequence=(SELECT sequence FROM raddle_dead_letter_history
                    WHERE tenant=$1 AND job_id=$2 ORDER BY sequence DESC LIMIT 1)
                 AND failure_fingerprint IS NULL RETURNING sequence",
            )
            .bind(claim.tenant())
            .bind(claim.id())
            .bind(diagnostic.category.as_str())
            .bind(diagnostic.site.as_str())
            .bind(diagnostic.message)
            .bind(diagnostic.fingerprint().0.as_slice())
            .fetch_one(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        #[cfg(feature = "store-metrics")]
        self.record_failure_settlement(claim, disposition);
        Ok(())
    }
}
