use raddle::SubscriptionName;
use sha2::{Digest, Sha256};
use sqlx::QueryBuilder;

use super::{Collection, ENVELOPE, Filter, restrict, validate};
use crate::{Error, Store};

/// Application metadata for a specific failure site. The message is retained
/// as supplied, so do not put message bodies or credentials here.
pub struct Diagnostic<'a> {
    /// Stable application-defined error category.
    pub category: &'a SubscriptionName,
    /// Stable operation that produced this failure.
    pub site: &'a SubscriptionName,
    /// Optional operator-safe diagnostic text.
    pub message: Option<&'a str>,
}

/// The native digest of a diagnostic category and site, independent of text.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Fingerprint(pub(super) [u8; 32]);

impl Fingerprint {
    /// Reconstructs a previously stored digest, such as a decoded summary key.
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    /// Returns the original digest bytes.
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl Diagnostic<'_> {
    /// Computes the native failure grouping key without consulting the store.
    pub fn fingerprint(&self) -> Fingerprint {
        let mut digest = Sha256::new();
        digest.update(b"raddle-sqlite-failure-v1\0");
        digest.update(self.category.as_str());
        digest.update([0]);
        digest.update(self.site.as_str());
        Fingerprint(digest.finalize().into())
    }
}

/// A literal diagnostic text comparison. Wildcards have no special meaning.
#[derive(Clone, Copy)]
pub enum TextMatch<'a> {
    /// Compare the entire stored text.
    Exact(&'a str),
    /// Match a case-sensitive substring.
    Contains(&'a str),
}

/// Selects the key for a bounded summary.
#[derive(Clone, Copy)]
pub enum GroupBy {
    /// Use the native fingerprint, otherwise the legacy category or native code.
    Failure,
    /// Group by the stored canonical wire contract.
    Contract,
    /// Group by the exact stored destination.
    Destination,
}

/// The key and count of a group in the selected collection.
pub struct GroupCount {
    /// The selected key; failure keys use `fingerprint:`, `category:`, or
    /// `code:` followed by the value. `None` means the legacy key was absent.
    pub key: Option<String>,
    /// Number of matching deliveries in the group.
    pub count: u64,
}

impl Store {
    /// Returns the largest matching groups, ordered by count then key. The
    /// limit caps groups, not the number of dead letters included in a count.
    pub async fn group_dead_letters(
        &self,
        tenant: &str,
        filter: &Filter<'_>,
        collection: Collection,
        by: GroupBy,
        limit: u32,
    ) -> Result<Vec<GroupCount>, Error> {
        validate(tenant, filter, limit)?;
        let mut query = QueryBuilder::new("SELECT ");
        match by {
            GroupBy::Failure => query.push(
                "CASE WHEN failure_fingerprint IS NOT NULL THEN 'fingerprint:' || lower(hex(failure_fingerprint))
                      WHEN diagnostic_category IS NOT NULL THEN 'category:' || diagnostic_category
                      ELSE 'code:' || last_error END",
            ),
            GroupBy::Contract => query.push(format!("json_extract({ENVELOPE},'$.contract')")),
            GroupBy::Destination => query.push("destination"),
        };
        query.push(" AS group_key,count(*) AS matches FROM raddle_jobs");
        restrict(&mut query, tenant, filter, collection);
        let groups: Vec<(Option<String>, i64)> = query
            .push(" GROUP BY group_key ORDER BY matches DESC,group_key LIMIT ")
            .push_bind(i64::from(limit))
            .build_query_as()
            .fetch_all(&self.pool)
            .await?;
        Ok(groups
            .into_iter()
            .map(|(key, count)| GroupCount {
                key,
                count: count as u64,
            })
            .collect())
    }
}
