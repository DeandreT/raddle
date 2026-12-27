use uuid::Uuid;

use super::Store;
use crate::{DeliveryKind, Error};

/// Payload-free state of an exact persisted SQLite delivery identity.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DeliveryStatus {
    /// Awaiting its first attempt or a retry outside explicit booking management.
    Pending,
    /// A claim was persisted. The lease may have expired since it was written.
    Claimed,
    /// An explicit booking that has not been promoted.
    Scheduled,
    /// The local processing transaction committed.
    Handled,
    /// A remote publisher acknowledged and completed this delivery.
    Published,
    /// Terminal failure, without successful handling or publication.
    DeadLettered,
}

/// Payload-free snapshot of custody for one tenant in one SQLite store.
#[derive(Clone, Debug, Default, Eq, PartialEq, sqlx::FromRow)]
pub struct CustodyCounts {
    /// Pending or claimed local deliveries, excluding scheduled bookings.
    pub incoming: i64,
    /// Pending or claimed remote deliveries, excluding scheduled bookings.
    pub outgoing: i64,
    /// Explicit local or remote bookings not yet promoted.
    pub scheduled: i64,
    /// Terminal local or remote failures.
    pub dead_lettered: i64,
    /// Successfully completed local deliveries. Does not count remote publications.
    pub handled: i64,
}

impl Store {
    /// Counts deliveries under one independently authorized tenant in a single
    /// read snapshot. Counts do not mutate ownership or sweep expired leases.
    pub async fn custody_counts(&self, tenant: &str) -> Result<CustodyCounts, Error> {
        validate_tenant(tenant)?;
        Ok(sqlx::query_as(
            "SELECT
                 COUNT(*) FILTER (WHERE kind='local' AND status IN ('ready','active') AND NOT booked) AS incoming,
                 COUNT(*) FILTER (WHERE kind='remote' AND status IN ('ready','active') AND NOT booked) AS outgoing,
                 COUNT(*) FILTER (WHERE booked) AS scheduled,
                 COUNT(*) FILTER (WHERE status='dead') AS dead_lettered,
                 COUNT(*) FILTER (WHERE status='completed' AND kind='local') AS handled
             FROM (
                 SELECT kind,status,
                        (status='ready' AND generation=0 AND scheduled_contract IS NOT NULL) AS booked
                 FROM raddle_jobs WHERE tenant=?
             )",
        )
        .bind(tenant)
        .fetch_one(&self.pool)
        .await?)
    }

    /// Looks up exact custody under the same source/tenant/destination/kind/
    /// message identity as staging. `None` means no stored delivery matches.
    /// Only `Handled` means successful local processing.
    pub async fn delivery_status(
        &self,
        source: &str,
        tenant: &str,
        destination: &str,
        kind: DeliveryKind,
        message_id: Uuid,
    ) -> Result<Option<DeliveryStatus>, Error> {
        validate_tenant(tenant)?;
        raddle::SubscriptionName::try_new(destination)
            .map_err(|_| Error::Invalid("invalid destination"))?;
        if source.is_empty() || source.len() > 128 || message_id.is_nil() {
            return Err(Error::Invalid("invalid delivery identity"));
        }
        let row: Option<(String, bool)> = sqlx::query_as(
            "SELECT status,(generation=0 AND scheduled_contract IS NOT NULL)
             FROM raddle_jobs WHERE source=? AND tenant=? AND destination=? AND kind=? AND message_id=?",
        )
        .bind(source)
        .bind(tenant)
        .bind(destination)
        .bind(kind.as_str())
        .bind(message_id.to_string())
        .fetch_optional(&self.pool)
        .await?;
        row.map(|(status, booked)| {
            let state = match status.as_str() {
                "ready" if booked => DeliveryStatus::Scheduled,
                "ready" => DeliveryStatus::Pending,
                "active" => DeliveryStatus::Claimed,
                "completed" if kind == DeliveryKind::Local => DeliveryStatus::Handled,
                "completed" => DeliveryStatus::Published,
                "dead" => DeliveryStatus::DeadLettered,
                _ => return Err(Error::Invalid("unknown persisted delivery state")),
            };
            Ok(state)
        })
        .transpose()
    }
}

pub(super) fn validate_tenant(tenant: &str) -> Result<(), Error> {
    if tenant.is_empty() || tenant.len() > 128 {
        return Err(Error::Invalid("invalid tenant"));
    }
    Ok(())
}
