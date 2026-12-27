//! Opt-in custody for ordinary local jobs within one SQLite file.

use std::sync::Arc;

use raddle::{sequencing::SlotSet, wire::Envelope};
use sqlx::SqliteConnection;

use crate::{Delivery, DeliveryKind, Error};

/// Immutable execution domain shared by enrolled subscriptions in one file.
#[derive(Clone)]
pub struct Grouping(Arc<SlotSet>);

impl Grouping {
    /// Selects the version-one slot hash and a fixed slot count.
    pub fn new(domain: &str, slots: usize) -> Result<Self, Error> {
        Ok(Self(SlotSet::new(domain, slots).map_err(Error::Invalid)?))
    }

    /// Captures immutable admission options for a resolved ordinary local job.
    /// Tenant comes from the caller's trusted binding, not envelope metadata.
    pub fn prepare<'a>(
        &'a self,
        tenant: &'a str,
        envelope: &'a Envelope,
        delivery: &'a Delivery,
        exempt: bool,
    ) -> Result<Prepared<'a>, Error> {
        if delivery.kind != DeliveryKind::Local {
            return Err(Error::Invalid("grouped custody must be local"));
        }
        envelope.require_plaintext()?;
        let dispatch = envelope
            .dispatch()
            .filter(|value| value.is_resolved())
            .ok_or(Error::Invalid("grouped custody needs resolved dispatch"))?;
        Ok(Prepared {
            grouping: self,
            tenant,
            envelope,
            delivery,
            slot: (!exempt).then(|| self.0.slot(tenant, dispatch.group(), envelope.id()) as i64),
        })
    }

    pub(crate) fn domain(&self) -> &str {
        self.0.domain()
    }

    pub(crate) async fn enroll(
        &self,
        connection: &mut SqliteConnection,
        destination: &str,
    ) -> Result<(), Error> {
        raddle::SubscriptionName::try_new(destination)
            .map_err(|_| Error::Invalid("invalid grouped destination"))?;
        let count = self.0.len() as i64;
        sqlx::query("INSERT INTO raddle_grouping_domains(name,slot_count) VALUES(?,?) ON CONFLICT(name) DO NOTHING")
            .bind(self.domain()).bind(count).execute(&mut *connection).await?;
        let stored: i64 =
            sqlx::query_scalar("SELECT slot_count FROM raddle_grouping_domains WHERE name=?")
                .bind(self.domain())
                .fetch_one(&mut *connection)
                .await?;
        if stored != count {
            return Err(Error::Invalid(
                "grouping slot count differs from stored binding",
            ));
        }
        let stored: Option<String> =
            sqlx::query_scalar("SELECT domain FROM raddle_grouping_endpoints WHERE destination=?")
                .bind(destination)
                .fetch_optional(&mut *connection)
                .await?;
        if let Some(domain) = stored {
            return if domain == self.domain() {
                Ok(())
            } else {
                Err(Error::Invalid(
                    "grouping domain differs from stored binding",
                ))
            };
        }
        let legacy: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM raddle_jobs WHERE kind='local' \
            AND destination=? AND status IN ('ready','active') AND grouping_domain IS NULL)",
        )
        .bind(destination)
        .fetch_one(&mut *connection)
        .await?;
        if legacy {
            return Err(Error::Invalid("drain legacy work before enabling grouping"));
        }
        sqlx::query("INSERT INTO raddle_grouping_endpoints(destination,domain) VALUES(?,?)")
            .bind(destination)
            .bind(self.domain())
            .execute(connection)
            .await?;
        Ok(())
    }
}

/// A resolved envelope and delivery bound to its original file-wide slot or exemption.
pub struct Prepared<'a> {
    pub(crate) grouping: &'a Grouping,
    pub(crate) tenant: &'a str,
    pub(crate) envelope: &'a Envelope,
    pub(crate) delivery: &'a Delivery,
    pub(crate) slot: Option<i64>,
}

pub(crate) async fn require_legacy(
    connection: &mut SqliteConnection,
    destination: &str,
) -> Result<(), Error> {
    // Older databases can stage legacy bookings before the grouping migration.
    let installed: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE type='table' AND name='raddle_grouping_endpoints')",
    )
    .fetch_one(&mut *connection)
    .await?;
    if !installed {
        return Ok(());
    }
    let enrolled: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM raddle_grouping_endpoints WHERE destination=?)",
    )
    .bind(destination)
    .fetch_one(connection)
    .await?;
    if enrolled {
        return Err(Error::Invalid("grouped endpoint requires prepared custody"));
    }
    Ok(())
}

// Every caller uses raddle_jobs as the outer table. IS compares nullable
// domain values without turning a legacy row's eligibility into SQL NULL.
pub(crate) const REPLAY_COMPATIBLE: &str = " AND (raddle_jobs.kind <> 'local' OR \
    raddle_jobs.grouping_domain IS (SELECT e.domain FROM raddle_grouping_endpoints e \
    WHERE e.destination=raddle_jobs.destination))";

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use chrono::Utc;
    use raddle::grouping::{Dispatch, GroupId};
    use serde::{Deserialize, Serialize};

    use super::{Delivery, DeliveryKind, Envelope, Grouping};

    #[derive(Serialize, Deserialize)]
    struct Work;

    impl raddle::wire::WireMessage for Work {
        const NAME: &'static str = "group.work";
        const VERSION: u32 = 1;
    }

    #[test]
    fn preparation_requires_resolved_local_dispatch_and_preserves_slot_or_exemption() {
        let grouping = Grouping::new("domain", 8).unwrap();
        let now = Utc::now();
        let local = Delivery::new(DeliveryKind::Local, "orders", now);
        let remote = Delivery::new(DeliveryKind::Remote, "orders", now);
        let legacy = Envelope::encode(&Work).unwrap();
        assert!(grouping.prepare("trusted", &legacy, &local, true).is_err());
        for group in [None, Some(GroupId::new("")), Some(GroupId::new("group"))] {
            let envelope = legacy
                .clone()
                .with_dispatch(Dispatch::resolved(group.clone(), None))
                .unwrap();
            let prepared = grouping
                .prepare("trusted", &envelope, &local, false)
                .unwrap();
            assert_eq!(
                prepared.slot,
                Some(grouping.0.slot("trusted", group.as_ref(), envelope.id()) as i64)
            );
            assert_eq!(
                prepared.envelope.dispatch().unwrap().group(),
                group.as_ref()
            );
            assert_eq!(
                grouping
                    .prepare("trusted", &envelope, &local, true)
                    .unwrap()
                    .slot,
                None
            );
            assert!(
                grouping
                    .prepare("trusted", &envelope, &remote, false)
                    .is_err()
            );
        }
    }
}
