//! Opt-in batch ingress for ordinary, nonpartitioned local deliveries.

use std::collections::HashMap;

use raddle::wire::Envelope;
use sqlx::{PgConnection, Row};
use uuid::Uuid;

use crate::{Delivery, DeliveryKind, Error, Store};

/// Always scoped by authenticated source and tenant.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Identity {
    /// One local recipient for a message, irrespective of address.
    IdOnly,
    /// Each local destination admits the message independently.
    IdAndDestination,
}

/// Result of one atomic admission.
#[derive(Debug, Eq, PartialEq)]
pub enum Admission {
    /// Committed delivery IDs in input order.
    Stored(Vec<Uuid>),
    /// Zero-based positions already present or repeating an earlier input.
    /// No delivery from this call was committed.
    Duplicates(Vec<usize>),
}

/// An identity match exists even before handling or after terminal failure.
#[derive(Debug, Eq, PartialEq)]
pub struct Receipt {
    /// Persisted local delivery.
    pub id: Uuid,
    /// True only after successful completion.
    pub handled: bool,
}

/// Bind all ingress for this source and tenant with one identity rule.
/// This adapter does not change other producers or reinterpret ambiguous fan-out.
pub struct Inbox<'a> {
    store: &'a Store,
    source: &'a str,
    tenant: &'a str,
    identity: Identity,
}

impl Store {
    /// Binds an ordinary inbox without changing the store's default staging rules.
    pub fn inbox<'a>(
        &'a self,
        source: &'a str,
        tenant: &'a str,
        identity: Identity,
    ) -> Result<Inbox<'a>, Error> {
        if [source, tenant]
            .iter()
            .any(|s| s.is_empty() || s.len() > 128 || s.contains('\0'))
        {
            return Err(Error::Invalid("invalid inbox scope"));
        }
        Ok(Inbox {
            store: self,
            source,
            tenant,
            identity,
        })
    }
}

impl Inbox<'_> {
    fn address<'a>(&self, destination: &'a str) -> Result<Option<&'a str>, Error> {
        raddle::SubscriptionName::try_new(destination)
            .map_err(|_| Error::Invalid("invalid inbox destination"))?;
        Ok((self.identity == Identity::IdAndDestination).then_some(destination))
    }

    async fn find(
        &self,
        connection: &mut PgConnection,
        id: Uuid,
        address: Option<&str>,
        original: Option<&[u8]>,
    ) -> Result<Option<Receipt>, Error> {
        let rows = sqlx::query(
            "SELECT id,status='completed' AS handled,
                    ($5::bytea IS NULL OR (COALESCE(admitted_envelope,envelope)=$5
                      AND scheduled_contract IS NULL AND partition_key IS NULL
                      AND expires_at IS NULL AND max_attempts=5)) AS matches_input,
                    grouping_domain IS NULL AS ordinary
             FROM raddle_jobs WHERE source=$1 AND tenant=$2 AND kind='local'
               AND message_id=$3 AND ($4::text IS NULL OR destination=$4) LIMIT 2",
        )
        .bind(self.source)
        .bind(self.tenant)
        .bind(id)
        .bind(address)
        .bind(original)
        .fetch_all(connection)
        .await?;
        let Some(row) = rows.first() else {
            return Ok(None);
        };
        if rows.len() != 1
            || !row.try_get::<bool, _>("ordinary")?
            || !row.try_get::<bool, _>("matches_input")?
        {
            return Err(Error::IdentityConflict);
        }
        Ok(Some(Receipt {
            id: row.try_get("id")?,
            handled: row.try_get("handled")?,
        }))
    }

    /// Returns `None` for absent custody; uses the same key as admission.
    pub async fn lookup(&self, id: Uuid, destination: &str) -> Result<Option<Receipt>, Error> {
        let address = self.address(destination)?;
        let mut connection = self.store.pool.acquire().await?;
        self.find(&mut connection, id, address, None).await
    }

    /// Admits 1–256 canonical inputs. Conflicting immutable content is an error,
    /// never a duplicate acknowledgement. Retry an uncertain commit by identity.
    pub async fn admit(&self, inputs: &[(&Envelope, &str)]) -> Result<Admission, Error> {
        if !(1..=256).contains(&inputs.len()) {
            return Err(Error::Invalid("invalid inbox batch size"));
        }
        let mut scope = self.store.begin().await?;
        // Same tenant tuple-version fence as ordinary staging, before any lookup.
        crate::store::lock_replay_quota(scope.connection(), self.tenant).await?;
        let mut seen = HashMap::new();
        let mut duplicates = Vec::new();
        for (index, &(wire, destination)) in inputs.iter().enumerate() {
            wire.require_legacy_dispatch()?;
            let address = self.address(destination)?;
            let bytes = wire.to_vec()?;
            if let Some(previous) = seen.insert((wire.id(), address), wire) {
                if previous.to_vec()? != bytes {
                    return Err(Error::IdentityConflict);
                }
                duplicates.push(index);
            } else if self
                .find(scope.connection(), wire.id(), address, Some(&bytes))
                .await?
                .is_some()
            {
                duplicates.push(index);
            }
        }
        if !duplicates.is_empty() {
            scope.rollback().await?;
            return Ok(Admission::Duplicates(duplicates));
        }
        let at = sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(scope.connection())
            .await?;
        let mut ids = Vec::with_capacity(inputs.len());
        for &(wire, destination) in inputs {
            let delivery = Delivery::new(DeliveryKind::Local, destination, at);
            ids.extend(
                scope
                    .stage_received(self.source, self.tenant, wire, &[delivery])
                    .await?,
            );
        }
        scope.commit(at).await?;
        Ok(Admission::Stored(ids))
    }
}
