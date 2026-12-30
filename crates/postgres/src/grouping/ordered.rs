use std::collections::BTreeSet;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use raddle::wire::{Envelope, WireMessage};
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, Row};
use uuid::Uuid;

use super::{Grouping, Mode};
use crate::{Delivery, Error, Store};

// Persisted on every enrolled alias. A different order, handler identity,
// contract or alias must never reinterpret an already accepted original.
#[derive(serde::Serialize)]
pub(super) struct Plan {
    pub(super) input: String,
    contract: String,
    version: u32,
    members: Vec<(String, String)>,
}

impl Plan {
    pub(super) fn check_alias(&self, alias: &str) -> Result<(), Error> {
        if alias != self.input && !self.members.iter().any(|(_, target)| target == alias) {
            return Err(Error::Invalid("alias outside ordered handler plan"));
        }
        Ok(())
    }

    pub(super) fn validate_input(
        &self,
        envelope: &Envelope,
        delivery: &Delivery,
        unsequenced: bool,
    ) -> Result<(), Error> {
        if delivery.destination != self.input
            || envelope.contract() != self.contract
            || envelope.version() != self.version
            || unsequenced
            || delivery.partition_key.is_some()
        {
            return Err(Error::Invalid(
                "ordered custody requires a grouped plan input",
            ));
        }
        Ok(())
    }
}

fn copy(original: &Envelope, id: Uuid, handler: &str) -> Result<Vec<u8>, Error> {
    let mut metadata = original.metadata();
    metadata.id = id;
    metadata.causation_id = Some(original.id());
    metadata.correlation_id.get_or_insert(original.id());
    // Diagnostic only. Selection uses the stored alias binding, never headers.
    metadata
        .headers
        .insert("raddle-ordered-handler".into(), handler.into());
    Ok(Envelope::from_parts_with_dispatch(
        metadata,
        original.plaintext_payload()?.clone(),
        original.dispatch().cloned(),
        Default::default(),
    )?
    .to_vec()?)
}

impl Grouping {
    /// Bind one input to ordered (stable handler ID, receiving alias) pairs.
    /// Only the input accepts publication; each alias claims its own copies.
    pub fn ordered_handlers<M: WireMessage>(
        domain: &str,
        slots: usize,
        input: &str,
        members: Vec<(String, String)>,
    ) -> Result<Self, Error> {
        let mut grouping = Self::new(domain, slots, Mode::Direct)?;
        let mut ids = BTreeSet::new();
        let mut aliases = BTreeSet::from([input]);
        if !(1..=16).contains(&members.len())
            || raddle::SubscriptionName::try_new(input).is_err()
            || members.iter().any(|(id, alias)| {
                !ids.insert(id.as_str())
                    || !aliases.insert(alias.as_str())
                    || raddle::SubscriptionName::try_new(id.as_str()).is_err()
                    || raddle::SubscriptionName::try_new(alias.as_str()).is_err()
            })
        {
            return Err(Error::Invalid("invalid ordered handler plan"));
        }
        grouping.ordered = Some(Arc::new(Plan {
            input: input.into(),
            contract: M::NAME.into(),
            version: M::VERSION,
            members,
        }));
        Ok(grouping)
    }

    pub(crate) async fn reserve_ordered(
        &self,
        connection: &mut PgConnection,
        job: Uuid,
        envelope: &Envelope,
    ) -> Result<(), Error> {
        let Some(plan) = &self.ordered else {
            return Ok(());
        };
        let ids: Vec<_> = plan.members.iter().map(|_| Uuid::new_v4()).collect();
        // Check the largest added header and causal metadata before accepting.
        if let Some((longest, _)) = plan.members.iter().max_by_key(|(id, _)| id.len()) {
            copy(envelope, ids[0], longest)?;
        }
        for (_, alias) in &plan.members {
            self.enroll(connection, alias).await?;
        }
        sqlx::query("UPDATE raddle_jobs SET ordered_sequence=sequence,ordered_position=0,ordered_copies=$2 WHERE id=$1")
            .bind(job).bind(ids).execute(connection).await?;
        Ok(())
    }
}

impl Store {
    /// Expand at most one committed original. Grouped workers also call this
    /// on admission. A dropped transaction leaves the original ready with
    /// exactly the same copy IDs; no handler attempt is charged for expansion.
    pub async fn expand_ordered(&self, grouping: &Grouping) -> Result<bool, Error> {
        let plan = grouping
            .ordered
            .as_ref()
            .ok_or(Error::Invalid("missing ordered plan"))?;
        let mut tx = self.pool.begin().await?;
        if !grouping.validate_endpoint(&mut tx, &plan.input).await? {
            return Ok(false);
        }
        let Some(row) = sqlx::query(
            "SELECT id,envelope,ordered_copies,available_at,expires_at,max_attempts FROM raddle_jobs
             WHERE destination=$1 AND ordered_position=0 AND status='ready'
               AND available_at<=statement_timestamp()
             ORDER BY sequence LIMIT 1 FOR UPDATE SKIP LOCKED",
        ).bind(&plan.input).fetch_optional(&mut *tx).await? else { return Ok(false) };
        let job: Uuid = row.try_get("id")?;
        let ids: Vec<Uuid> = row.try_get("ordered_copies")?;
        if ids.len() != plan.members.len() {
            return Err(Error::IdentityConflict);
        }
        let original = Envelope::from_slice(row.try_get("envelope")?, Default::default())?;
        let available: DateTime<Utc> = row.try_get("available_at")?;
        let expires: Option<DateTime<Utc>> = row.try_get("expires_at")?;
        let attempts: i32 = row.try_get("max_attempts")?;
        let options = serde_json::to_vec(&(available, expires, Option::<String>::None, attempts))
            .map_err(raddle::wire::WireError::from)?;
        for (index, ((handler, alias), id)) in plan.members.iter().zip(ids).enumerate() {
            let bytes = copy(&original, id, handler)?;
            let fingerprint = Sha256::new()
                .chain_update(&bytes)
                .chain_update(&options)
                .finalize()
                .to_vec();
            let inserted = sqlx::query(
                "INSERT INTO raddle_jobs (id,source,tenant,destination,kind,message_id,envelope,fingerprint,
                    available_at,expires_at,max_attempts,grouping_domain,grouping_slots,grouping_slot,
                    grouping_group,ordered_sequence,ordered_position,ordered_handler)
                 SELECT $2,source,tenant,$3,kind,$4,$5,$6,available_at,expires_at,max_attempts,
                    grouping_domain,grouping_slots,grouping_slot,grouping_group,sequence,$7,$8
                 FROM raddle_jobs WHERE id=$1",
            )
            .bind(job)
            .bind(Uuid::new_v4())
            .bind(alias)
            .bind(id)
            .bind(bytes)
            .bind(fingerprint)
            .bind((index + 1) as i16)
            .bind(handler)
            .execute(&mut *tx)
            .await?;
            if inserted.rows_affected() != 1 {
                return Err(Error::IdentityConflict);
            }
        }
        let completed = sqlx::query(
            "UPDATE raddle_jobs SET status='completed',completed_at=clock_timestamp() WHERE id=$1",
        )
        .bind(job)
        .execute(&mut *tx)
        .await?;
        if completed.rows_affected() != 1 {
            return Err(Error::StaleClaim);
        }
        tx.commit().await?;
        Ok(true)
    }
}
