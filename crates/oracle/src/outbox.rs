//! Caller-polled publication to a configured remote transport.

use std::time::Duration;

use oracle::{
    Connection,
    sql_type::{Blob, ToSql},
};
use raddle::{
    SubscriptionName,
    transport::{Transport, TransportError},
    wire::Envelope,
};
use tokio::time::{Instant, timeout_at};
use uuid::Uuid;

use crate::{
    DeliveryKey, Error, Store, decode, key_bytes, optional, read_blob, transaction, valid_tenant,
};

// Leave time for a claim to commit and for settlement to open a new session.
const CLAIM_MARGIN: Duration = Duration::from_secs(15);
const SETTLEMENT_MARGIN: Duration = Duration::from_secs(10);

/// The observed transport result, distinct from local settlement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Publication {
    /// The transport confirmed acceptance. Consumer processing is separate.
    Confirmed,
    /// The transport refused the message or configured destination.
    Refused,
    /// No acceptance was confirmed; the peer might already have accepted it.
    Uncertain,
}

/// Result of one scoped poll.
#[derive(Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum Outcome {
    /// No eligible, unlocked row in the worker's tenant and destination.
    Idle,
    /// Publication was attempted and the local disposition committed.
    Attempt {
        /// Original durable delivery key.
        key: DeliveryKey,
        /// Confirmed rows were removed; refusals are parked and uncertain sends deferred.
        publication: Publication,
    },
}

/// Failure to claim or settle a publication.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PollError {
    /// Store error before calling the transport.
    #[error(transparent)]
    Claim(#[from] Error),
    /// A transport result was observed but local settlement did not report success.
    #[error("oracle outgoing settlement failed after {publication:?} publication")]
    Settlement {
        /// Exact delivery to reconcile.
        key: DeliveryKey,
        /// Observed result of this send.
        publication: Publication,
        /// Local failure, including lost ownership or commit uncertainty.
        #[source]
        source: Error,
    },
}

impl Store {
    /// Adds remote publication metadata to an initialized schema. Run once,
    /// separately from business transactions and before starting workers.
    ///
    /// Previously staged rows remain eligible. Existing columns are an error;
    /// this follows the same one-time DDL contract as [`Store::initialize`].
    pub async fn initialize_outbox(&self) -> Result<(), Error> {
        self.run(|connection| {
            connection.execute(include_str!("../migrations/0002_outbox_claim.sql"), &[])?;
            Ok(())
        })
        .await
    }
}

/// A caller-owned worker for one application-authorized tenant and registered
/// destination. Configure the transport for this binding before constructing it.
pub struct OutboxWorker<T> {
    store: Store,
    transport: T,
    tenant: String,
    destination: SubscriptionName,
    send_timeout: Duration,
    retry_delay: Duration,
}

impl<T: Transport> OutboxWorker<T> {
    /// Binds a configured transport to one exact tenant and destination.
    ///
    /// Both timing settings must be between 1 ms and 60 s. Since `Transport`
    /// takes an alias, choose the tenant's publisher in application configuration;
    /// tenant and destination headers have no bearing on route selection.
    pub fn new(
        store: Store,
        tenant: impl Into<String>,
        destination: SubscriptionName,
        transport: T,
        send_timeout: Duration,
        retry_delay: Duration,
    ) -> Result<Self, Error> {
        let tenant = tenant.into();
        if !valid_tenant(&tenant) {
            return Err(Error::Invalid("tenant must be 1 through 128 bytes"));
        }
        let bounds = Duration::from_millis(1)..=Duration::from_secs(60);
        if !bounds.contains(&send_timeout) || !bounds.contains(&retry_delay) {
            return Err(Error::Invalid("outbox send timeout or retry delay"));
        }
        Ok(Self {
            store,
            transport,
            tenant,
            destination,
            send_timeout,
            retry_delay,
        })
    }

    /// Claims at most one message. Both Oracle transactions finish independently
    /// of the network call. Dropped polls recover after lease expiry; a late
    /// result cannot settle a successor claim. A missing confirmation can still
    /// be followed by duplicate acceptance with the same envelope identity.
    pub async fn run_once(&mut self) -> Result<Outcome, PollError> {
        let tenant = self.tenant.clone();
        let destination = self.destination.clone();
        let lease = self.send_timeout + CLAIM_MARGIN;
        let Some(claim) = self
            .store
            .run(move |connection| {
                transaction(connection, || {
                    claim_one(connection, &tenant, &destination, lease)
                })
            })
            .await?
        else {
            return Ok(Outcome::Idle);
        };

        let now = Instant::now();
        if now >= claim.send_by {
            return Err(Error::StaleOutgoingClaim.into());
        }
        let deadline = (now + self.send_timeout).min(claim.send_by);
        let publication = match timeout_at(deadline, async {
            self.transport
                .publish(claim.key.destination().as_str(), &claim.envelope)
                .await
        })
        .await
        {
            Ok(Ok(())) => Publication::Confirmed,
            Ok(Err(TransportError::Rejected)) => Publication::Refused,
            _ => Publication::Uncertain,
        };

        let key = claim.key;
        let settle_key = key.clone();
        let retry_delay = self.retry_delay;
        let result = self
            .store
            .run(move |connection| {
                transaction(connection, || {
                    settle(
                        connection,
                        &settle_key,
                        claim.token,
                        publication,
                        retry_delay,
                    )
                })
            })
            .await;
        match result {
            Ok(()) => Ok(Outcome::Attempt { key, publication }),
            Err(source) => Err(PollError::Settlement {
                key,
                publication,
                source,
            }),
        }
    }
}

struct Claim {
    key: DeliveryKey,
    envelope: Envelope,
    token: Uuid,
    send_by: Instant,
}

fn claim_one(
    connection: &Connection,
    tenant: &str,
    destination: &SubscriptionName,
    lease: Duration,
) -> Result<Option<Claim>, Error> {
    // Oracle disallows FETCH FIRST with FOR UPDATE. SKIP LOCKED acquires the
    // row at fetch; disable prefetch and request just one row from OCI.
    let mut statement = connection
        .statement(
            "SELECT tenant_key, destination_key, message_id, envelope FROM raddle_custody
             WHERE tenant_key=:1 AND destination_key=:2 AND lane='O' AND outbox_refused=0
               AND (outbox_after IS NULL OR outbox_after<=SYSTIMESTAMP)
             ORDER BY COALESCE(outbox_after, stored_at), stored_at, message_id
             FOR UPDATE SKIP LOCKED",
        )
        .prefetch_rows(0)
        .fetch_array_size(1)
        .lob_locator()
        .build()?;
    type StoredRow = (Vec<u8>, Vec<u8>, Vec<u8>, Blob);
    let Some((stored_tenant, stored_destination, id, body)) = optional(
        statement
            .query_row_as::<StoredRow>(&[&tenant.as_bytes(), &destination.as_str().as_bytes()]),
    )?
    else {
        return Ok(None);
    };
    let stored_tenant = String::from_utf8(stored_tenant).map_err(|_| Error::Custody)?;
    let stored_destination = String::from_utf8(stored_destination).map_err(|_| Error::Custody)?;
    if stored_tenant != tenant || stored_destination != destination.as_str() {
        return Err(Error::Custody);
    }
    let key = DeliveryKey::new(
        stored_tenant,
        SubscriptionName::try_new(stored_destination).map_err(|_| Error::Custody)?,
        Uuid::from_slice(&id).map_err(|_| Error::Custody)?,
    )
    .map_err(|_| Error::Custody)?;
    let envelope = decode(&key, &read_blob(body)?)?;
    let token = Uuid::new_v4();
    let [tenant, destination, id] = key_bytes(&key);
    let token_bytes = token.as_bytes().as_slice();
    let lease_millis = lease.as_millis() as i64;
    let send_by = Instant::now() + lease - SETTLEMENT_MARGIN;
    let changed = connection.execute_named(
        "UPDATE raddle_custody SET outbox_token=:token,
           outbox_after=SYSTIMESTAMP+NUMTODSINTERVAL(:lease_ms/1000, 'SECOND')
         WHERE tenant_key=:tenant AND destination_key=:destination AND message_id=:message_id AND lane='O'
           AND outbox_refused=0 AND (outbox_after IS NULL OR outbox_after<=SYSTIMESTAMP)",
        &[
            ("tenant", &tenant),
            ("destination", &destination),
            ("message_id", &id),
            ("token", &token_bytes),
            ("lease_ms", &lease_millis),
        ],
    )?;
    if changed.row_count()? != 1 {
        return Err(Error::StaleOutgoingClaim);
    }
    Ok(Some(Claim {
        key,
        envelope,
        token,
        send_by,
    }))
}

fn settle(
    connection: &Connection,
    key: &DeliveryKey,
    token: Uuid,
    publication: Publication,
    retry_delay: Duration,
) -> Result<(), Error> {
    let [tenant, destination, id] = key_bytes(key);
    let token = token.as_bytes().as_slice();
    // The token and the database-clock deadline both fence every outcome. A new
    // claim can never be deleted or moved by an old poll.
    let fence =
        "WHERE tenant_key=:tenant AND destination_key=:destination AND message_id=:message_id
                 AND lane='O' AND outbox_token=:token AND outbox_after>SYSTIMESTAMP";
    let retry_millis = retry_delay.as_millis() as i64;
    let mut binds: Vec<(&str, &dyn ToSql)> = vec![
        ("tenant", &tenant),
        ("destination", &destination),
        ("message_id", &id),
        ("token", &token),
    ];
    let change = match publication {
        Publication::Confirmed => "DELETE FROM raddle_custody",
        Publication::Refused => {
            "UPDATE raddle_custody SET outbox_token=NULL, outbox_after=NULL, outbox_refused=1"
        }
        Publication::Uncertain => {
            binds.push(("retry_ms", &retry_millis));
            "UPDATE raddle_custody SET outbox_token=NULL,
                outbox_after=SYSTIMESTAMP+NUMTODSINTERVAL(:retry_ms/1000, 'SECOND')"
        }
    };
    let changed = connection.execute_named(&format!("{change} {fence}"), &binds)?;
    if changed.row_count()? != 1 {
        return Err(Error::StaleOutgoingClaim);
    }
    Ok(())
}
