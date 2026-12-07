//! Bounded, synchronous Oracle sessions for durable Raddle custody.

use std::{
    io::{Read, Write},
    sync::Arc,
    time::Duration,
};

use oracle::sql_type::Blob;
use oracle::{Connection, Connector, ErrorKind};
use raddle::{
    SubscriptionName,
    wire::{Envelope, EnvelopeLimits, WireError},
};
use tokio::sync::Semaphore;
use uuid::Uuid;

mod dead_letters;
pub mod external_tables;
pub mod inbox;
mod inbox_nodes;
pub mod native_queue;
pub mod outbox;
mod scheduled;
mod scheduled_query;
pub use scheduled_query::{ScheduledBooking, ScheduledFilter, ScheduledPage};
mod scope;
pub use dead_letters::{DeadLetter, DeadLetterRecord};
pub use inbox_nodes::InboxNode;
pub use scope::{Bind, QueryRow, Scope};

/// An Oracle store operation failure. Driver failures omit SQL and credentials.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// Invalid caller-supplied custody or configuration.
    #[error("invalid oracle store input: {0}")]
    Invalid(&'static str),
    /// A canonical wire envelope could not be validated.
    #[error(transparent)]
    Wire(#[from] WireError),
    /// The same delivery identity was previously stored with different bytes.
    #[error("oracle delivery identity conflicts with retained custody")]
    IdentityConflict,
    /// No blocking session slot is currently available.
    #[error("oracle store session capacity reached")]
    Busy,
    /// Another transaction owns the requested inbox or membership row.
    #[error("oracle inbox delivery is locked")]
    Locked,
    /// The inbox delivery is still reserved for a persisted node.
    #[error("oracle inbox delivery is reserved for a node")]
    InboxOwned,
    /// The inbox node is no longer registered or its deadline has expired.
    #[error("oracle inbox node is no longer live")]
    InboxNodeDeparted,
    /// The failed attempt no longer owns the same pending intake for settlement.
    #[error("oracle inbox delivery changed before dead-letter settlement")]
    StaleInboxDelivery,
    /// A rolled-back handler's separate dead-letter settlement did not report success.
    #[error("oracle inbox dead-letter move failed: {source}")]
    DeadLetterMove {
        /// The discovered key to reconcile after a failed or uncertain move.
        key: DeliveryKey,
        /// The settlement error, independent of the handler's refusal.
        #[source]
        source: Box<Error>,
    },
    /// An outgoing claim no longer authorizes publication or settlement.
    #[error("oracle outgoing claim is no longer current")]
    StaleOutgoingClaim,
    /// The application refused handling; its transaction was rolled back.
    #[error("oracle inbox handler refused the delivery")]
    Rejected,
    /// The handler tried to return success after a failed scoped operation.
    #[error("oracle handler transaction is rollback-only")]
    RollbackOnly,
    /// The stored state or wire identity disagrees with the durable key.
    #[error("oracle custody metadata is inconsistent")]
    Custody,
    /// A bounded BLOB read or write failed.
    #[error("oracle envelope BLOB could not be transferred")]
    BlobIo,
    /// The blocking task did not return a result.
    #[error("oracle blocking operation did not finish normally")]
    BlockingTask,
    /// DML may have committed. Inspect custody before deciding what to repeat.
    #[error("oracle commit outcome is unknown")]
    CommitUnknown,
    /// Rollback did not report success.
    #[error("oracle rollback did not report success")]
    RollbackUnknown,
    /// Oracle or ODPI-C rejected an operation.
    #[error("oracle operation failed (ORA {oracle_code:?}, DPI {dpi_code:?})")]
    Database {
        /// Oracle error code, where present.
        oracle_code: Option<i32>,
        /// ODPI-C error code, where present.
        dpi_code: Option<i32>,
    },
}

impl From<oracle::Error> for Error {
    fn from(error: oracle::Error) -> Self {
        Self::Database {
            oracle_code: error.oci_code(),
            dpi_code: error.dpi_code(),
        }
    }
}

/// A trusted tenant plus an exact native destination and envelope UUID.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeliveryKey {
    tenant: String,
    destination: SubscriptionName,
    message_id: Uuid,
}

impl DeliveryKey {
    /// Validates a key using the tenant chosen and authorized by the application.
    pub fn new(
        tenant: impl Into<String>,
        destination: SubscriptionName,
        message_id: Uuid,
    ) -> Result<Self, Error> {
        let tenant = tenant.into();
        if !valid_tenant(&tenant) || message_id.is_nil() {
            return Err(Error::Invalid("tenant length or message ID"));
        }
        Ok(Self {
            tenant,
            destination,
            message_id,
        })
    }

    /// Tenant supplied by the application, never read from wire headers.
    pub fn tenant(&self) -> &str {
        &self.tenant
    }

    /// Local subscriber or outgoing destination alias.
    pub fn destination(&self) -> &SubscriptionName {
        &self.destination
    }

    /// Native wire message UUID; fan-out entries retain the same UUID.
    pub fn message_id(&self) -> Uuid {
        self.message_id
    }
}

/// Persisted inbox disposition for a single delivery.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InboxState {
    /// Custody is committed and unhandled. An opt-in node reservation can hold
    /// it out of ordinary polling; inspect it with [`Store::incoming_owner`].
    Pending,
    /// Waiting for a due-time promotion before handling.
    Scheduled,
    /// The handler committed. The key still prevents duplicate processing.
    Handled,
}

/// Result of durable incoming admission.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admission {
    /// This call committed new custody.
    Accepted,
    /// Identical bytes are already held at this key; inspect the disposition.
    Duplicate(InboxState),
}

/// Result of trying to handle one exact durable inbox delivery.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Handling<T> {
    /// There is no incoming delivery under this key.
    Missing,
    /// The delivery was already handled. The callback did not run.
    AlreadyHandled,
    /// The delivery still needs scheduled promotion. The callback did not run.
    Scheduled,
    /// Handler effects, outgoing custody and the handled marker committed.
    Applied(T),
}

#[derive(Clone, Copy)]
enum Lane {
    Incoming,
    Outgoing,
}

impl Lane {
    fn bind(self) -> &'static str {
        match self {
            Self::Incoming => "I",
            Self::Outgoing => "O",
        }
    }

    fn initial(self) -> &'static str {
        match self {
            Self::Incoming => "P",
            Self::Outgoing => "O",
        }
    }
}

fn inbox_state(state: &str) -> Result<InboxState, Error> {
    match state {
        "P" | "N" => Ok(InboxState::Pending),
        "S" => Ok(InboxState::Scheduled),
        "H" => Ok(InboxState::Handled),
        _ => Err(Error::Custody),
    }
}

/// Store using its own connection per operation. Clones share its session bound.
#[derive(Clone)]
pub struct Store {
    connector: Arc<Connector>,
    slots: Arc<Semaphore>,
}

impl Store {
    /// Configures a normal Oracle application connection, without opening it.
    ///
    /// Use a connect descriptor with a finite Oracle Net connect timeout.
    /// `max_sessions` is from 1 through 32; excess calls fail fast.
    pub fn new(
        username: impl Into<String>,
        password: impl Into<String>,
        connect_descriptor: impl Into<String>,
        max_sessions: usize,
    ) -> Result<Self, Error> {
        if !(1..=32).contains(&max_sessions) {
            return Err(Error::Invalid("session limit must be in 1..=32"));
        }
        Ok(Self {
            connector: Arc::new(Connector::new(username, password, connect_descriptor)),
            slots: Arc::new(Semaphore::new(max_sessions)),
        })
    }

    /// Creates the one custody table in a fresh, app-owned Oracle schema.
    ///
    /// Run once, separately from business transactions. An existing object is
    /// an error; this does not alter or adopt a preexisting table.
    pub async fn initialize(&self) -> Result<(), Error> {
        self.run(|connection| {
            connection.execute(include_str!("../migrations/0001_custody.sql"), &[])?;
            Ok(())
        })
        .await
    }

    /// Stores an incoming message before handling. Equivalent duplicates return
    /// their current state; the store never overwrites different retained bytes.
    pub async fn admit(&self, key: DeliveryKey, envelope: Envelope) -> Result<Admission, Error> {
        let bytes = encode(&key, &envelope)?;
        self.run(move |connection| {
            transaction(connection, || {
                match insert(connection, &key, Lane::Incoming, &bytes)? {
                    None => Ok(Admission::Accepted),
                    Some(state) => Ok(Admission::Duplicate(inbox_state(&state)?)),
                }
            })
        })
        .await
    }

    /// Reads the already authorized tenant's incoming disposition for this key.
    pub async fn incoming_state(&self, key: DeliveryKey) -> Result<Option<InboxState>, Error> {
        self.run(move |connection| {
            let sql = "SELECT state FROM raddle_custody
                       WHERE tenant_key=:1 AND destination_key=:2 AND message_id=:3 AND lane='I'";
            let [tenant, destination, id] = key_bytes(&key);
            optional(connection.query_row_as::<String>(sql, &[&tenant, &destination, &id]))?
                .map(|state| inbox_state(&state))
                .transpose()
        })
        .await
    }

    /// Loads staged outgoing content for one exact, already authorized delivery.
    ///
    /// This is a read, not a send, claim or settlement.
    pub async fn outgoing(&self, key: DeliveryKey) -> Result<Option<Envelope>, Error> {
        self.run(move |connection| {
            fetch(connection, &key, Lane::Outgoing, false)?
                .map(|(_, bytes)| decode(&key, &bytes))
                .transpose()
        })
        .await
    }

    /// Locks one unreserved pending delivery, runs a handler and marks it handled.
    ///
    /// Business DML, outgoing custody and the marker use the same session and
    /// commit together. A handler error rolls them back, leaving pending custody.
    /// The handler must not perform external side effects or use another session
    /// for work that is meant to be atomic here.
    /// A delivery with a persisted node reservation returns [`Error::InboxOwned`].
    ///
    /// After dispatch to the blocking executor, dropping the future does not
    /// cancel the transaction. Use the original key to reconcile its outcome.
    pub async fn handle<T, F>(&self, key: DeliveryKey, handler: F) -> Result<Handling<T>, Error>
    where
        T: Send + 'static,
        F: FnOnce(&Envelope, &mut Scope<'_>) -> Result<T, Error> + Send + 'static,
    {
        let store = self.clone();
        self.run(move |connection| {
            transaction(connection, || {
                let Some((state, bytes)) = fetch(connection, &key, Lane::Incoming, true)? else {
                    return Ok(Handling::Missing);
                };
                if state == "N" {
                    return Err(Error::InboxOwned);
                }
                match inbox_state(&state)? {
                    InboxState::Handled => Ok(Handling::AlreadyHandled),
                    InboxState::Scheduled => Ok(Handling::Scheduled),
                    InboxState::Pending => {
                        let value = store.apply_pending(connection, &key, &bytes, handler)?;
                        Ok(Handling::Applied(value))
                    }
                }
            })
        })
        .await
    }

    // The caller owns the transaction and has locked this pending inbox row.
    fn apply_pending<T>(
        &self,
        connection: &Connection,
        key: &DeliveryKey,
        bytes: &[u8],
        handler: impl FnOnce(&Envelope, &mut Scope<'_>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let envelope = decode(key, bytes)?;
        let mut scope = Scope::new(connection, key, self);
        let value = handler(&envelope, &mut scope)?;
        if scope.is_rollback_only() {
            return Err(Error::RollbackOnly);
        }
        let sql = "UPDATE raddle_custody SET state='H', handled_at=SYSTIMESTAMP
                   WHERE tenant_key=:1 AND destination_key=:2 AND message_id=:3 AND lane='I' AND state='P'";
        let [tenant, destination, id] = key_bytes(key);
        if connection
            .execute(sql, &[&tenant, &destination, &id])?
            .row_count()?
            != 1
        {
            return Err(Error::Custody);
        }
        Ok(value)
    }

    async fn run<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&Connection) -> Result<T, Error> + Send + 'static,
    ) -> Result<T, Error> {
        let permit = Arc::clone(&self.slots)
            .try_acquire_owned()
            .map_err(|_| Error::Busy)?;
        let connector = Arc::clone(&self.connector);
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let mut connection = connector.connect()?;
            connection.set_autocommit(false);
            connection.set_call_timeout(Some(Duration::from_secs(5)))?;
            operation(&connection)
        })
        .await
        .map_err(|_| Error::BlockingTask)?
    }
}

fn transaction<T>(
    connection: &Connection,
    operation: impl FnOnce() -> Result<T, Error>,
) -> Result<T, Error> {
    match operation() {
        Ok(value) => {
            connection.commit().map_err(|_| Error::CommitUnknown)?;
            Ok(value)
        }
        Err(error) => {
            connection.rollback().map_err(|_| Error::RollbackUnknown)?;
            Err(error)
        }
    }
}

fn key_bytes(key: &DeliveryKey) -> [&[u8]; 3] {
    [
        key.tenant.as_bytes(),
        key.destination.as_str().as_bytes(),
        key.message_id.as_bytes(),
    ]
}

fn valid_tenant(tenant: &str) -> bool {
    (1..=128).contains(&tenant.len())
}

fn encode(key: &DeliveryKey, envelope: &Envelope) -> Result<Vec<u8>, Error> {
    if envelope.id() != key.message_id {
        return Err(Error::Invalid("delivery key does not match envelope ID"));
    }
    envelope.validate(EnvelopeLimits::default())?;
    Ok(envelope.to_vec()?)
}

fn decode(key: &DeliveryKey, bytes: &[u8]) -> Result<Envelope, Error> {
    let envelope = Envelope::from_slice(bytes, EnvelopeLimits::default())?;
    if envelope.id() != key.message_id {
        return Err(Error::Custody);
    }
    Ok(envelope)
}

fn optional<T>(result: oracle::Result<T>) -> Result<Option<T>, Error> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error) if error.kind() == ErrorKind::NoDataFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn fetch(
    connection: &Connection,
    key: &DeliveryKey,
    lane: Lane,
    lock: bool,
) -> Result<Option<(String, Vec<u8>)>, Error> {
    let sql = "SELECT state,envelope FROM raddle_custody
               WHERE tenant_key=:1 AND destination_key=:2 AND message_id=:3 AND lane=:4";
    let locked = format!("{sql} FOR UPDATE NOWAIT");
    let mut statement = connection
        .statement(if lock { &locked } else { sql })
        .lob_locator()
        .build()?;
    let [tenant, destination, id] = key_bytes(key);
    let result =
        statement.query_row_as::<(String, Blob)>(&[&tenant, &destination, &id, &lane.bind()]);
    if lock
        && result
            .as_ref()
            .is_err_and(|error| error.oci_code() == Some(54))
    {
        return Err(Error::Locked);
    }
    let Some((state, blob)) = optional(result)? else {
        return Ok(None);
    };
    Ok(Some((state, read_blob(blob)?)))
}

fn read_blob(blob: Blob) -> Result<Vec<u8>, Error> {
    let maximum = EnvelopeLimits::default().max_bytes;
    let mut bytes = Vec::new();
    blob.take(maximum as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| Error::BlobIo)?;
    if bytes.len() > maximum {
        return Err(Error::Custody);
    }
    Ok(bytes)
}

/// `None` is insertion; `Some` is retained state for byte-identical custody.
fn insert(
    connection: &Connection,
    key: &DeliveryKey,
    lane: Lane,
    bytes: &[u8],
) -> Result<Option<String>, Error> {
    let body = envelope_blob(connection, bytes)?;
    let [tenant, destination, id] = key_bytes(key);
    let result = connection.execute(
        "INSERT INTO raddle_custody (tenant_key,destination_key,message_id,lane,state,envelope)
         VALUES (:1,:2,:3,:4,:5,:6)",
        &[
            &tenant,
            &destination,
            &id,
            &lane.bind(),
            &lane.initial(),
            &body,
        ],
    );
    match result {
        Ok(_) => Ok(None),
        Err(error) if error.oci_code() == Some(1) => {
            let (state, existing) = fetch(connection, key, lane, false)?.ok_or(Error::Custody)?;
            if bytes != existing {
                return Err(Error::IdentityConflict);
            }
            Ok(Some(state))
        }
        Err(error) => Err(error.into()),
    }
}

fn envelope_blob(connection: &Connection, bytes: &[u8]) -> Result<Blob, Error> {
    let mut body = Blob::new(connection)?;
    body.write_all(bytes).map_err(|_| Error::BlobIo)?;
    Ok(body)
}
