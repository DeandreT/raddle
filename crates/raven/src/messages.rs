use chrono::{DateTime, Utc};
use raddle::{
    SubscriptionName,
    wire::{Envelope, EnvelopeLimits},
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

use crate::{Error, Revision, Session};

/// How ordinary inbox duplicates are identified inside the selected tenant.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Identity {
    /// Any prior admission for the same message ID owns the inbox identity.
    IdOnly,
    /// Each destination owns its own admission for that message ID.
    IdAndDestination,
}

/// Durable incoming or outgoing storage.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Lane {
    /// Ordinary incoming handling.
    Incoming,
    /// Independently confirmed outgoing publication.
    Outgoing,
}

/// A scheduled, handled, or dead delivery in one queue lane.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum State {
    /// Ready once the due time has passed.
    Pending,
    /// Handler or outgoing publication has settled; retained for deduplication.
    Handled,
    /// Retained for explicitly authorized replay.
    Dead,
}

/// A transition applied against one observed delivery.
pub enum Settlement {
    /// Commit a handler's results or an already confirmed outgoing publish.
    Handled,
    /// Retry at a new time while retaining the original admitted bytes.
    Retry(DateTime<Utc>),
    /// Stop ordinary attempts and retain the delivery for explicit replay.
    Dead,
    /// Make an exact dead delivery pending at the supplied time.
    Replay(DateTime<Utc>),
}

/// Persistent custody of an original native wire envelope.
#[derive(Clone, Serialize, Deserialize)]
pub struct Delivery {
    scope: String,
    bytes: String,
    destination: String,
    lane: Lane,
    state: State,
    due: DateTime<Utc>,
    due_ms: i64,
    failures: u32,
}

impl Delivery {
    /// Validates and decodes the original admitted envelope.
    pub fn envelope(&self) -> Result<Envelope, Error> {
        Envelope::from_slice(self.bytes.as_bytes(), EnvelopeLimits::default())
            .map_err(|_| Error::Content)
    }

    /// The originally configured destination.
    pub fn destination(&self) -> &str {
        &self.destination
    }

    /// Current custody state.
    pub fn state(&self) -> State {
        self.state
    }

    /// Earliest eligible execution or publication.
    pub fn due_at(&self) -> DateTime<Utc> {
        self.due
    }

    /// Number of persisted failures before handling or replay.
    pub fn failures(&self) -> u32 {
        self.failures
    }
}

impl Session {
    /// Stages immutable admission. A conflicting identity refuses the entire
    /// session; inspect the existing record to distinguish exact duplicates.
    pub fn admit(
        &mut self,
        lane: Lane,
        destination: &SubscriptionName,
        envelope: &Envelope,
        due: DateTime<Utc>,
    ) -> Result<(), Error> {
        let key = self.delivery_key(lane, destination, envelope.id())?;
        let bytes = String::from_utf8(envelope.to_vec().map_err(|_| Error::Content)?)
            .map_err(|_| Error::Content)?;
        let delivery = Delivery {
            scope: self.key("scope", &[])?,
            bytes,
            destination: destination.as_str().into(),
            lane,
            state: State::Pending,
            due,
            due_ms: due.timestamp_millis(),
            failures: 0,
        };
        self.put(key, "RaddleDeliveries", Some(String::new()), &delivery)
    }

    /// Reads exact custody and the change vector required for its next transition.
    pub async fn load_delivery(
        &self,
        lane: Lane,
        destination: &SubscriptionName,
        id: Uuid,
    ) -> Result<Option<Revision<Delivery>>, Error> {
        let key = self.delivery_key(lane, destination, id)?;
        let record: Option<Revision<Delivery>> = self.get(key).await?;
        if let Some(record) = &record {
            let original = record.value.envelope()?;
            let actual =
                SubscriptionName::try_new(&record.value.destination).map_err(|_| Error::Content)?;
            if original.id() != id
                || record.value.scope != self.key("scope", &[])?
                || record.value.due_ms != record.value.due.timestamp_millis()
                || self.delivery_key(record.value.lane, &actual, id)?
                    != self.delivery_key(lane, destination, id)?
            {
                return Err(Error::Content);
            }
        }
        Ok(record)
    }

    /// Lists a bounded set of due deliveries for a configured route. Raven's
    /// index may lag a committed session; the change vector still fences writes.
    pub async fn due_deliveries(
        &self,
        lane: Lane,
        destination: &SubscriptionName,
        now: DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<Revision<Delivery>>, Error> {
        if !(1..=64).contains(&limit) {
            return Err(Error::Invalid);
        }
        let scope = self.key("scope", &[])?;
        let results: Vec<Revision<Delivery>> = self
            .query(
                "from RaddleDeliveries
             where value.scope = $scope and value.lane = $lane and value.destination = $route
               and value.state = 'Pending' and value.due_ms <= $now
             order by value.due_ms as long, id() as string
             limit 0, $limit",
                json!({ "scope": scope, "lane": lane, "route": destination.as_str(),
                "now": now.timestamp_millis(), "limit": limit }),
                limit,
            )
            .await?;
        let mut eligible = Vec::with_capacity(results.len());
        for item in results {
            let body = item.value();
            let id = body.envelope()?.id();
            if body.scope != scope
                || body.lane != lane
                || body.state != State::Pending
                || body.destination() != destination.as_str()
                || body.due_ms != body.due.timestamp_millis()
                || self.delivery_key(lane, destination, id)? != item.key
            {
                return Err(Error::Content);
            }
            if body.due <= now {
                eligible.push(item);
            }
        }
        Ok(eligible)
    }

    /// Stages a due delivery's exact settlement, or an explicit dead-letter replay.
    /// A losing concurrent settlement rolls back all commands in the session.
    pub fn settle(
        &mut self,
        delivery: &Revision<Delivery>,
        now: DateTime<Utc>,
        action: Settlement,
    ) -> Result<(), Error> {
        let mut next = delivery.value.clone();
        match (next.state, action) {
            (State::Dead, Settlement::Replay(due)) => {
                next.state = State::Pending;
                next.due = due;
                next.due_ms = due.timestamp_millis();
            }
            (State::Pending, Settlement::Handled) if next.due <= now => next.state = State::Handled,
            (State::Pending, Settlement::Dead) if next.due <= now => {
                next.state = State::Dead;
                next.failures = next.failures.saturating_add(1);
            }
            (State::Pending, Settlement::Retry(due)) if next.due <= now => {
                next.due = due;
                next.due_ms = due.timestamp_millis();
                next.failures = next.failures.saturating_add(1);
            }
            _ => return Err(Error::Ineligible),
        }
        self.update(delivery, "delivery", "RaddleDeliveries", &next)
    }

    fn delivery_key(
        &self,
        lane: Lane,
        destination: &SubscriptionName,
        id: Uuid,
    ) -> Result<String, Error> {
        if id.is_nil() {
            return Err(Error::Invalid);
        }
        let id = id.to_string();
        match (lane, self.store.identity) {
            (Lane::Incoming, Identity::IdOnly) => self.key("delivery", &["incoming", "id", &id]),
            (Lane::Incoming, Identity::IdAndDestination) => self.key(
                "delivery",
                &["incoming", "destination", destination.as_str(), &id],
            ),
            (Lane::Outgoing, _) => self.key("delivery", &["outgoing", destination.as_str(), &id]),
        }
    }
}
