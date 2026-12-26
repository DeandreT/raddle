//! Explicit Standard response and control queues. No discovery or automatic deletion.
//!
//! The application supplies an exclusive [`Owner`], not a clock-based lease. Persist
//! each [`Registration`] before exposing its queue. On restart pass only records
//! independently known to be retired to [`SystemQueues::cleanup`], one at a time.
//! Unlike Wolverine 6.62.0's literal prefix sweep, missing or invalid activity tags
//! never authorize deletion. The SQS tag read and delete are **not** atomic.

use std::collections::HashMap;
use std::time::Duration;

use aws_sdk_sqs::{Client, types::QueueAttributeName as Attribute};
use chrono::{DateTime, SecondsFormat, Utc};
use sha2::{Digest, Sha256};
use tokio::sync::oneshot;
use tokio::time::{Instant, Interval, MissedTickBehavior, interval_at};
use uuid::Uuid;

use crate::{
    Error, Queue, QueueName, Timing, Topology, config::client_without_retries, error::classify,
};

const ACTIVE: &str = "wolverine:last-active";
const GENERATION: &str = "raddle:generation";
const SCOPE: &str = "raddle:system-scope";
const PERIOD: Duration = Duration::from_secs(120);

/// Node identity supplied by the application's existing coordinator.
#[derive(Clone, Copy)]
pub enum Node {
    /// Unique host id, not the shared solo node number.
    Solo(Uuid),
    /// Elected node number.
    Assigned(u32),
}

/// Opting into control always includes the response queue.
#[derive(Clone, Copy)]
pub enum Mode {
    /// Response only.
    Response,
    /// Response and node control.
    WithControl,
}

/// A trusted physical name and incarnation. Client identifiers must be unique
/// across accounts, regions and endpoints, even when queue URLs coincide.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Identity {
    /// Stable trusted client key.
    pub client: String,
    /// Canonical system namespace (empty for unprefixed names).
    pub namespace: String,
    /// Complete broker name.
    pub name: String,
    /// Fresh non-reusable owner generation.
    pub generation: Uuid,
}

/// Store in the trusted owner's durable ledger, never reconstruct from broker tags.
#[derive(Clone, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Registration {
    /// Identity accepted by the owner.
    pub identity: Identity,
    /// URL returned by this client's creation request.
    pub url: String,
}

/// The application must exclude **all** writers by physical client and queue
/// name, including aliases, other generations and processes. A guard must not
/// expire, be revoked or allow name reuse while held. A local lock suffices
/// only for a fixture exclusively controlled by one process.
///
/// SQS requests can outlive cancellation, process failure or timeout. Before
/// granting retirement, durably quarantine the name against reacquisition
/// even after guard drop, until any possible outstanding operation is known
/// resolved. If that cannot be established, keep the name retired forever.
/// Return `None` whenever authority cannot be proven. No time-based takeover.
pub trait Owner {
    /// Exclusive reservation released by dropping it.
    type Guard: Send;

    /// Reserve a fresh name and generation before creation. Unrecorded or
    /// uncertain setup must remain quarantined until independently reconciled.
    fn try_create(&self, id: &Identity) -> Option<Self::Guard>;

    /// Verify the exact durable retirement record, including URL and generation,
    /// and exclude live holders and successors before any inspection or deletion.
    fn try_retire(&self, retired: &Registration) -> Option<Self::Guard>;
}

/// A single trusted connection and node plan. Construction performs no I/O.
pub struct SystemQueues<O> {
    client: Client,
    timing: Timing,
    owner: O,
    names: Vec<Identity>,
}

fn sanitize(input: &str) -> String {
    let mut text: String = input
        .encode_utf16()
        .map(|unit| match char::from_u32(unit.into()) {
            Some('.') => '-',
            Some(c) if c.is_ascii_alphanumeric() || matches!(c, '-' | '_') => c,
            _ => '_',
        })
        .collect();
    if text.len() > 80 {
        let digest = format!("{:x}", Sha256::digest(text.as_bytes()));
        text.truncate(71);
        text.push('-');
        text.push_str(&digest[..8]);
    }
    text
}

fn names(
    client: &str,
    prefix: Option<&str>,
    service: &str,
    node: Node,
    generation: Uuid,
    mode: Mode,
) -> Result<Vec<Identity>, Error> {
    if client.trim().is_empty() || service.trim().is_empty() || generation.is_nil() {
        return Err(Error::Configuration);
    }
    let node = match node {
        Node::Solo(id) if !id.is_nil() => id.simple().to_string(),
        Node::Assigned(n) => n.to_string(),
        _ => return Err(Error::Configuration),
    };
    let namespace = prefix
        .map(|p| {
            sanitize(p.trim())
                .trim_matches(['-', '_'])
                .to_ascii_lowercase()
        })
        .unwrap_or_default();
    if prefix.is_some() && namespace.is_empty() {
        return Err(Error::Configuration);
    }
    let make = |suffix: String| {
        let full = if namespace.is_empty() {
            suffix
        } else {
            format!("{namespace}-{suffix}")
        };
        Identity {
            client: client.into(),
            namespace: namespace.clone(),
            name: sanitize(&full).to_ascii_lowercase(),
            generation,
        }
    };
    let mut result = vec![make(format!("wolverine.response.{service}.{node}"))];
    if matches!(mode, Mode::WithControl) {
        result.push(make(format!("wolverine.control.{node}")));
    }
    Ok(result)
}

fn scope(id: &Identity) -> String {
    let mut hash = Sha256::new();
    for field in [&id.client, &id.namespace, &id.name] {
        hash.update((field.len() as u64).to_be_bytes());
        hash.update(field.as_bytes());
    }
    format!("{:x}", hash.finalize())
}

fn timestamp() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Micros, true)
}

fn heartbeat() -> Interval {
    let mut ticks = interval_at(Instant::now() + PERIOD, PERIOD);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    ticks
}

/// Non-error outcome for a single retirement candidate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Cleanup {
    /// Different identity, missing ownership evidence or no exclusive authority.
    Unproven,
    /// Missing, invalid, future or insufficiently old activity timestamp.
    Protected,
    /// Broker accepted deletion of the retired generation.
    Deleted,
}

fn owned(tags: &HashMap<String, String>, id: &Identity) -> bool {
    tags.get(GENERATION) == Some(&id.generation.to_string()) && tags.get(SCOPE) == Some(&scope(id))
}

fn eligible(
    tags: &HashMap<String, String>,
    id: &Identity,
    now: DateTime<Utc>,
) -> Result<(), Cleanup> {
    if !owned(tags, id) {
        return Err(Cleanup::Unproven);
    }
    let last = tags
        .get(ACTIVE)
        .and_then(|v| DateTime::parse_from_rfc3339(v).ok())
        .ok_or(Cleanup::Protected)?;
    if now.signed_duration_since(last.with_timezone(&Utc)) <= chrono::Duration::seconds(300) {
        return Err(Cleanup::Protected);
    }
    Ok(())
}

async fn tags(
    client: &Client,
    timing: Timing,
    queue: &Queue,
) -> Result<HashMap<String, String>, Error> {
    let response = timing
        .run(client.list_queue_tags().queue_url(queue.url()).send())
        .await?
        .map_err(|e| classify(e, false))?;
    Ok(response.tags().cloned().unwrap_or_default())
}

impl<O: Owner> SystemQueues<O> {
    /// Explicit opt-in. Prefix and mode are combined before deriving either name.
    /// Use the same stable client binding and original plan to inspect retired records.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        client: Client,
        client_key: &str,
        owner: O,
        prefix: Option<&str>,
        service: &str,
        node: Node,
        generation: Uuid,
        mode: Mode,
        timing: Timing,
    ) -> Result<Self, Error> {
        Ok(Self {
            client: client_without_retries(&client),
            timing,
            owner,
            names: names(client_key, prefix, service, node, generation, mode)?,
        })
    }

    /// Response first, then optional control. Activate and record each separately
    /// so a failed second setup never loses the first registration.
    pub fn identities(&self) -> &[Identity] {
        &self.names
    }

    /// Create a fresh queue; never adopt or retag an existing queue. The owner
    /// must reserve the physical name throughout setup, use and refresh.
    pub async fn create(&self, id: &Identity) -> Result<Active<O::Guard>, Error> {
        if !self.names.contains(id) {
            return Err(Error::Configuration);
        }
        let guard = self.owner.try_create(id).ok_or(Error::Rejected)?;
        let lookup = self.client.get_queue_url().queue_name(&id.name);
        match self.timing.run(lookup.send()).await? {
            Ok(_) => return Err(Error::Rejected),
            Err(e)
                if e.as_service_error()
                    .is_some_and(|e| e.is_queue_does_not_exist()) =>
            {
                ()
            }
            Err(e) => return Err(classify(e, false)),
        }
        let created = timestamp();
        let request = self
            .client
            .create_queue()
            .queue_name(&id.name)
            .attributes(Attribute::MessageRetentionPeriod, "300")
            .tags(ACTIVE, &created)
            .tags(GENERATION, id.generation.to_string())
            .tags(SCOPE, scope(id));
        let response = self
            .timing
            .run(request.send())
            .await?
            .map_err(|e| classify(e, false))?;
        let queue = Queue::from_url(response.queue_url().ok_or(Error::Uncertain)?)?;
        if queue.name().as_str() != id.name {
            return Err(Error::Uncertain);
        }
        // CreateQueue can return an existing queue. Never repair or refresh
        // a name without a positive readback of this exact setup.
        let observed = tags(&self.client, self.timing, &queue)
            .await
            .map_err(|_| Error::Uncertain)?;
        if !owned(&observed, id) || observed.get(ACTIVE) != Some(&created) {
            return Err(Error::Uncertain);
        }
        let registration = Registration {
            identity: id.clone(),
            url: queue.url().into(),
        };
        Ok(Active {
            queue,
            registration,
            client: self.client.clone(),
            timing: self.timing,
            _guard: guard,
        })
    }

    /// Inspect exactly one trusted retirement. A read failure is not absence.
    /// On uncertainty leave the owner's quarantine in force. Independent records
    /// can be processed only under their own exclusive reservations.
    pub async fn cleanup(&self, retired: &Registration) -> Result<Cleanup, Error> {
        let id = &retired.identity;
        if !self.names.contains(id) {
            return Ok(Cleanup::Unproven);
        }
        let Some(_guard) = self.owner.try_retire(retired) else {
            return Ok(Cleanup::Unproven);
        };
        let topology = Topology::new(self.client.clone(), self.timing);
        let queue = topology.resolve(&QueueName::new(&id.name)?, None).await?;
        if queue.url() != retired.url {
            return Ok(Cleanup::Unproven);
        }
        let observed = tags(&self.client, self.timing, &queue).await?;
        if let Err(reason) = eligible(&observed, id, Utc::now()) {
            return Ok(reason);
        }
        topology.delete(&queue).await?;
        Ok(Cleanup::Deleted)
    }
}

/// A live owner reservation. Stop using all queue clones before releasing it.
/// Dropping this handle never deletes a queue.
pub struct Active<G> {
    queue: Queue,
    registration: Registration,
    client: Client,
    timing: Timing,
    _guard: G,
}

impl<G> Active<G> {
    /// Real resolved queue for application publishers or receivers on this client.
    pub fn queue(&self) -> &Queue {
        &self.queue
    }

    /// Persist this exact receipt with the coordinator.
    pub fn registration(&self) -> &Registration {
        &self.registration
    }

    /// Caller-owned routine. Send or drop the stop sender and await this future
    /// (or join its task). No detached work. Finish an in-flight bounded request
    /// before returning. Surface the first refresh error to the owner.
    pub async fn run(&mut self, mut stop: oneshot::Receiver<()>) -> Result<(), Error> {
        let mut ticks = heartbeat();
        loop {
            tokio::select! {
                biased;
                _ = &mut stop => return Ok(()),
                _ = ticks.tick() => {
                    let request = self.client.tag_queue().queue_url(self.queue.url()).tags(ACTIVE,timestamp());
                    self.timing.run(request.send()).await?.map_err(|e| classify(e,false))?;
                }
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn response_and_control_follow_the_final_prefix_and_node() {
        let generation = Uuid::new_v4();
        let pair = names(
            "west",
            Some(" __App.A- "),
            "Service X",
            Node::Assigned(42),
            generation,
            Mode::WithControl,
        )
        .unwrap();
        assert_eq!(pair[0].name, "app-a-wolverine-response-service_x-42");
        assert_eq!(pair[1].name, "app-a-wolverine-control-42");
        assert!(
            names(
                "west",
                Some(" _.- "),
                "Svc",
                Node::Assigned(1),
                generation,
                Mode::Response
            )
            .is_err()
        );
        let solo = |node| {
            names(
                "west",
                None,
                "Svc",
                Node::Solo(node),
                generation,
                Mode::Response,
            )
            .unwrap()
        };
        let one = solo(Uuid::from_u128(1));
        assert_eq!(one.len(), 1);
        assert_eq!(
            one[0].name,
            "wolverine-response-svc-00000000000000000000000000000001"
        );
        assert_ne!(one, solo(Uuid::from_u128(2)));
        let long = "a".repeat(81);
        assert_eq!(sanitize(&long).len(), 80);
        assert_ne!(sanitize(&long), sanitize(&(long + "b")));
    }

    #[test]
    fn stale_requires_matching_ownership_and_strictly_more_than_five_minutes() {
        let id = names(
            "east",
            None,
            "Svc",
            Node::Assigned(3),
            Uuid::new_v4(),
            Mode::Response,
        )
        .unwrap()
        .remove(0);
        let now = DateTime::parse_from_rfc3339("2026-01-01T00:05:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let mut tags = HashMap::from([
            (GENERATION.into(), id.generation.to_string()),
            (SCOPE.into(), scope(&id)),
        ]);
        assert_eq!(eligible(&tags, &id, now), Err(Cleanup::Protected));
        for time in ["invalid", "2026-01-01T00:06:00Z", "2026-01-01T00:00:00Z"] {
            tags.insert(ACTIVE.into(), time.into());
            assert_eq!(eligible(&tags, &id, now), Err(Cleanup::Protected));
        }
        tags.insert(ACTIVE.into(), "2025-12-31T23:59:59.999999Z".into());
        assert_eq!(eligible(&tags, &id, now), Ok(()));
        tags.remove(SCOPE);
        assert!(!owned(&tags, &id));
        tags.insert(SCOPE.into(), "other".into());
        assert!(!owned(&tags, &id));
        tags.insert(SCOPE.into(), scope(&id));
        tags.remove(GENERATION);
        assert!(!owned(&tags, &id));
        tags.insert(GENERATION.into(), Uuid::new_v4().to_string());
        assert_eq!(eligible(&tags, &id, now), Err(Cleanup::Unproven));
    }

    #[tokio::test(start_paused = true)]
    async fn first_heartbeat_is_delayed_and_missed_ticks_do_not_burst() {
        let start = Instant::now();
        let mut ticks = heartbeat();
        assert_eq!(ticks.tick().await - start, Duration::from_secs(120));
        tokio::time::advance(Duration::from_secs(365)).await;
        ticks.tick().await;
        assert_eq!(ticks.tick().await - start, Duration::from_secs(600));
    }
}
