use std::collections::{BTreeMap, BTreeSet};
use std::marker::PhantomData;
use std::time::Duration;

use chrono::{DateTime, Utc};
use futures_util::future::join_all;
use futures_util::stream::{self, StreamExt};
use raddle::SubscriptionName;
use raddle::wire::{Envelope, EnvelopeLimits, EnvelopeMetadata, WireMessage};
use raddle_postgres::grouping::Grouping;
use raddle_postgres::{Delivery, DeliveryKind, Error as StoreError, Store};
use sha2::{Digest, Sha256};
use tokio::time::timeout;
use tonic::metadata::AsciiMetadataValue;
use tonic::transport::Channel;
use tonic::{Code, Request};
use uuid::Uuid;

use crate::protocol::subscriber_client::SubscriberClient;
use crate::protocol::{
    AcknowledgeRequest, ModifyAckDeadlineRequest, PubsubMessage, PullRequest, ReceivedMessage,
};

const MAX_PULL: i32 = 8;
const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
const PULL_TIMEOUT: Duration = Duration::from_secs(15);
const STORE_TIMEOUT: Duration = Duration::from_secs(5);
const SETTLE_TIMEOUT: Duration = Duration::from_secs(3);
const ENVELOPE_CONTENT_TYPE: &str = "application/vnd.raddle.envelope+json";

/// Subscriber configuration or pull-level failure, before a batch is processed.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// A configured resource name, tenant, destination or wire contract is invalid.
    #[error("invalid Pub/Sub subscription binding")]
    Configuration,
    /// Pull failed or the broker did not return before the poll budget expired.
    #[error("Pub/Sub Pull failed: {0}")]
    Pull(Code),
    /// The broker exceeded the batch count or supplied empty or repeated settlement handles.
    #[error("invalid Pub/Sub Pull response")]
    InvalidResponse,
}

/// The local custody decision, independent of the broker's settlement response.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum Custody {
    /// A new job or matching existing job is committed.
    Committed,
    /// The message cannot be mapped to the configured wire type.
    Invalid,
    /// This provider message ID or grouped envelope ID already has different content in custody.
    Conflict,
    /// Custody was not established, including a possibly uncertain commit.
    Unavailable,
}

/// One delivery's custody and broker settlement attempt. Contains no ack token.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeliveryReport {
    /// Broker message ID, if the message carried a valid one.
    pub message_id: Option<String>,
    /// Whether durable local custody was established.
    pub custody: Custody,
    /// Result of `Acknowledge` if committed, or `ModifyAckDeadline(0)` otherwise.
    /// A failed RPC leaves broker settlement unconfirmed; committed custody remains.
    pub settlement: Result<(), Code>,
}

/// Pulls typed JSON or opt-in grouped canonical envelopes for one subscription.
///
/// The constructor pins the exact subscription, trusted local tenant, durable
/// destination and store. No values in the broker message change that binding.
pub struct Subscriber<M> {
    client: SubscriberClient<Channel>,
    subscription: String,
    routing: AsciiMetadataValue,
    tenant: String,
    destination: String,
    source: String,
    store: Store,
    grouping: Option<Grouping>,
    contract: PhantomData<fn() -> M>,
}

impl<M: WireMessage> Subscriber<M> {
    /// Binds a client to an existing `projects/{project}/subscriptions/{name}`.
    /// The operator is responsible for selecting an authenticated provider channel
    /// and the tenant authorized to consume that exact subscription.
    pub fn new(
        channel: Channel,
        subscription: &str,
        tenant: &str,
        destination: &str,
        store: Store,
    ) -> Result<Self, Error> {
        if !valid_subscription(subscription)
            || !bounded_id(tenant)
            || SubscriptionName::try_new(destination).is_err()
            || SubscriptionName::try_new(M::NAME).is_err()
            || M::VERSION == 0
        {
            return Err(Error::Configuration);
        }
        let routing = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("subscription", subscription)
            .finish()
            .parse()
            .map_err(|_| Error::Configuration)?;
        Ok(Self {
            client: SubscriberClient::new(channel).max_decoding_message_size(MAX_RESPONSE_BYTES),
            subscription: subscription.into(),
            routing,
            tenant: tenant.into(),
            destination: destination.into(),
            source: format!("pubsub.pull.{:x}", Sha256::digest(subscription.as_bytes())),
            store,
            grouping: None,
            contract: PhantomData,
        })
    }

    /// Admits canonical Raddle envelopes into the configured PostgreSQL group.
    ///
    /// Use a fresh subscription and worker destination with trusted producers
    /// that send resolved canonical envelopes. Grouped custody uses a different
    /// receipt format from raw JSON. Pub/Sub ordering keys do not select local
    /// execution groups.
    pub fn with_grouped_custody(mut self, grouping: Grouping) -> Self {
        self.grouping = Some(grouping);
        self
    }

    /// Pulls up to eight deliveries and independently commits and settles each one.
    ///
    /// Pass the current application-supplied `Bearer …` authorization value for
    /// all RPCs in this poll. `None` is intended for a trusted local endpoint.
    /// An empty report is valid. The application owns polling, error backoff,
    /// credential refresh and the local worker that executes the committed jobs.
    pub async fn receive_once(
        &mut self,
        authorization: Option<&AsciiMetadataValue>,
    ) -> Result<Vec<DeliveryReport>, Error> {
        let pull = self.request(
            PullRequest {
                subscription: self.subscription.clone(),
                max_messages: MAX_PULL,
            },
            authorization,
            PULL_TIMEOUT,
        );
        let response = timeout(PULL_TIMEOUT, self.client.pull(pull))
            .await
            .map_err(|_| Error::Pull(Code::DeadlineExceeded))?
            .map_err(|status| Error::Pull(status.code()))?
            .into_inner();
        let received = response.received_messages;
        let mut ids = BTreeSet::new();
        if received.len() > MAX_PULL as usize
            || received
                .iter()
                .any(|item| item.ack_id.is_empty() || !ids.insert(item.ack_id.as_str()))
        {
            return Err(Error::InvalidResponse);
        }
        if self.grouping.is_some() {
            // Preserve local admission order within a pull without making
            // later commits wait on earlier settlement RPCs.
            let subscriber = &*self;
            return Ok(stream::iter(received)
                .then(|item| subscriber.admit(item))
                .map(|(ack_id, message_id, custody)| {
                    subscriber.settle(ack_id, message_id, custody, authorization)
                })
                .buffered(MAX_PULL as usize)
                .collect()
                .await);
        }
        Ok(join_all(
            received
                .into_iter()
                .map(|item| self.process(item, authorization)),
        )
        .await)
    }

    async fn process(
        &self,
        item: ReceivedMessage,
        authorization: Option<&AsciiMetadataValue>,
    ) -> DeliveryReport {
        let (ack_id, message_id, custody) = self.admit(item).await;
        self.settle(ack_id, message_id, custody, authorization)
            .await
    }

    async fn admit(&self, item: ReceivedMessage) -> (String, Option<String>, Custody) {
        let message_id = item
            .message
            .as_ref()
            .map(|message| message.message_id.as_str())
            .filter(|id| bounded_id(id))
            .map(str::to_owned);
        let custody = match item.message.and_then(|message| self.envelope(message)) {
            Some(envelope) => match timeout(STORE_TIMEOUT, self.commit(&envelope)).await {
                Ok(Ok(())) => Custody::Committed,
                Ok(Err(StoreError::IdentityConflict)) => Custody::Conflict,
                _ => Custody::Unavailable,
            },
            None => Custody::Invalid,
        };
        (item.ack_id, message_id, custody)
    }

    async fn settle(
        &self,
        ack_id: String,
        message_id: Option<String>,
        custody: Custody,
        authorization: Option<&AsciiMetadataValue>,
    ) -> DeliveryReport {
        let mut client = self.client.clone();
        let settlement = timeout(SETTLE_TIMEOUT, async {
            if custody == Custody::Committed {
                client
                    .acknowledge(self.request(
                        AcknowledgeRequest {
                            subscription: self.subscription.clone(),
                            ack_ids: vec![ack_id],
                        },
                        authorization,
                        SETTLE_TIMEOUT,
                    ))
                    .await
            } else {
                client
                    .modify_ack_deadline(self.request(
                        ModifyAckDeadlineRequest {
                            subscription: self.subscription.clone(),
                            ack_ids: vec![ack_id],
                            ack_deadline_seconds: 0,
                        },
                        authorization,
                        SETTLE_TIMEOUT,
                    ))
                    .await
            }
        })
        .await
        .map_err(|_| Code::DeadlineExceeded)
        .and_then(|response| response.map(|_| ()).map_err(|status| status.code()));
        DeliveryReport {
            message_id,
            custody,
            settlement,
        }
    }

    fn envelope(&self, message: PubsubMessage) -> Option<Envelope> {
        if !bounded_id(&message.message_id)
            || message.data.len() > EnvelopeLimits::default().max_bytes
        {
            return None;
        }
        let timestamp = message.publish_time?;
        let nanos = u32::try_from(timestamp.nanos).ok()?;
        if nanos >= 1_000_000_000 {
            return None;
        }
        let created_at = DateTime::from_timestamp(timestamp.seconds, nanos)?;
        if self.grouping.is_some() {
            if message.attributes.get("content-type")?.as_str() != ENVELOPE_CONTENT_TYPE {
                return None;
            }
            let envelope = Envelope::from_slice(&message.data, EnvelopeLimits::default()).ok()?;
            if message.attributes.get("id")? != &envelope.id().to_string()
                || message.attributes.get("message-type")?.as_str() != envelope.contract()
                || !envelope
                    .dispatch()
                    .is_some_and(|dispatch| dispatch.is_resolved())
            {
                return None;
            }
            envelope.decode::<M>().ok()?;
            return Some(envelope);
        }
        let decoded: M = serde_json::from_slice(&message.data).ok()?;
        let mut identity = Sha256::new();
        identity.update(b"raddle.pubsub.pull.v1\0");
        identity.update(self.source.as_bytes());
        identity.update(message.message_id.as_bytes());
        let mut id = [0; 16];
        id.copy_from_slice(&identity.finalize()[..16]);
        id[6] = (id[6] & 0x0f) | 0x80;
        id[8] = (id[8] & 0x3f) | 0x80;

        // Fingerprint all immutable input, even fields ignored by the typed JSON
        // decoder. Never include the mutable receipt token or delivery attempt.
        let mut content = Sha256::new();
        content.update(Sha256::digest(&message.data));
        content.update(
            serde_json::to_vec(&(created_at, message.attributes, message.ordering_key)).ok()?,
        );
        Envelope::from_parts(
            EnvelopeMetadata {
                id: Uuid::from_bytes(id),
                contract: M::NAME.into(),
                version: M::VERSION,
                created_at,
                correlation_id: None,
                causation_id: None,
                headers: BTreeMap::from([
                    ("pubsub-message-id".into(), message.message_id),
                    (
                        "pubsub-content-sha256".into(),
                        format!("{:x}", content.finalize()),
                    ),
                ]),
            },
            serde_json::to_value(decoded).ok()?,
            EnvelopeLimits::default(),
        )
        .ok()
    }

    async fn commit(&self, envelope: &Envelope) -> Result<(), StoreError> {
        let now = Utc::now();
        let mut scope = self.store.begin().await?;
        let delivery = Delivery::new(DeliveryKind::Local, &self.destination, now);
        if let Some(grouping) = &self.grouping {
            let prepared = grouping.prepare(&self.tenant, envelope, &delivery, false)?;
            scope
                .stage_grouped(&self.source, envelope, &[], prepared)
                .await?;
        } else {
            let provider_id = envelope
                .headers()
                .get("pubsub-message-id")
                .ok_or(StoreError::Invalid("missing Pub/Sub message ID"))?;
            scope
                .stage_idempotent(
                    &self.source,
                    &self.tenant,
                    provider_id,
                    envelope,
                    &[delivery],
                )
                .await?;
        }
        scope.commit(now).await
    }

    fn request<T>(
        &self,
        payload: T,
        authorization: Option<&AsciiMetadataValue>,
        budget: Duration,
    ) -> Request<T> {
        let mut request = Request::new(payload);
        request.set_timeout(budget);
        let metadata = request.metadata_mut();
        metadata.insert("x-goog-request-params", self.routing.clone());
        if let Some(value) = authorization {
            let mut value = value.clone();
            value.set_sensitive(true);
            metadata.insert("authorization", value);
        }
        request
    }
}

fn bounded_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 128 && id.bytes().all(|byte| byte.is_ascii_graphic())
}

fn valid_subscription(resource: &str) -> bool {
    let mut segments = resource.split('/');
    match (
        segments.next(),
        segments.next(),
        segments.next(),
        segments.next(),
        segments.next(),
    ) {
        (Some("projects"), Some(project), Some("subscriptions"), Some(name), None) => {
            !project.is_empty()
                && project.len() <= 128
                && project
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b':'))
                && (3..=255).contains(&name.len())
                && name.as_bytes()[0].is_ascii_alphabetic()
                && !name.starts_with("goog")
                && name.bytes().all(|byte| {
                    byte.is_ascii_alphanumeric()
                        || matches!(byte, b'-' | b'_' | b'.' | b'~' | b'+' | b'%')
                })
        }
        _ => false,
    }
}
