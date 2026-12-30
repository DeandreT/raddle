use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use prost::Message;
use raddle::wire::Envelope;
use tokio::time::timeout;
use tonic::metadata::AsciiMetadataValue;
use tonic::transport::Channel;
use tonic::{Code, Request, Status};
use uuid::Uuid;

use crate::config::{
    NATIVE_CONTENT_TYPE, bounded_id, routing_metadata, valid_bearer, valid_resource,
};
use crate::protocol::publisher_client::PublisherClient;
use crate::protocol::{PublishRequest, PubsubMessage};

const MAX_MESSAGES: usize = 8;
const MAX_REQUEST_BYTES: usize = 8 * 1024 * 1024;
const MAX_RECEIPT_BYTES: usize = 16 * 1024;
const PUBLISH_TIMEOUT: Duration = Duration::from_secs(10);
type OrderingSelector = dyn Fn(&Envelope) -> Option<String> + Send + Sync;

/// Facts from a complete Pub/Sub `PublishResponse`, in request order.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PublishReceipt {
    /// Raddle envelope ID supplied in the request.
    pub envelope_id: Uuid,
    /// The ID assigned by Pub/Sub for this accepted publication on the topic.
    pub message_id: String,
}

/// A refusal or unconfirmed publish outcome. Contains no credential or payload.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum PublishError {
    /// Invalid binding, message, ordering key or request size.
    #[error("invalid Pub/Sub publish configuration or request")]
    Invalid,
    /// The application-supplied trusted tenant does not match the binding.
    #[error("tenant does not match the configured Pub/Sub topic binding")]
    WrongTenant,
    /// The broker refused the request. Fix the request or binding before retrying.
    #[error("Pub/Sub Publish refused: {0}")]
    Rejected(Code),
    /// The request may have been accepted. Retrying can create broker duplicates.
    #[error("Pub/Sub Publish outcome is unconfirmed: {0}")]
    Unconfirmed(Code),
    /// The broker did not return a complete, valid set of identifiers.
    #[error("Pub/Sub Publish receipt is incomplete or invalid")]
    InvalidReceipt,
}

/// Publishes native envelopes to one existing topic with a pinned tenant and credential.
///
/// The application owns the authenticated channel and trusts the association
/// between the tenant, credential and topic. Envelope content cannot change it.
#[derive(Clone)]
pub struct Publisher {
    client: PublisherClient<Channel>,
    topic: String,
    tenant: String,
    routing: AsciiMetadataValue,
    authorization: Option<AsciiMetadataValue>,
    ordering: Option<Arc<OrderingSelector>>,
}

impl Publisher {
    pub(crate) fn tenant(&self) -> &str {
        &self.tenant
    }

    /// Pins the exact `projects/{project}/topics/{name}` and `Bearer …` credential.
    /// Build a replacement binding to rotate the application-owned credential.
    pub fn new(
        channel: Channel,
        topic: &str,
        tenant: &str,
        mut authorization: AsciiMetadataValue,
    ) -> Result<Self, PublishError> {
        if !valid_resource(topic, "topics") || !bounded_id(tenant) || !valid_bearer(&authorization)
        {
            return Err(PublishError::Invalid);
        }
        let routing = routing_metadata("topic", topic).ok_or(PublishError::Invalid)?;
        authorization.set_sensitive(true);
        Ok(Self {
            client: PublisherClient::new(channel).max_decoding_message_size(MAX_RECEIPT_BYTES),
            topic: topic.into(),
            tenant: tenant.into(),
            routing,
            authorization: Some(authorization),
            ordering: None,
        })
    }

    /// Pins an unauthenticated `projects/{project}/topics/{name}` binding for
    /// numeric loopback v1 gRPC peers or local emulators in opt-in Wolverine
    /// interoperability profiles.
    #[cfg(feature = "wolverine-interop")]
    pub fn new_unauthenticated_interop(
        channel: Channel,
        topic: &str,
        tenant: &str,
    ) -> Result<Self, PublishError> {
        if !valid_resource(topic, "topics") || !bounded_id(tenant) {
            return Err(PublishError::Invalid);
        }
        let routing = routing_metadata("topic", topic).ok_or(PublishError::Invalid)?;
        Ok(Self {
            client: PublisherClient::new(channel).max_decoding_message_size(MAX_RECEIPT_BYTES),
            topic: topic.into(),
            tenant: tenant.into(),
            routing,
            authorization: None,
            ordering: None,
        })
    }

    /// Publishes one raw Wolverine-encoded `PubsubMessage` (either Shape 1
    /// single-message JSON + attributes or Shape 2 `batched="1"` binary frame)
    /// and returns the confirmed broker message ID.
    #[cfg(feature = "wolverine-interop")]
    pub async fn publish_wolverine_raw(
        &self,
        tenant: &str,
        data: Vec<u8>,
        attributes: BTreeMap<String, String>,
        ordering_key: String,
    ) -> Result<String, PublishError> {
        if tenant != self.tenant {
            return Err(PublishError::WrongTenant);
        }
        if ordering_key.len() > 1024 {
            return Err(PublishError::Invalid);
        }
        let message = PubsubMessage {
            data,
            attributes,
            ordering_key,
            ..Default::default()
        };
        self.confirm_messages(vec![message])
            .await?
            .pop()
            .ok_or(PublishError::InvalidReceipt)
    }

    /// Enables native group projection for this topic with a fallback selector.
    ///
    /// The envelope's logical group takes precedence, then this function,
    /// then the caller's or mapper's suggested key at publish time. Configure
    /// this on routes whose consumers accept dispatch-bearing envelopes; legacy
    /// PostgreSQL pull intake does not accept them. Pub/Sub itself treats the
    /// empty key as unordered even when an explicit empty group selected it.
    pub fn with_ordering_key_selector(
        mut self,
        selector: impl Fn(&Envelope) -> Option<String> + Send + Sync + 'static,
    ) -> Self {
        self.ordering = Some(Arc::new(selector));
        self
    }

    /// Sends one canonical native envelope and waits for its broker ID.
    ///
    /// Supply the trusted tenant from application context and an optional
    /// caller- or mapper-selected fallback key. Envelope headers do not
    /// automatically affect ordering or authentication.
    pub async fn publish(
        &self,
        tenant: &str,
        envelope: &Envelope,
        ordering_key: Option<&str>,
    ) -> Result<PublishReceipt, PublishError> {
        self.publish_batch(tenant, std::slice::from_ref(envelope), ordering_key)
            .await?
            .pop()
            .ok_or(PublishError::InvalidReceipt)
    }

    /// Sends 1–8 native messages in one request to the configured topic.
    ///
    /// All entries must resolve to the same native ordering key. Mixed keys
    /// fail before any publication. Receipts are returned in request order
    /// only when every broker ID is confirmed. Without an ordering selector
    /// binding, dispatch-bearing envelopes remain unsupported.
    /// An unconfirmed request has no per-entry outcome; any retry must keep
    /// the original envelopes and can create duplicates at the broker.
    pub async fn publish_batch(
        &self,
        tenant: &str,
        envelopes: &[Envelope],
        ordering_key: Option<&str>,
    ) -> Result<Vec<PublishReceipt>, PublishError> {
        if tenant != self.tenant {
            return Err(PublishError::WrongTenant);
        }
        if !(1..=MAX_MESSAGES).contains(&envelopes.len()) {
            return Err(PublishError::Invalid);
        }
        let mut messages: Vec<PubsubMessage> = Vec::with_capacity(envelopes.len());
        for envelope in envelopes {
            let key = self.ordering_key(envelope, ordering_key)?;
            if messages
                .first()
                .is_some_and(|first| first.ordering_key != key)
            {
                return Err(PublishError::Invalid);
            }
            messages.push(self.envelope_message(envelope, key)?);
        }
        let ids = self.confirm_messages(messages).await?;
        Ok(envelopes
            .iter()
            .zip(ids)
            .map(|(envelope, message_id)| PublishReceipt {
                envelope_id: envelope.id(),
                message_id,
            })
            .collect())
    }

    pub(crate) fn topic(&self) -> &str {
        &self.topic
    }

    pub(crate) async fn publish_shard(
        &self,
        envelope: &Envelope,
        key: &str,
    ) -> Result<(), PublishError> {
        let message = self.envelope_message(envelope, key.to_owned())?;
        self.confirm_messages(vec![message]).await.map(|_| ())
    }

    pub(crate) async fn publish_diagnostic(
        &self,
        tenant: &str,
        envelope: &Envelope,
        attributes: BTreeMap<String, String>,
    ) -> Result<PublishReceipt, PublishError> {
        if tenant != self.tenant {
            return Err(PublishError::WrongTenant);
        }
        let mut message = self.envelope_message(envelope, String::new())?;
        message.attributes.extend(attributes);
        let message_id = self
            .confirm_messages(vec![message])
            .await?
            .pop()
            .ok_or(PublishError::InvalidReceipt)?;
        Ok(PublishReceipt {
            envelope_id: envelope.id(),
            message_id,
        })
    }

    fn envelope_message(
        &self,
        envelope: &Envelope,
        ordering_key: String,
    ) -> Result<PubsubMessage, PublishError> {
        Ok(PubsubMessage {
            data: envelope.to_vec().map_err(|_| PublishError::Invalid)?,
            attributes: BTreeMap::from([
                ("content-type".into(), NATIVE_CONTENT_TYPE.into()),
                ("id".into(), envelope.id().to_string()),
                ("message-type".into(), envelope.contract().into()),
                ("tenant-id".into(), self.tenant.clone()),
            ]),
            ordering_key,
            ..Default::default()
        })
    }

    async fn confirm_messages(
        &self,
        messages: Vec<PubsubMessage>,
    ) -> Result<Vec<String>, PublishError> {
        let count = messages.len();
        let body = PublishRequest {
            topic: self.topic.clone(),
            messages,
        };
        if body.encoded_len() > MAX_REQUEST_BYTES {
            return Err(PublishError::Invalid);
        }
        let mut request = Request::new(body);
        request.set_timeout(PUBLISH_TIMEOUT);
        request
            .metadata_mut()
            .insert("x-goog-request-params", self.routing.clone());
        if let Some(authorization) = &self.authorization {
            request
                .metadata_mut()
                .insert("authorization", authorization.clone());
        }
        let mut client = self.client.clone();
        let ids = timeout(PUBLISH_TIMEOUT, client.publish(request))
            .await
            .map_err(|_| PublishError::Unconfirmed(Code::DeadlineExceeded))?
            .map_err(classify)?
            .into_inner()
            .message_ids;
        let mut seen = BTreeSet::new();
        if ids.len() != count
            || ids
                .iter()
                .any(|id| !bounded_id(id) || !seen.insert(id.as_str()))
        {
            return Err(PublishError::InvalidReceipt);
        }
        Ok(ids)
    }

    fn ordering_key(
        &self,
        envelope: &Envelope,
        fallback: Option<&str>,
    ) -> Result<String, PublishError> {
        let dispatch = envelope.dispatch();
        let key = if let Some(select) = &self.ordering {
            if dispatch.is_some_and(|dispatch| dispatch.partition_key().is_some()) {
                return Err(PublishError::Invalid);
            }
            dispatch
                .and_then(|dispatch| dispatch.group())
                .map(|group| group.as_str().to_owned())
                .or_else(|| select(envelope))
                .or_else(|| fallback.map(str::to_owned))
                .unwrap_or_default()
        } else {
            envelope
                .require_legacy_dispatch()
                .map_err(|_| PublishError::Invalid)?;
            fallback.unwrap_or_default().to_owned()
        };
        if key.len() > 1024 {
            return Err(PublishError::Invalid);
        }
        Ok(key)
    }
}

fn classify(status: Status) -> PublishError {
    let code = status.code();
    match code {
        Code::InvalidArgument
        | Code::NotFound
        | Code::PermissionDenied
        | Code::Unauthenticated
        | Code::FailedPrecondition
        | Code::Unimplemented => PublishError::Rejected(code),
        _ => PublishError::Unconfirmed(code),
    }
}
