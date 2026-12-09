use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use prost::Message;
use raddle::wire::Envelope;
use tokio::time::timeout;
use tonic::metadata::AsciiMetadataValue;
use tonic::transport::Channel;
use tonic::{Code, Request, Status};
use uuid::Uuid;

use crate::config::{NATIVE_CONTENT_TYPE, bounded_id, routing_metadata, valid_resource};
use crate::protocol::publisher_client::PublisherClient;
use crate::protocol::{PublishRequest, PubsubMessage};

const MAX_MESSAGES: usize = 8;
const MAX_REQUEST_BYTES: usize = 8 * 1024 * 1024;
const MAX_RECEIPT_BYTES: usize = 16 * 1024;
const PUBLISH_TIMEOUT: Duration = Duration::from_secs(10);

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
    authorization: AsciiMetadataValue,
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
        if !valid_resource(topic, "topics")
            || !bounded_id(tenant)
            || !authorization
                .to_str()
                .ok()
                .and_then(|header| header.split_once(' '))
                .is_some_and(|(scheme, token)| {
                    scheme.eq_ignore_ascii_case("bearer")
                        && (1..=4096).contains(&token.len())
                        && token.bytes().all(|byte| byte.is_ascii_graphic())
                })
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
            authorization,
        })
    }

    /// Sends one canonical native envelope and waits for its broker ID.
    ///
    /// Supply the trusted tenant from application context and an optional
    /// application-selected ordering key. Envelope headers are not routing inputs.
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
    /// An ordering key, if supplied, is shared by all entries. Receipts are
    /// returned in request order only when every broker ID is confirmed.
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
        let key = ordering_key.unwrap_or_default();
        if key.len() > 1024 {
            return Err(PublishError::Invalid);
        }
        let messages = envelopes
            .iter()
            .map(|envelope| {
                envelope
                    .require_legacy_dispatch()
                    .map_err(|_| PublishError::Invalid)?;
                let data = envelope.to_vec().map_err(|_| PublishError::Invalid)?;
                Ok(PubsubMessage {
                    data,
                    attributes: BTreeMap::from([
                        ("content-type".into(), NATIVE_CONTENT_TYPE.into()),
                        ("id".into(), envelope.id().to_string()),
                        ("message-type".into(), envelope.contract().into()),
                        ("tenant-id".into(), self.tenant.clone()),
                    ]),
                    ordering_key: key.into(),
                    ..Default::default()
                })
            })
            .collect::<Result<Vec<_>, PublishError>>()?;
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
        request
            .metadata_mut()
            .insert("authorization", self.authorization.clone());
        let mut client = self.client.clone();
        let ids = timeout(PUBLISH_TIMEOUT, client.publish(request))
            .await
            .map_err(|_| PublishError::Unconfirmed(Code::DeadlineExceeded))?
            .map_err(classify)?
            .into_inner()
            .message_ids;
        let mut seen = BTreeSet::new();
        if ids.len() != envelopes.len()
            || ids
                .iter()
                .any(|id| !bounded_id(id) || !seen.insert(id.as_str()))
        {
            return Err(PublishError::InvalidReceipt);
        }
        Ok(envelopes
            .iter()
            .zip(ids)
            .map(|(envelope, message_id)| PublishReceipt {
                envelope_id: envelope.id(),
                message_id,
            })
            .collect())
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
