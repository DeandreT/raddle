use std::time::Duration;

pub(crate) mod shards;

use tokio::time::timeout;
use tonic::metadata::AsciiMetadataValue;
use tonic::transport::Channel;
use tonic::{Code, Request, Response, Status};

use crate::config::{routing_metadata, valid_bearer, valid_project, valid_resource};
use crate::protocol::publisher_client::PublisherClient;
use crate::protocol::subscriber_client::SubscriberClient;
use crate::protocol::{
    DeadLetterPolicy, GetSubscriptionRequest, GetTopicRequest, Subscription, Topic,
};
#[cfg(feature = "wolverine-invocation")]
use crate::wolverine::{PeerError, WolverinePubSubCodec, WolverinePubSubPeer};
use crate::{PublishError, Publisher};

const TIMEOUT: Duration = Duration::from_secs(8);
const MAX_RESPONSE_BYTES: usize = 256 * 1024;

/// Explicit ownership for one resource in the configured project.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Provision {
    /// Uses the application prefix, creating the resource if absent.
    Owned,
    /// Uses the given name verbatim and performs only a read.
    External,
}

/// Pull subscription settings checked when reusing an existing resource.
pub struct PullDefinition<'a> {
    /// Subscription name or suffix (according to its ownership).
    pub name: &'a str,
    /// Full topic path in the same configured project.
    pub topic: &'a str,
    /// Initial broker acknowledgment deadline, 10 through 600 seconds.
    pub ack_deadline_seconds: u16,
    /// Enable broker ordering on this subscription.
    pub ordering: bool,
    /// An optional server-side attribute filter.
    pub filter: Option<&'a str>,
    /// An optional provider-managed dead-letter policy.
    pub dead_letters: Option<DeadLetters<'a>>,
}

/// Provider-managed dead-lettering. The operator owns separate Pub/Sub IAM
/// grants for the source subscription and destination.
pub struct DeadLetters<'a> {
    /// Full topic path in the same project, different from the source topic.
    pub topic: &'a str,
    /// Approximate maximum delivery attempts, 5 through 100.
    pub max_delivery_attempts: u8,
}

/// Redacted management outcome; no credentials, request data or server details.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum TopologyError {
    /// Invalid configured project, name, credentials or subscription settings.
    #[error("invalid Pub/Sub topology configuration")]
    Invalid,
    /// Existing resource does not match the selected configuration.
    #[error("existing Pub/Sub resource differs from the requested topology")]
    Drift,
    /// Pub/Sub returned the status code; a transport error can leave an
    /// unconfirmed creation, safe to retry and check against the same definition.
    #[error("Pub/Sub management request returned {0}")]
    Broker(Code),
}

/// Explicit project/prefix-bound Pub/Sub management with caller-owned credentials.
/// Provisioning never updates or deletes a resource. Construct one per
/// authority boundary and replace it to rotate credentials.
pub struct Topology {
    channel: Channel,
    project: String,
    prefix: String,
    authorization: Option<AsciiMetadataValue>,
}

impl Topology {
    /// Pins the exact project and the nonempty application prefix. Owned
    /// suffixes are separated from their prefix by a hyphen.
    pub fn new(
        channel: Channel,
        project: &str,
        prefix: &str,
        mut authorization: AsciiMetadataValue,
    ) -> Result<Self, TopologyError> {
        if !valid_project(project)
            || prefix.is_empty()
            || prefix.len() > 64
            || !valid_resource(
                &format!("projects/{project}/topics/{prefix}-scope"),
                "topics",
            )
            || !valid_bearer(&authorization)
        {
            return Err(TopologyError::Invalid);
        }
        authorization.set_sensitive(true);
        Ok(Self {
            channel,
            project: project.into(),
            prefix: prefix.into(),
            authorization: Some(authorization),
        })
    }

    /// Pins an unauthenticated project/prefix topology manager for numeric
    /// loopback v1 gRPC peers or local emulators in opt-in Wolverine
    /// interoperability profiles.
    #[cfg(feature = "wolverine-interop")]
    pub fn new_unauthenticated_interop(
        channel: Channel,
        project: &str,
        prefix: &str,
    ) -> Result<Self, TopologyError> {
        if !valid_project(project)
            || prefix.is_empty()
            || prefix.len() > 64
            || !valid_resource(
                &format!("projects/{project}/topics/{prefix}-scope"),
                "topics",
            )
        {
            return Err(TopologyError::Invalid);
        }
        Ok(Self {
            channel,
            project: project.into(),
            prefix: prefix.into(),
            authorization: None,
        })
    }

    /// Returns the full configured topic path. For an owned topic the path
    /// is usable only after confirmed create or verification of existence.
    pub async fn topic(&self, name: &str, ownership: Provision) -> Result<String, TopologyError> {
        let name = self.name("topics", name, ownership)?;
        let mut client = PublisherClient::new(self.channel.clone())
            .max_decoding_message_size(MAX_RESPONSE_BYTES);
        if ownership == Provision::Owned {
            let request = self.request("name", &name, Topic { name: name.clone() })?;
            match response(client.create_topic(request)).await {
                Ok(topic) => return checked_topic(topic, name),
                Err(TopologyError::Broker(Code::AlreadyExists)) => (),
                Err(error) => return Err(error),
            }
        }
        let request = self.request(
            "topic",
            &name,
            GetTopicRequest {
                topic: name.clone(),
            },
        )?;
        checked_topic(response(client.get_topic(request)).await?, name)
    }

    /// Creates or checks one pull subscription without modifying drift. Topic
    /// ownership is independent: this method never provisions either topic.
    pub async fn pull_subscription(
        &self,
        definition: PullDefinition<'_>,
        ownership: Provision,
    ) -> Result<String, TopologyError> {
        let name = self.name("subscriptions", definition.name, ownership)?;
        if !self.owns_project_topic(definition.topic)
            || !(10..=600).contains(&definition.ack_deadline_seconds)
            || definition.filter.is_some_and(|filter| filter.len() > 256)
        {
            return Err(TopologyError::Invalid);
        }
        let mut expected = Subscription {
            name: name.clone(),
            topic: definition.topic.into(),
            ack_deadline_seconds: i32::from(definition.ack_deadline_seconds),
            enable_message_ordering: definition.ordering,
            filter: definition.filter.unwrap_or_default().into(),
            ..Default::default()
        };
        if let Some(dead) = definition.dead_letters {
            if !self.owns_project_topic(dead.topic)
                || dead.topic == definition.topic
                || !(5..=100).contains(&dead.max_delivery_attempts)
            {
                return Err(TopologyError::Invalid);
            }
            expected.dead_letter_policy = Some(DeadLetterPolicy {
                dead_letter_topic: dead.topic.into(),
                max_delivery_attempts: i32::from(dead.max_delivery_attempts),
            });
        }
        let mut client = SubscriberClient::new(self.channel.clone())
            .max_decoding_message_size(MAX_RESPONSE_BYTES);
        if ownership == Provision::Owned {
            let request = self.request("name", &name, expected.clone())?;
            match response(client.create_subscription(request)).await {
                Ok(subscription) => return checked_pull(subscription, expected),
                Err(TopologyError::Broker(Code::AlreadyExists)) => (),
                Err(error) => return Err(error),
            }
        }
        let request = self.request(
            "subscription",
            &name,
            GetSubscriptionRequest {
                subscription: name.clone(),
            },
        )?;
        checked_pull(response(client.get_subscription(request)).await?, expected)
    }

    #[cfg(feature = "wolverine-invocation")]
    pub(crate) fn reply_peer(
        &self,
        subscription: &str,
        codec: WolverinePubSubCodec,
    ) -> Result<WolverinePubSubPeer, PeerError> {
        Ok(WolverinePubSubPeer::new(
            self.channel.clone(),
            subscription,
            self.authorization.clone(),
            codec,
        )?)
    }

    pub(crate) fn reply_publisher(
        &self,
        topic: &str,
        tenant: &str,
    ) -> Result<Publisher, PublishError> {
        if !self.owns_project_topic(topic) {
            return Err(PublishError::Invalid);
        }
        match &self.authorization {
            Some(authorization) => {
                Publisher::new(self.channel.clone(), topic, tenant, authorization.clone())
            }
            #[cfg(feature = "wolverine-interop")]
            None => Publisher::new_unauthenticated_interop(self.channel.clone(), topic, tenant),
            #[cfg(not(feature = "wolverine-interop"))]
            None => Err(PublishError::Invalid),
        }
    }

    fn name(
        &self,
        collection: &str,
        input: &str,
        ownership: Provision,
    ) -> Result<String, TopologyError> {
        if input.is_empty() || input.len() > 255 {
            return Err(TopologyError::Invalid);
        }
        let base = format!("projects/{}/{collection}", self.project);
        let name = match ownership {
            Provision::Owned => format!("{base}/{}-{input}", self.prefix),
            Provision::External => format!("{base}/{input}"),
        };
        valid_resource(&name, collection)
            .then_some(name)
            .ok_or(TopologyError::Invalid)
    }

    fn owns_project_topic(&self, topic: &str) -> bool {
        valid_resource(topic, "topics") && topic.split('/').nth(1) == Some(self.project.as_str())
    }

    fn request<T>(&self, field: &str, name: &str, body: T) -> Result<Request<T>, TopologyError> {
        let mut request = Request::new(body);
        request.set_timeout(TIMEOUT);
        if let Some(authorization) = &self.authorization {
            request
                .metadata_mut()
                .insert("authorization", authorization.clone());
        }
        let routing = routing_metadata(field, name).ok_or(TopologyError::Invalid)?;
        request
            .metadata_mut()
            .insert("x-goog-request-params", routing);
        Ok(request)
    }
}

async fn response<T>(
    rpc: impl Future<Output = Result<Response<T>, Status>>,
) -> Result<T, TopologyError> {
    timeout(TIMEOUT, rpc)
        .await
        .map_err(|_| TopologyError::Broker(Code::DeadlineExceeded))?
        .map(Response::into_inner)
        .map_err(|status| TopologyError::Broker(status.code()))
}

fn checked_topic(actual: Topic, expected: String) -> Result<String, TopologyError> {
    (actual.name == expected)
        .then_some(expected)
        .ok_or(TopologyError::Drift)
}

fn checked_pull(actual: Subscription, expected: Subscription) -> Result<String, TopologyError> {
    if actual.name != expected.name
        || actual.topic != expected.topic
        || actual.ack_deadline_seconds != expected.ack_deadline_seconds
        || actual.enable_message_ordering != expected.enable_message_ordering
        || actual.filter != expected.filter
        || actual.dead_letter_policy != expected.dead_letter_policy
        || actual.detached
        || actual.enable_exactly_once_delivery
        || actual
            .push_config
            .is_some_and(|push| !push.push_endpoint.is_empty())
        || actual.bigquery_config.is_some()
        || actual.cloud_storage_config.is_some()
        || actual.bigtable_config.is_some()
    {
        return Err(TopologyError::Drift);
    }
    Ok(expected.name)
}
