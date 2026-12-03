//! Explicit startup provisioning over the ordinary Service Bus Atom HTTPS
//! definition API. It is independent of the AMQP data connection.

use std::collections::BTreeSet;
use std::time::Duration;

use reqwest::header::CONTENT_TYPE;
use reqwest::{Method, Response, StatusCode};
use roxmltree::{Document, Node, ParsingOptions};
use url::Url;

const ATOM: &str = "http://www.w3.org/2005/Atom";
const CONNECT: &str = "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect";
const MEDIA: &str = "application/atom+xml; charset=utf-8";
const VERSION: &str = "2024-05";
const MAX_DEFINITIONS: usize = 32;
const MAX_REPLY_BYTES: usize = 64 * 1024;

/// One ordinary entity in an application topology. The optional duplicate
/// history is measured in whole seconds, from 20 seconds to seven days.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum Definition {
    /// A standalone ordinary queue.
    Queue {
        /// The queue name.
        name: String,
        /// Enables duplicate detection for this history window when set.
        duplicate_history_seconds: Option<u32>,
    },
    /// A publish-only topic.
    Topic {
        /// The topic name.
        name: String,
        /// Enables duplicate detection for this history window when set.
        duplicate_history_seconds: Option<u32>,
    },
    /// A topic provisioned by its owner. Startup checks its existence and kind.
    ExternalTopic {
        /// The existing topic name.
        name: String,
    },
    /// An ordinary named subscription created with the broker's match-all default rule.
    Subscription {
        /// The topic, declared in the same plan.
        topic: String,
        /// The subscription name.
        name: String,
    },
}

impl Definition {
    fn name(&self) -> &str {
        match self {
            Self::Queue { name, .. }
            | Self::Topic { name, .. }
            | Self::ExternalTopic { name }
            | Self::Subscription { name, .. } => name,
        }
    }

    fn history(&self) -> Option<u32> {
        match self {
            Self::Queue {
                duplicate_history_seconds,
                ..
            }
            | Self::Topic {
                duplicate_history_seconds,
                ..
            } => *duplicate_history_seconds,
            Self::Subscription { .. } | Self::ExternalTopic { .. } => None,
        }
    }

    fn description(&self) -> &'static str {
        match self {
            Self::Queue { .. } => "QueueDescription",
            Self::Topic { .. } | Self::ExternalTopic { .. } => "TopicDescription",
            Self::Subscription { .. } => "SubscriptionDescription",
        }
    }

    fn create_body(&self) -> String {
        // All interpolated XML values are static tags or integers.
        let description = self.description();
        let mut fields = String::new();
        if !matches!(self, Self::Topic { .. }) {
            fields.push_str(
                "<LockDuration>PT1M</LockDuration><RequiresSession>false</RequiresSession>\
                 <MaxDeliveryCount>10</MaxDeliveryCount>\
                 <DeadLetteringOnMessageExpiration>false</DeadLetteringOnMessageExpiration>",
            );
        }
        if matches!(self, Self::Subscription { .. }) {
            fields.push_str(
                "<DeadLetteringOnFilterEvaluationExceptions>true\
                 </DeadLetteringOnFilterEvaluationExceptions>",
            );
        } else if let Some(seconds) = self.history() {
            fields.push_str(&format!(
                "<RequiresDuplicateDetection>true</RequiresDuplicateDetection>\
                 <DuplicateDetectionHistoryTimeWindow>PT{seconds}S</DuplicateDetectionHistoryTimeWindow>",
            ));
        } else {
            fields.push_str("<RequiresDuplicateDetection>false</RequiresDuplicateDetection>");
        }
        format!(
            "<entry xmlns=\"{ATOM}\"><content type=\"application/xml\">\
             <{description} xmlns=\"{CONNECT}\">{fields}</{description}></content></entry>",
        )
    }
}

/// A validated group of at most 32 definitions. Parents precede subscriptions;
/// names are single lower-case ASCII segments in the ordinary Service Bus profile.
pub struct Topology(Vec<Definition>);

impl Topology {
    /// Checks names, shared queue/topic name collisions, duplicate subscriptions,
    /// history windows and parent references before any network I/O.
    pub fn new(definitions: impl IntoIterator<Item = Definition>) -> Result<Self, TopologyError> {
        let mut definitions: Vec<_> = definitions.into_iter().take(MAX_DEFINITIONS + 1).collect();
        if definitions.is_empty() || definitions.len() > MAX_DEFINITIONS {
            return Err(TopologyError::Invalid("topology needs 1..=32 definitions"));
        }
        let mut entities = BTreeSet::new();
        let mut topics = BTreeSet::new();
        let mut subscriptions = BTreeSet::new();
        for entity in &definitions {
            validate_name(
                entity.name(),
                if matches!(entity, Definition::Subscription { .. }) {
                    50
                } else {
                    260
                },
            )?;
            if entity
                .history()
                .is_some_and(|seconds| !(20..=604_800).contains(&seconds))
            {
                return Err(TopologyError::Invalid("invalid duplicate detection window"));
            }
            match entity {
                Definition::Subscription { topic, name } => {
                    if !subscriptions.insert((topic.as_str(), name.as_str())) {
                        return Err(TopologyError::Invalid("duplicate subscription definition"));
                    }
                }
                _ => {
                    if !entities.insert(entity.name()) {
                        return Err(TopologyError::Invalid(
                            "duplicate queue or topic definition",
                        ));
                    }
                    if matches!(
                        entity,
                        Definition::Topic { .. } | Definition::ExternalTopic { .. }
                    ) {
                        topics.insert(entity.name());
                    }
                }
            }
        }
        if subscriptions
            .iter()
            .any(|(topic, _)| !topics.contains(topic))
        {
            return Err(TopologyError::Invalid(
                "subscription needs a declared topic",
            ));
        }
        definitions.sort_by_key(|entity| match entity {
            Definition::ExternalTopic { .. } => 0,
            Definition::Topic { .. } | Definition::Queue { .. } => 1,
            Definition::Subscription { .. } => 2,
        });
        Ok(Self(definitions))
    }
}

fn validate_name(name: &str, limit: usize) -> Result<(), TopologyError> {
    let alphanumeric = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    if name.len() > limit
        || !name.bytes().next().is_some_and(alphanumeric)
        || !name.bytes().last().is_some_and(alphanumeric)
        || !name
            .bytes()
            .all(|b| alphanumeric(b) || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(TopologyError::Invalid("invalid topology entity name"));
    }
    Ok(())
}

/// Sanitized startup failure; endpoint and bearer values are never in errors.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum TopologyError {
    /// Local configuration was rejected before using the endpoint.
    #[error("{0}")]
    Invalid(&'static str),
    /// The HTTPS operation did not complete; a PUT may have committed.
    #[error("Service Bus definition request did not complete")]
    Request,
    /// The endpoint rejected the request.
    #[error("Service Bus definition endpoint returned HTTP {0}")]
    Status(u16),
    /// The response did not describe the selected ordinary entity and options.
    #[error("Service Bus definition does not match the configured topology")]
    DefinitionMismatch,
    /// An externally owned topic must exist before startup can provision its subscription.
    #[error("externally owned Service Bus topic '{name}' does not exist")]
    MissingExternalTopic {
        /// Validated application-configured topic name.
        name: String,
    },
}

/// Separate, explicitly configured management plane. No AMQP credential,
/// connection, or message metadata can configure or invoke it.
pub struct AtomAdministration {
    origin: Url,
    client: reqwest::Client,
}

impl AtomAdministration {
    /// Uses an HTTPS namespace origin and optionally an extra PEM trust root.
    /// TLS hostname verification remains enabled; credentials are never redirected.
    pub fn new(origin: Url, extra_root_pem: Option<&[u8]>) -> Result<Self, TopologyError> {
        if origin.scheme() != "https"
            || !origin.has_host()
            || origin.path() != "/"
            || !origin.username().is_empty()
            || origin.password().is_some()
            || origin.query().is_some()
            || origin.fragment().is_some()
        {
            return Err(TopologyError::Invalid(
                "expected a credential-free HTTPS origin",
            ));
        }
        let mut client = reqwest::Client::builder()
            .https_only(true)
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(15));
        if let Some(pem) = extra_root_pem {
            let root = reqwest::Certificate::from_pem(pem)
                .map_err(|_| TopologyError::Invalid("invalid management trust root"))?;
            client = client.add_root_certificate(root);
        }
        Ok(Self {
            origin,
            client: client
                .build()
                .map_err(|_| TopologyError::Invalid("invalid management HTTPS configuration"))?,
        })
    }

    /// Creates missing definitions and checks existing ones using the supplied
    /// management bearer credential. Call during startup before opening AMQP
    /// links and reporting readiness. External topics are read only. Does not
    /// update, delete, or purge.
    ///
    /// An error can leave a partially applied plan. A later call can inspect
    /// and resume it; callers must keep concurrent changes out of their topology.
    pub async fn ensure(&self, topology: &Topology, bearer: &str) -> Result<(), TopologyError> {
        if bearer.is_empty() || bearer.len() > 8192 || !bearer.bytes().all(|b| b.is_ascii_graphic())
        {
            return Err(TopologyError::Invalid(
                "invalid management bearer credential",
            ));
        }
        for entity in &topology.0 {
            self.ensure_definition(entity, bearer).await?;
        }
        Ok(())
    }

    async fn ensure_definition(
        &self,
        entity: &Definition,
        bearer: &str,
    ) -> Result<(), TopologyError> {
        let mut url = self.origin.clone();
        {
            let mut path = url
                .path_segments_mut()
                .map_err(|_| TopologyError::Request)?;
            path.pop_if_empty();
            if let Definition::Subscription { topic, .. } = entity {
                path.push(topic).push("Subscriptions");
            }
            path.push(entity.name());
        }
        url.query_pairs_mut().append_pair("api-version", VERSION);
        let mut definition_url = url.clone();
        definition_url
            .query_pairs_mut()
            .append_pair("enrich", "False");
        let read = || {
            self.client
                .request(Method::GET, definition_url.clone())
                .bearer_auth(bearer)
        };
        let response = read().send().await.map_err(|_| TopologyError::Request)?;
        match response.status() {
            StatusCode::OK => return check_response(response, entity).await,
            StatusCode::NOT_FOUND if let Definition::ExternalTopic { name } = entity => {
                return Err(TopologyError::MissingExternalTopic { name: name.clone() });
            }
            StatusCode::NOT_FOUND => {}
            status => return Err(TopologyError::Status(status.as_u16())),
        }
        let created = self
            .client
            .put(url)
            .bearer_auth(bearer)
            .header(CONTENT_TYPE, MEDIA)
            .body(entity.create_body())
            .send()
            .await
            .map_err(|_| TopologyError::Request)?;
        match created.status() {
            StatusCode::CREATED => check_response(created, entity).await,
            StatusCode::CONFLICT => {
                // Another startup may have created it between our GET and PUT.
                let existing = read().send().await.map_err(|_| TopologyError::Request)?;
                if existing.status() != StatusCode::OK {
                    return Err(TopologyError::Status(existing.status().as_u16()));
                }
                check_response(existing, entity).await
            }
            status => Err(TopologyError::Status(status.as_u16())),
        }
    }
}

async fn check_response(mut response: Response, entity: &Definition) -> Result<(), TopologyError> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| TopologyError::Request)? {
        if chunk.len() > MAX_REPLY_BYTES - body.len() {
            return Err(TopologyError::DefinitionMismatch);
        }
        body.extend_from_slice(&chunk);
    }
    let body = std::str::from_utf8(&body).map_err(|_| TopologyError::DefinitionMismatch)?;
    let document = Document::parse_with_options(
        body,
        ParsingOptions {
            nodes_limit: 256,
            ..ParsingOptions::default()
        },
    )
    .map_err(|_| TopologyError::DefinitionMismatch)?;
    let root = document.root_element();
    let description = child(child(root, ATOM, "content")?, CONNECT, entity.description())?;
    if !root.has_tag_name((ATOM, "entry"))
        || child(root, ATOM, "title")?.text() != Some(entity.name())
    {
        return Err(TopologyError::DefinitionMismatch);
    }
    if matches!(entity, Definition::ExternalTopic { .. }) {
        return Ok(());
    }
    if !matches!(entity, Definition::Topic { .. })
        && child(description, CONNECT, "RequiresSession")?.text() != Some("false")
    {
        return Err(TopologyError::DefinitionMismatch);
    }
    if !matches!(entity, Definition::Subscription { .. }) {
        let expected = if entity.history().is_some() {
            "true"
        } else {
            "false"
        };
        if child(description, CONNECT, "RequiresDuplicateDetection")?.text() != Some(expected) {
            return Err(TopologyError::DefinitionMismatch);
        }
        if let Some(seconds) = entity.history() {
            let history = child(description, CONNECT, "DuplicateDetectionHistoryTimeWindow")?
                .text()
                .and_then(|value| value.parse::<jiff::Span>().ok())
                .and_then(|span| {
                    span.to_duration(jiff::SpanRelativeTo::days_are_24_hours())
                        .ok()
                });
            if history != Some(jiff::SignedDuration::from_secs(i64::from(seconds))) {
                return Err(TopologyError::DefinitionMismatch);
            }
        }
    }
    Ok(())
}

fn child<'a, 'input>(
    parent: Node<'a, 'input>,
    namespace: &str,
    name: &str,
) -> Result<Node<'a, 'input>, TopologyError> {
    let mut matching = parent
        .children()
        .filter(|node| node.has_tag_name((namespace, name)));
    match (matching.next(), matching.next()) {
        (Some(node), None) => Ok(node),
        _ => Err(TopologyError::DefinitionMismatch),
    }
}
