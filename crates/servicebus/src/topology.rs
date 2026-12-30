//! Explicit startup provisioning over the ordinary Service Bus Atom HTTPS
//! definition API. It is independent of the AMQP data connection.

use std::collections::BTreeSet;
use std::time::Duration;

use reqwest::header::{CONTENT_TYPE, IF_MATCH};
use reqwest::{Method, Response, StatusCode};
use roxmltree::{Document, Node, ParsingOptions};
use url::Url;

const ATOM: &str = "http://www.w3.org/2005/Atom";
const CONNECT: &str = "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect";
const XSI: &str = "http://www.w3.org/2001/XMLSchema-instance";
const MEDIA: &str = "application/atom+xml; charset=utf-8";
const VERSION: &str = "2024-05";
const MAX_DEFINITIONS: usize = 32;
const MAX_REPLY_BYTES: usize = 64 * 1024;
const MAX_ENTITY_NAME: usize = 260;

/// A namespace-local prefix for the ordinary queues an application uses for
/// messaging infrastructure. Application queue and topic names stay independent.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SystemQueuePrefix(String);

impl SystemQueuePrefix {
    /// An empty prefix preserves existing names. A nonempty prefix must be a
    /// valid lowercase entity name; invalid input is refused rather than rewritten.
    pub fn new(prefix: &str) -> Result<Self, TopologyError> {
        if !prefix.is_empty() {
            validate_name(prefix, MAX_ENTITY_NAME - 2)?;
        }
        Ok(Self(prefix.to_owned()))
    }

    /// Resolves the physical name to use in both a queue definition and its
    /// AMQP routes. An explicit name (for example a dead-letter override) is
    /// already fully qualified and is left as given.
    pub fn resolve(&self, default: &str, explicit: Option<&str>) -> Result<String, TopologyError> {
        let name = explicit.unwrap_or(default);
        validate_name(name, MAX_ENTITY_NAME)?;
        if explicit.is_some() || self.0.is_empty() {
            return Ok(name.to_owned());
        }
        let qualified = format!("{}.{name}", self.0);
        validate_name(&qualified, MAX_ENTITY_NAME)?;
        Ok(qualified)
    }
}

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
    /// An owned queue requiring immutable native partitioning.
    PartitionedQueue {
        /// The queue name.
        name: String,
        /// The same duplicate history window as an ordinary queue.
        duplicate_history_seconds: Option<u32>,
    },
    /// A node's response queue. Requires five-minute broker idle deletion.
    ResponseQueue {
        /// Application-selected physical name, including any scope.
        name: String,
    },
    /// A node's control queue. Requires five-minute broker idle deletion.
    ControlQueue {
        /// Application-selected physical name, including any scope.
        name: String,
    },
    /// A publish-only topic.
    Topic {
        /// The topic name.
        name: String,
        /// Enables duplicate detection for this history window when set.
        duplicate_history_seconds: Option<u32>,
    },
    /// An owned topic requiring immutable native partitioning.
    PartitionedTopic {
        /// The topic name.
        name: String,
        /// The same duplicate history window as an ordinary topic.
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
    /// An ordinary named subscription created with one `$Default` SQL filter.
    /// Existing subscriptions must already have that sole rule.
    SubscriptionWithSqlRule {
        /// The topic, declared in the same plan.
        topic: String,
        /// The subscription name.
        name: String,
        /// Trusted configuration text in the broker's supported SQL grammar.
        expression: String,
    },
    /// An application-owned subscription with a sole actionless `$Default` SQL
    /// filter. Setup may replace a different SQL expression on that rule.
    OwnedSubscriptionWithSqlRule {
        /// The topic, declared in the same plan. Ownership of the child does not extend to the topic.
        topic: String,
        /// The application-owned subscription name.
        name: String,
        /// Trusted configuration text in the broker's supported SQL grammar.
        expression: String,
    },
}

impl Definition {
    fn name(&self) -> &str {
        match self {
            Self::Queue { name, .. }
            | Self::PartitionedQueue { name, .. }
            | Self::PartitionedTopic { name, .. }
            | Self::ResponseQueue { name }
            | Self::ControlQueue { name }
            | Self::Topic { name, .. }
            | Self::ExternalTopic { name }
            | Self::Subscription { name, .. }
            | Self::SubscriptionWithSqlRule { name, .. }
            | Self::OwnedSubscriptionWithSqlRule { name, .. } => name,
        }
    }

    fn requires_idle_deletion(&self) -> bool {
        matches!(self, Self::ResponseQueue { .. } | Self::ControlQueue { .. })
    }

    fn partitioned(&self) -> bool {
        matches!(
            self,
            Self::PartitionedQueue { .. } | Self::PartitionedTopic { .. }
        )
    }

    fn topic(&self) -> Option<&str> {
        match self {
            Self::Subscription { topic, .. }
            | Self::SubscriptionWithSqlRule { topic, .. }
            | Self::OwnedSubscriptionWithSqlRule { topic, .. } => Some(topic),
            _ => None,
        }
    }

    fn initial_sql(&self) -> Option<&str> {
        match self {
            Self::SubscriptionWithSqlRule { expression, .. }
            | Self::OwnedSubscriptionWithSqlRule { expression, .. } => Some(expression),
            _ => None,
        }
    }

    fn history(&self) -> Option<u32> {
        match self {
            Self::Queue {
                duplicate_history_seconds,
                ..
            }
            | Self::PartitionedQueue {
                duplicate_history_seconds,
                ..
            }
            | Self::PartitionedTopic {
                duplicate_history_seconds,
                ..
            }
            | Self::Topic {
                duplicate_history_seconds,
                ..
            } => *duplicate_history_seconds,
            Self::ResponseQueue { .. }
            | Self::ControlQueue { .. }
            | Self::Subscription { .. }
            | Self::SubscriptionWithSqlRule { .. }
            | Self::OwnedSubscriptionWithSqlRule { .. }
            | Self::ExternalTopic { .. } => None,
        }
    }

    fn description(&self) -> &'static str {
        match self {
            Self::Queue { .. }
            | Self::PartitionedQueue { .. }
            | Self::ResponseQueue { .. }
            | Self::ControlQueue { .. } => "QueueDescription",
            Self::Topic { .. } | Self::PartitionedTopic { .. } | Self::ExternalTopic { .. } => {
                "TopicDescription"
            }
            Self::Subscription { .. }
            | Self::SubscriptionWithSqlRule { .. }
            | Self::OwnedSubscriptionWithSqlRule { .. } => "SubscriptionDescription",
        }
    }

    fn create_body(&self) -> String {
        let description = self.description();
        let mut fields = String::new();
        if matches!(self, Self::Queue { .. }) || self.topic().is_some() {
            fields.push_str(
                "<LockDuration>PT1M</LockDuration><RequiresSession>false</RequiresSession>\
                 <MaxDeliveryCount>10</MaxDeliveryCount>\
                 <DeadLetteringOnMessageExpiration>false</DeadLetteringOnMessageExpiration>",
            );
        }
        if self.topic().is_some() {
            fields.push_str(
                "<DeadLetteringOnFilterEvaluationExceptions>true\
                 </DeadLetteringOnFilterEvaluationExceptions>",
            );
            if let Some(expression) = self.initial_sql() {
                fields.push_str("<DefaultRuleDescription>");
                push_sql_rule_fields(&mut fields, expression);
                fields.push_str("</DefaultRuleDescription>");
            }
        } else {
            // Only system and partitioned queues use SDK order.
            let sdk_queue =
                self.requires_idle_deletion() || matches!(self, Self::PartitionedQueue { .. });
            if sdk_queue {
                fields.push_str("<LockDuration>PT1M</LockDuration>");
            }
            fields.push_str(if self.history().is_some() {
                "<RequiresDuplicateDetection>true</RequiresDuplicateDetection>"
            } else {
                "<RequiresDuplicateDetection>false</RequiresDuplicateDetection>"
            });
            if sdk_queue {
                fields.push_str(
                    "<RequiresSession>false</RequiresSession>\
                     <DeadLetteringOnMessageExpiration>false</DeadLetteringOnMessageExpiration>",
                );
            }
            if let Some(seconds) = self.history() {
                fields.push_str(&format!(
                    "<DuplicateDetectionHistoryTimeWindow>PT{seconds}S</DuplicateDetectionHistoryTimeWindow>"
                ));
            }
            if sdk_queue {
                fields.push_str("<MaxDeliveryCount>10</MaxDeliveryCount>");
            }
            if self.requires_idle_deletion() {
                fields.push_str("<AutoDeleteOnIdle>PT5M</AutoDeleteOnIdle>");
            }
            if self.partitioned() {
                fields.push_str("<EnablePartitioning>true</EnablePartitioning>");
            }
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
                if entity.topic().is_some() {
                    50
                } else {
                    MAX_ENTITY_NAME
                },
            )?;
            if entity
                .history()
                .is_some_and(|seconds| !(20..=604_800).contains(&seconds))
            {
                return Err(TopologyError::Invalid("invalid duplicate detection window"));
            }
            if let Some(topic) = entity.topic() {
                if !subscriptions.insert((topic, entity.name())) {
                    return Err(TopologyError::Invalid("duplicate subscription definition"));
                }
                if let Some(expression) = entity.initial_sql() {
                    validate_sql_text(expression)?;
                }
            } else {
                if !entities.insert(entity.name()) {
                    return Err(TopologyError::Invalid(
                        "duplicate queue or topic definition",
                    ));
                }
                if matches!(
                    entity,
                    Definition::Topic { .. }
                        | Definition::PartitionedTopic { .. }
                        | Definition::ExternalTopic { .. }
                ) {
                    topics.insert(entity.name());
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
            Definition::Topic { .. }
            | Definition::PartitionedTopic { .. }
            | Definition::PartitionedQueue { .. }
            | Definition::Queue { .. }
            | Definition::ResponseQueue { .. }
            | Definition::ControlQueue { .. } => 1,
            Definition::Subscription { .. }
            | Definition::SubscriptionWithSqlRule { .. }
            | Definition::OwnedSubscriptionWithSqlRule { .. } => 2,
        });
        Ok(Self(definitions))
    }
}

fn validate_sql_text(expression: &str) -> Result<(), TopologyError> {
    if expression.trim().is_empty()
        || expression.encode_utf16().count() > 1024
        || expression.chars().any(|ch| {
            !matches!(ch, '\t' | '\n' | '\r' | '\u{20}'..='\u{d7ff}' | '\u{e000}'..='\u{fffd}' | '\u{10000}'..='\u{10ffff}')
        })
    {
        return Err(TopologyError::Invalid("invalid initial SQL filter text"));
    }
    Ok(())
}

fn push_xml_text(output: &mut String, text: &str) {
    for ch in text.chars() {
        match ch {
            '&' => output.push_str("&amp;"),
            '<' => output.push_str("&lt;"),
            '>' => output.push_str("&gt;"),
            '\r' => output.push_str("&#13;"),
            _ => output.push(ch),
        }
    }
}

fn push_sql_rule_fields(output: &mut String, expression: &str) {
    output.push_str(&format!(
        "<Filter xmlns:i=\"{XSI}\" i:type=\"SqlFilter\"><SqlExpression>"
    ));
    push_xml_text(output, expression);
    output.push_str("</SqlExpression><Parameters /></Filter><Name>$Default</Name>");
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
    /// The management endpoint refused an explicitly partitioned definition.
    #[error(
        "Service Bus entity '{name}' returned HTTP {status}; check Manage permission and support for EnablePartitioning=true"
    )]
    PartitioningStatus {
        /// Configured physical entity.
        name: String,
        /// Management HTTP status.
        status: u16,
    },
    /// The stored immutable partition setting is incompatible or ambiguous.
    #[error(
        "Service Bus entity '{name}' must report EnablePartitioning={expected}; select a matching entity instead of changing it in place"
    )]
    PartitioningMismatch {
        /// Configured physical entity.
        name: String,
        /// Required partition mode.
        expected: bool,
    },
    /// The management endpoint refused a scoped system queue operation.
    #[error(
        "Service Bus queue '{name}' returned HTTP {status}; check Manage permission and support for AutoDeleteOnIdle=PT5M"
    )]
    SystemQueueStatus {
        /// Configured physical queue.
        name: String,
        /// Management HTTP status.
        status: u16,
    },
    /// The broker did not confirm the required queue idle lifetime.
    #[error(
        "Service Bus queue '{name}' must report AutoDeleteOnIdle=PT5M; verify broker support or provision a matching queue"
    )]
    IdleLifetimeMismatch {
        /// Configured physical queue.
        name: String,
    },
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
    /// links and reporting readiness. External topics are read only. For
    /// `OwnedSubscriptionWithSqlRule` only, an existing sole SQL `$Default`
    /// with a different expression may be updated. Other definitions only
    /// check existing state and never update, delete, or purge.
    ///
    /// An error can leave a partially applied plan. A later call can inspect
    /// and resume it; callers must keep concurrent changes out of their topology.
    pub async fn ensure(&self, topology: &Topology, bearer: &str) -> Result<(), TopologyError> {
        #[cfg(all(test, feature = "emulator"))]
        crate::response_ownership::ENSURES.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if bearer.is_empty() || bearer.len() > 8192 || !bearer.bytes().all(|b| b.is_ascii_graphic())
        {
            return Err(TopologyError::Invalid(
                "invalid management bearer credential",
            ));
        }
        for entity in &topology.0 {
            match self.ensure_definition(entity, bearer).await {
                Err(TopologyError::Status(status)) if entity.partitioned() => {
                    return Err(TopologyError::PartitioningStatus {
                        name: entity.name().to_owned(),
                        status,
                    });
                }
                Err(TopologyError::Status(status)) if entity.requires_idle_deletion() => {
                    return Err(TopologyError::SystemQueueStatus {
                        name: entity.name().to_owned(),
                        status,
                    });
                }
                result => result?,
            }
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
            if let Some(topic) = entity.topic() {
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
            StatusCode::OK => {
                let update = matches!(entity, Definition::OwnedSubscriptionWithSqlRule { .. });
                return self
                    .check_definition(response, entity, url, bearer, update)
                    .await;
            }
            StatusCode::NOT_FOUND if let Definition::ExternalTopic { name } = entity => {
                return Err(TopologyError::MissingExternalTopic { name: name.clone() });
            }
            StatusCode::NOT_FOUND => {}
            status => return Err(TopologyError::Status(status.as_u16())),
        }
        let created = self
            .client
            .put(url.clone())
            .bearer_auth(bearer)
            .header(CONTENT_TYPE, MEDIA)
            .body(entity.create_body())
            .send()
            .await
            .map_err(|_| TopologyError::Request)?;
        match created.status() {
            StatusCode::CREATED if !entity.requires_idle_deletion() && !entity.partitioned() => {
                self.check_definition(created, entity, url, bearer, false)
                    .await
            }
            StatusCode::CREATED | StatusCode::CONFLICT => {
                // Read after a race, or to verify stored idle and partition settings.
                drop(created);
                let existing = read().send().await.map_err(|_| TopologyError::Request)?;
                if existing.status() != StatusCode::OK {
                    return Err(TopologyError::Status(existing.status().as_u16()));
                }
                self.check_definition(existing, entity, url, bearer, false)
                    .await
            }
            status => Err(TopologyError::Status(status.as_u16())),
        }
    }

    async fn check_definition(
        &self,
        response: Response,
        entity: &Definition,
        url: Url,
        bearer: &str,
        update: bool,
    ) -> Result<(), TopologyError> {
        check_response(response, entity).await?;
        let Some(expression) = entity.initial_sql() else {
            return Ok(());
        };
        if self.read_sql_rule(url.clone(), bearer).await? == expression {
            return Ok(());
        }
        if !update {
            return Err(TopologyError::DefinitionMismatch);
        }
        self.update_sql_rule(url.clone(), bearer, expression)
            .await?;
        if self.read_sql_rule(url, bearer).await? != expression {
            return Err(TopologyError::DefinitionMismatch);
        }
        Ok(())
    }

    async fn read_sql_rule(&self, mut url: Url, bearer: &str) -> Result<String, TopologyError> {
        url.path_segments_mut()
            .map_err(|_| TopologyError::Request)?
            .push("rules");
        url.query_pairs_mut()
            .append_pair("enrich", "False")
            .append_pair("$skip", "0")
            .append_pair("$top", "2");
        let rules = self
            .client
            .get(url)
            .bearer_auth(bearer)
            .send()
            .await
            .map_err(|_| TopologyError::Request)?;
        if rules.status() != StatusCode::OK {
            return Err(TopologyError::Status(rules.status().as_u16()));
        }
        let body = read_xml(rules).await?;
        Ok(sql_rule_expression(parse_xml(&body)?.root_element())?.to_owned())
    }

    async fn update_sql_rule(
        &self,
        mut url: Url,
        bearer: &str,
        expression: &str,
    ) -> Result<(), TopologyError> {
        url.path_segments_mut()
            .map_err(|_| TopologyError::Request)?
            .push("rules")
            .push("$Default");
        let mut body = format!(
            "<entry xmlns=\"{ATOM}\"><content type=\"application/xml\">\
             <RuleDescription xmlns=\"{CONNECT}\">"
        );
        push_sql_rule_fields(&mut body, expression);
        body.push_str("</RuleDescription></content></entry>");
        let updated = self
            .client
            .put(url)
            .bearer_auth(bearer)
            .header(CONTENT_TYPE, MEDIA)
            .header(IF_MATCH, "*")
            .body(body)
            .send()
            .await
            .map_err(|_| TopologyError::Request)?;
        if updated.status() != StatusCode::OK {
            return Err(TopologyError::Status(updated.status().as_u16()));
        }
        Ok(())
    }
}

async fn read_xml(mut response: Response) -> Result<Vec<u8>, TopologyError> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| TopologyError::Request)? {
        if chunk.len() > MAX_REPLY_BYTES - body.len() {
            return Err(TopologyError::DefinitionMismatch);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

fn parse_xml(body: &[u8]) -> Result<Document<'_>, TopologyError> {
    let body = std::str::from_utf8(body).map_err(|_| TopologyError::DefinitionMismatch)?;
    Document::parse_with_options(
        body,
        ParsingOptions {
            nodes_limit: 256,
            ..ParsingOptions::default()
        },
    )
    .map_err(|_| TopologyError::DefinitionMismatch)
}

fn sql_rule_expression<'a>(feed: Node<'a, '_>) -> Result<&'a str, TopologyError> {
    if !feed.has_tag_name((ATOM, "feed")) {
        return Err(TopologyError::DefinitionMismatch);
    }
    let entry = child(feed, ATOM, "entry")?;
    let rule = child(child(entry, ATOM, "content")?, CONNECT, "RuleDescription")?;
    let filter = child(rule, CONNECT, "Filter")?;
    let parameters = child(filter, CONNECT, "Parameters")?;
    if child(rule, CONNECT, "Name")?.text() != Some("$Default")
        || filter.attribute((XSI, "type")) != Some("SqlFilter")
        || rule
            .children()
            .any(|node| node.has_tag_name((CONNECT, "Action")))
        || parameters
            .children()
            .any(|node| !node.is_text() || !node.text().is_some_and(|text| text.trim().is_empty()))
    {
        return Err(TopologyError::DefinitionMismatch);
    }
    child(filter, CONNECT, "SqlExpression")?
        .text()
        .ok_or(TopologyError::DefinitionMismatch)
}

async fn check_response(response: Response, entity: &Definition) -> Result<(), TopologyError> {
    let body = read_xml(response).await?;
    check_document(&body, entity)
}

fn check_document(body: &[u8], entity: &Definition) -> Result<(), TopologyError> {
    let document = parse_xml(body)?;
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
    if entity.partitioned() {
        let mut fields = description
            .descendants()
            .filter(|node| node.is_element() && node.tag_name().name() == "EnablePartitioning");
        let valid = fields.next().is_some_and(|field| {
            fields.next().is_none()
                && field.parent() == Some(description)
                && field.has_tag_name((CONNECT, "EnablePartitioning"))
                && field.attributes().len() == 0
                && field.children().count() == 1
                && field.text() == Some("true")
        });
        if !valid {
            return Err(TopologyError::PartitioningMismatch {
                name: entity.name().to_owned(),
                expected: true,
            });
        }
    }
    if entity.requires_idle_deletion() {
        let lifetime = child(description, CONNECT, "AutoDeleteOnIdle")
            .ok()
            .filter(|node| node.attributes().len() == 0 && node.children().count() == 1)
            .and_then(|node| node.text())
            .and_then(|value| {
                jiff::fmt::temporal::SpanParser::new()
                    .parse_duration(value)
                    .ok()
            });
        if lifetime != Some(jiff::SignedDuration::from_secs(300)) {
            return Err(TopologyError::IdleLifetimeMismatch {
                name: entity.name().to_owned(),
            });
        }
    }
    if !matches!(
        entity,
        Definition::Topic { .. } | Definition::PartitionedTopic { .. }
    ) && child(description, CONNECT, "RequiresSession")?.text() != Some("false")
    {
        return Err(TopologyError::DefinitionMismatch);
    }
    if entity.topic().is_none() {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owned_partition_mode_and_duplicate_history_are_independent() -> Result<(), TopologyError> {
        let name = "orders".to_owned();
        let flag = "<EnablePartitioning>true</EnablePartitioning>";
        for duplicate_history_seconds in [None, Some(60)] {
            let (detection, history) = if duplicate_history_seconds.is_some() {
                (
                    "<RequiresDuplicateDetection>true</RequiresDuplicateDetection>",
                    "<DuplicateDetectionHistoryTimeWindow>PT60S</DuplicateDetectionHistoryTimeWindow>",
                )
            } else {
                (
                    "<RequiresDuplicateDetection>false</RequiresDuplicateDetection>",
                    "",
                )
            };
            for (kind, ordinary, partitioned) in [
                (
                    "QueueDescription",
                    Definition::Queue {
                        name: name.clone(),
                        duplicate_history_seconds,
                    },
                    Definition::PartitionedQueue {
                        name: name.clone(),
                        duplicate_history_seconds,
                    },
                ),
                (
                    "TopicDescription",
                    Definition::Topic {
                        name: name.clone(),
                        duplicate_history_seconds,
                    },
                    Definition::PartitionedTopic {
                        name: name.clone(),
                        duplicate_history_seconds,
                    },
                ),
            ] {
                assert!(Topology::new([ordinary.clone(), partitioned.clone()]).is_err());
                let body = |fields: String| {
                    format!(
                        "<entry xmlns=\"{ATOM}\"><content type=\"application/xml\">\
                         <{kind} xmlns=\"{CONNECT}\">{fields}</{kind}></content></entry>"
                    )
                };
                let (plain, enabled) = if kind == "QueueDescription" {
                    (
                        format!(
                            "<LockDuration>PT1M</LockDuration><RequiresSession>false</RequiresSession>\
                             <MaxDeliveryCount>10</MaxDeliveryCount>\
                             <DeadLetteringOnMessageExpiration>false</DeadLetteringOnMessageExpiration>\
                             {detection}{history}"
                        ),
                        format!(
                            "<LockDuration>PT1M</LockDuration>{detection}\
                             <RequiresSession>false</RequiresSession>\
                             <DeadLetteringOnMessageExpiration>false</DeadLetteringOnMessageExpiration>\
                             {history}<MaxDeliveryCount>10</MaxDeliveryCount>{flag}"
                        ),
                    )
                } else {
                    (
                        format!("{detection}{history}"),
                        format!("{detection}{history}{flag}"),
                    )
                };
                assert_eq!(ordinary.create_body(), body(plain));
                let expected = body(enabled);
                assert_eq!(partitioned.create_body(), expected);
                let entry = expected.replace("<content ", "<title>orders</title><content ");
                check_document(entry.as_bytes(), &ordinary)?;
                check_document(entry.as_bytes(), &partitioned)?;
                if duplicate_history_seconds.is_some() {
                    assert!(
                        check_document(entry.replace("PT60S", "PT61S").as_bytes(), &partitioned)
                            .is_err()
                    );
                }
                for value in [String::new(), flag.replace("true", "false")] {
                    let xml = entry.replace(flag, &value);
                    check_document(xml.as_bytes(), &ordinary)?;
                    assert!(matches!(
                        check_document(xml.as_bytes(), &partitioned),
                        Err(TopologyError::PartitioningMismatch { .. })
                    ));
                }
                for bad in [
                    flag.repeat(2),
                    flag.replace("true", "1"),
                    flag.replace("true", "true<x/>"),
                    flag.replacen('>', " extra=\"1\">", 1),
                    format!("{flag}<nested>{flag}</nested>"),
                    flag.replace(
                        "<EnablePartitioning>",
                        "<EnablePartitioning xmlns=\"urn:wrong\">",
                    ),
                    format!("<nested>{flag}</nested>"),
                ] {
                    let xml = entry.replace(flag, &bad);
                    check_document(xml.as_bytes(), &ordinary)?;
                    assert!(matches!(
                        check_document(xml.as_bytes(), &partitioned),
                        Err(TopologyError::PartitioningMismatch { .. })
                    ));
                }
                if matches!(partitioned, Definition::PartitionedTopic { .. }) {
                    check_document(
                        entry.as_bytes(),
                        &Definition::ExternalTopic { name: name.clone() },
                    )?;
                    Topology::new([
                        partitioned,
                        Definition::Subscription {
                            topic: name.clone(),
                            name: "events".into(),
                        },
                    ])?;
                }
            }
        }
        Ok(())
    }

    #[test]
    fn idle_deletion_is_explicit_and_verified_in_the_queue_namespace() -> Result<(), TopologyError>
    {
        let name = "acct.response.node".to_owned();
        let ordinary = Definition::Queue {
            name: name.clone(),
            duplicate_history_seconds: None,
        };
        assert!(!ordinary.create_body().contains("AutoDeleteOnIdle"));
        for entity in [
            Definition::ResponseQueue { name: name.clone() },
            Definition::ControlQueue { name: name.clone() },
        ] {
            assert!(Topology::new([ordinary.clone(), entity.clone()]).is_err());
            let request = entity.create_body();
            let idle = "<AutoDeleteOnIdle>PT5M</AutoDeleteOnIdle>";
            assert_eq!(request.matches(idle).count(), 1);
            let entry = request.replace("<content ", &format!("<title>{name}</title><content "));
            check_document(entry.as_bytes(), &entity)?;
            check_document(entry.replace("PT5M", "PT300S").as_bytes(), &entity)?;
            let entry = entry.replace(
                idle,
                &format!("{idle}<EnablePartitioning>true</EnablePartitioning>"),
            );
            check_document(entry.as_bytes(), &entity)?;
            for invalid in [
                String::new(),
                idle.repeat(2),
                idle.replace("PT5M", "PT6M"),
                idle.replace("PT5M", "5 minutes"),
                idle.replace(
                    "<AutoDeleteOnIdle>",
                    "<AutoDeleteOnIdle xmlns=\"urn:other\">",
                ),
            ] {
                assert!(matches!(
                    check_document(entry.replace(idle, &invalid).as_bytes(), &entity),
                    Err(TopologyError::IdleLifetimeMismatch { .. })
                ));
            }
        }
        Ok(())
    }
}
