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
const XSI: &str = "http://www.w3.org/2001/XMLSchema-instance";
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
}

impl Definition {
    fn name(&self) -> &str {
        match self {
            Self::Queue { name, .. }
            | Self::Topic { name, .. }
            | Self::ExternalTopic { name }
            | Self::Subscription { name, .. }
            | Self::SubscriptionWithSqlRule { name, .. } => name,
        }
    }

    fn topic(&self) -> Option<&str> {
        match self {
            Self::Subscription { topic, .. } | Self::SubscriptionWithSqlRule { topic, .. } => {
                Some(topic)
            }
            _ => None,
        }
    }

    fn initial_sql(&self) -> Option<&str> {
        match self {
            Self::SubscriptionWithSqlRule { expression, .. } => Some(expression),
            _ => None,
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
            Self::Subscription { .. }
            | Self::SubscriptionWithSqlRule { .. }
            | Self::ExternalTopic { .. } => None,
        }
    }

    fn description(&self) -> &'static str {
        match self {
            Self::Queue { .. } => "QueueDescription",
            Self::Topic { .. } | Self::ExternalTopic { .. } => "TopicDescription",
            Self::Subscription { .. } | Self::SubscriptionWithSqlRule { .. } => {
                "SubscriptionDescription"
            }
        }
    }

    fn create_body(&self) -> String {
        let description = self.description();
        let mut fields = String::new();
        if !matches!(self, Self::Topic { .. }) {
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
                fields.push_str(&format!(
                    "<DefaultRuleDescription><Filter xmlns:i=\"{XSI}\" i:type=\"SqlFilter\">\
                     <SqlExpression>"
                ));
                push_xml_text(&mut fields, expression);
                fields.push_str(
                    "</SqlExpression><Parameters /></Filter><Name>$Default</Name>\
                     </DefaultRuleDescription>",
                );
            }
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
                if entity.topic().is_some() { 50 } else { 260 },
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
                    Definition::Topic { .. } | Definition::ExternalTopic { .. }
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
            Definition::Topic { .. } | Definition::Queue { .. } => 1,
            Definition::Subscription { .. } | Definition::SubscriptionWithSqlRule { .. } => 2,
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
    /// update, delete, or purge. A configured initial SQL rule is checked on
    /// both new and existing subscriptions; rule drift is a definition mismatch.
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
            StatusCode::OK => return self.check_definition(response, entity, url, bearer).await,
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
            StatusCode::CREATED => self.check_definition(created, entity, url, bearer).await,
            StatusCode::CONFLICT => {
                // Another startup may have created it between our GET and PUT.
                let existing = read().send().await.map_err(|_| TopologyError::Request)?;
                if existing.status() != StatusCode::OK {
                    return Err(TopologyError::Status(existing.status().as_u16()));
                }
                self.check_definition(existing, entity, url, bearer).await
            }
            status => Err(TopologyError::Status(status.as_u16())),
        }
    }

    async fn check_definition(
        &self,
        response: Response,
        entity: &Definition,
        mut url: Url,
        bearer: &str,
    ) -> Result<(), TopologyError> {
        check_response(response, entity).await?;
        if let Some(expression) = entity.initial_sql() {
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
            check_sql_rule(parse_xml(&body)?.root_element(), expression)?;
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

fn check_sql_rule(feed: Node<'_, '_>, expression: &str) -> Result<(), TopologyError> {
    if !feed.has_tag_name((ATOM, "feed")) {
        return Err(TopologyError::DefinitionMismatch);
    }
    let entry = child(feed, ATOM, "entry")?;
    let rule = child(child(entry, ATOM, "content")?, CONNECT, "RuleDescription")?;
    let filter = child(rule, CONNECT, "Filter")?;
    let parameters = child(filter, CONNECT, "Parameters")?;
    if child(rule, CONNECT, "Name")?.text() != Some("$Default")
        || filter.attribute((XSI, "type")) != Some("SqlFilter")
        || child(filter, CONNECT, "SqlExpression")?.text() != Some(expression)
        || rule
            .children()
            .any(|node| node.has_tag_name((CONNECT, "Action")))
        || parameters
            .children()
            .any(|node| !node.is_text() || !node.text().is_some_and(|text| text.trim().is_empty()))
    {
        return Err(TopologyError::DefinitionMismatch);
    }
    Ok(())
}

async fn check_response(response: Response, entity: &Definition) -> Result<(), TopologyError> {
    let body = read_xml(response).await?;
    let document = parse_xml(&body)?;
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
