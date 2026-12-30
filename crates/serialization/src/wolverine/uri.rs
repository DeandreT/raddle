//! Canonical Wolverine V6.62.0 endpoint URI parser and deny-by-default
//! `ReplyUriAllowlist`.
//!
//! Incoming `reply-uri` headers are untrusted wire claims. Callers must parse
//! and match them against an explicit [`ReplyUriAllowlist`] before routing any
//! response; listen-only subscription URIs (`pubsub://project/topic/sub`,
//! `asb://topic/topic/sub`) are always refused as reply targets.

use std::collections::BTreeSet;
use std::fmt;

use super::WolverineError;

const MAX_URI_BYTES: usize = 2_048;

/// SQL transport URI scheme dialect.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum SqlUriDialect {
    /// `postgresql://`
    Postgresql,
    /// `mysql://`
    Mysql,
    /// `sqlite://`
    Sqlite,
}

impl SqlUriDialect {
    /// Canonical lowercase scheme string.
    pub fn scheme(self) -> &'static str {
        match self {
            Self::Postgresql => "postgresql",
            Self::Mysql => "mysql",
            Self::Sqlite => "sqlite",
        }
    }
}

/// Disambiguates custom named broker URI schemes that reuse `topic/` or
/// `subject/` path shapes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CustomSchemeKind {
    /// Named Kafka transport (`{protocol}://topic/{topic}`).
    Kafka,
    /// Named NATS transport (`{protocol}://subject/{subject}`).
    Nats,
    /// Named MQTT transport (`{protocol}://topic/{topic}`).
    Mqtt,
}

/// Canonical Wolverine V6.62.0 endpoint URI across supported broker, SQL, and
/// control schemes.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
#[non_exhaustive]
pub enum WolverineEndpointUri {
    /// `rabbitmq://queue/{queue}`
    RabbitMqQueue {
        /// Queue name.
        queue: String,
    },
    /// `rabbitmq://exchange/{exchange}`
    RabbitMqExchange {
        /// Exchange name.
        exchange: String,
    },
    /// `rabbitmq://topic/{exchange}/{routing_key}`
    RabbitMqTopic {
        /// Exchange name.
        exchange: String,
        /// Routing key.
        routing_key: String,
    },
    /// `rabbitmq://exchange/{exchange}/routing/{routing_key}`
    RabbitMqExchangeRouting {
        /// Exchange name.
        exchange: String,
        /// Routing key.
        routing_key: String,
    },
    /// `{protocol}://topic/{topic}` (default protocol `"kafka"`).
    KafkaTopic {
        /// Scheme / protocol name.
        protocol: String,
        /// Topic name.
        topic: String,
    },
    /// `redis://stream/{db}/{stream_key}` (`stream_key` cannot contain `/`).
    RedisStream {
        /// Non-negative Redis logical database index.
        db: i32,
        /// Single-segment stream key.
        stream_key: String,
    },
    /// `{protocol}://subject/{subject}` (default protocol `"nats"`).
    NatsSubject {
        /// Scheme / protocol name.
        protocol: String,
        /// NATS subject.
        subject: String,
    },
    /// `{protocol}://topic/{topic}` (default protocol `"mqtt"`).
    MqttTopic {
        /// Scheme / protocol name.
        protocol: String,
        /// MQTT hierarchical topic.
        topic: String,
    },
    /// `pubsub://{project}/{topic}` (publish / reply target).
    PubSubTopic {
        /// Pub/Sub project identifier.
        project: String,
        /// Pub/Sub topic identifier.
        topic: String,
    },
    /// `pubsub://{project}/{topic}/{subscription}` (listen-only; refused as a
    /// reply target).
    PubSubSubscription {
        /// Pub/Sub project identifier.
        project: String,
        /// Pub/Sub topic identifier.
        topic: String,
        /// Pub/Sub subscription identifier.
        subscription: String,
    },
    /// `sqs://{queue}` (preserves `.fifo` suffix).
    SqsQueue {
        /// SQS queue name.
        queue: String,
    },
    /// `sns://{topic}` (preserves `.fifo` suffix).
    SnsTopic {
        /// SNS topic name.
        topic: String,
    },
    /// `asb://queue/{escaped_queue}` (stored unescaped, formatted percent-encoded).
    AzureServiceBusQueue {
        /// Unescaped queue name (may contain `/`).
        queue: String,
    },
    /// `asb://topic/{escaped_topic}` (stored unescaped, formatted percent-encoded).
    AzureServiceBusTopic {
        /// Unescaped topic name (may contain `/`).
        topic: String,
    },
    /// `asb://topic/{escaped_topic}/{escaped_subscription}` (listen-only;
    /// refused as a reply target).
    AzureServiceBusSubscription {
        /// Unescaped topic name.
        topic: String,
        /// Unescaped subscription name.
        subscription: String,
    },
    /// `{dialect}://{queue}[/{database}]` for PostgreSQL, MySQL/MariaDB, SQLite.
    SqlQueue {
        /// SQL transport dialect.
        dialect: SqlUriDialect,
        /// Queue name.
        queue: String,
        /// Optional database / schema segment.
        database: Option<String>,
    },
    /// `dbcontrol://{node_id}`
    DbControl {
        /// Control node identifier.
        node_id: String,
    },
}

impl WolverineEndpointUri {
    /// Parses any canonical default-scheme Wolverine V6.62.0 endpoint URI.
    pub fn parse(raw: &str) -> Result<Self, WolverineError> {
        let (scheme, authority, path) = split_uri(raw)?;
        match scheme.as_str() {
            "rabbitmq" => parse_rabbitmq(authority, path),
            "kafka" => parse_kafka(scheme, authority, path),
            "redis" => parse_redis(authority, path),
            "nats" => parse_nats(scheme, authority, path),
            "mqtt" => parse_mqtt(scheme, authority, path),
            "pubsub" => parse_pubsub(authority, path),
            "sqs" => {
                if path.is_some() {
                    return Err(WolverineError::Malformed);
                }
                Ok(Self::SqsQueue {
                    queue: authority.to_owned(),
                })
            }
            "sns" => {
                if path.is_some() {
                    return Err(WolverineError::Malformed);
                }
                Ok(Self::SnsTopic {
                    topic: authority.to_owned(),
                })
            }
            "asb" => parse_asb(authority, path),
            "postgresql" => parse_sql(SqlUriDialect::Postgresql, authority, path),
            "mysql" => parse_sql(SqlUriDialect::Mysql, authority, path),
            "sqlite" => parse_sql(SqlUriDialect::Sqlite, authority, path),
            "dbcontrol" => {
                if path.is_some() {
                    return Err(WolverineError::Malformed);
                }
                Ok(Self::DbControl {
                    node_id: authority.to_owned(),
                })
            }
            _ => Err(WolverineError::Unsupported),
        }
    }

    /// Parses a named custom-protocol URI (for example `{proto}://topic/{t}` or
    /// `{proto}://subject/{s}`).
    pub fn parse_with_custom_scheme(
        raw: &str,
        kind: CustomSchemeKind,
    ) -> Result<Self, WolverineError> {
        let (scheme, authority, path) = split_uri(raw)?;
        match kind {
            CustomSchemeKind::Kafka => parse_kafka(scheme, authority, path),
            CustomSchemeKind::Nats => parse_nats(scheme, authority, path),
            CustomSchemeKind::Mqtt => parse_mqtt(scheme, authority, path),
        }
    }

    /// Returns `true` if this URI may be used as an outgoing reply target.
    ///
    /// Listen-only subscription URIs (`PubSubSubscription`,
    /// `AzureServiceBusSubscription`) always return `false`.
    pub fn is_reply_capable(&self) -> bool {
        !matches!(
            self,
            Self::PubSubSubscription { .. } | Self::AzureServiceBusSubscription { .. }
        )
    }

    /// Returns the canonical lowercase URI scheme.
    pub fn scheme(&self) -> &str {
        match self {
            Self::RabbitMqQueue { .. }
            | Self::RabbitMqExchange { .. }
            | Self::RabbitMqTopic { .. }
            | Self::RabbitMqExchangeRouting { .. } => "rabbitmq",
            Self::KafkaTopic { protocol, .. } => protocol,
            Self::RedisStream { .. } => "redis",
            Self::NatsSubject { protocol, .. } => protocol,
            Self::MqttTopic { protocol, .. } => protocol,
            Self::PubSubTopic { .. } | Self::PubSubSubscription { .. } => "pubsub",
            Self::SqsQueue { .. } => "sqs",
            Self::SnsTopic { .. } => "sns",
            Self::AzureServiceBusQueue { .. }
            | Self::AzureServiceBusTopic { .. }
            | Self::AzureServiceBusSubscription { .. } => "asb",
            Self::SqlQueue { dialect, .. } => dialect.scheme(),
            Self::DbControl { .. } => "dbcontrol",
        }
    }
}

impl fmt::Display for WolverineEndpointUri {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RabbitMqQueue { queue } => write!(f, "rabbitmq://queue/{queue}"),
            Self::RabbitMqExchange { exchange } => write!(f, "rabbitmq://exchange/{exchange}"),
            Self::RabbitMqTopic {
                exchange,
                routing_key,
            } => write!(f, "rabbitmq://topic/{exchange}/{routing_key}"),
            Self::RabbitMqExchangeRouting {
                exchange,
                routing_key,
            } => write!(f, "rabbitmq://exchange/{exchange}/routing/{routing_key}"),
            Self::KafkaTopic { protocol, topic } => write!(f, "{protocol}://topic/{topic}"),
            Self::RedisStream { db, stream_key } => write!(f, "redis://stream/{db}/{stream_key}"),
            Self::NatsSubject { protocol, subject } => {
                write!(f, "{protocol}://subject/{subject}")
            }
            Self::MqttTopic { protocol, topic } => write!(f, "{protocol}://topic/{topic}"),
            Self::PubSubTopic { project, topic } => write!(f, "pubsub://{project}/{topic}"),
            Self::PubSubSubscription {
                project,
                topic,
                subscription,
            } => write!(f, "pubsub://{project}/{topic}/{subscription}"),
            Self::SqsQueue { queue } => write!(f, "sqs://{queue}"),
            Self::SnsTopic { topic } => write!(f, "sns://{topic}"),
            Self::AzureServiceBusQueue { queue } => {
                write!(f, "asb://queue/{}", percent_encode_unreserved(queue))
            }
            Self::AzureServiceBusTopic { topic } => {
                write!(f, "asb://topic/{}", percent_encode_unreserved(topic))
            }
            Self::AzureServiceBusSubscription {
                topic,
                subscription,
            } => write!(
                f,
                "asb://topic/{}/{}",
                percent_encode_unreserved(topic),
                percent_encode_unreserved(subscription)
            ),
            Self::SqlQueue {
                dialect,
                queue,
                database: Some(database),
            } => write!(f, "{}://{queue}/{database}", dialect.scheme()),
            Self::SqlQueue {
                dialect,
                queue,
                database: None,
            } => write!(f, "{}://{queue}", dialect.scheme()),
            Self::DbControl { node_id } => write!(f, "dbcontrol://{node_id}"),
        }
    }
}

/// Bounded prefix rule for [`ReplyUriAllowlist`].
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
#[non_exhaustive]
pub enum ReplyUriPrefix {
    /// Matches `rabbitmq://queue/{q}` where `q` starts with `prefix`.
    RabbitMqQueue {
        /// Non-empty queue name prefix (e.g. `"wolverine.response."`).
        prefix: String,
    },
    /// Matches `{protocol}://subject/{s}` where `s` starts with `prefix`.
    NatsSubject {
        /// Exact URI scheme (e.g. `"nats"`).
        protocol: String,
        /// Non-empty subject prefix (e.g. `"wolverine.response."`).
        prefix: String,
    },
    /// Matches `{protocol}://topic/{t}` where `t` starts with `prefix`.
    MqttTopic {
        /// Exact URI scheme (e.g. `"mqtt"`).
        protocol: String,
        /// Non-empty topic prefix (e.g. `"wolverine/response/"`).
        prefix: String,
    },
    /// Matches `{protocol}://topic/{t}` where `t` starts with `prefix`.
    KafkaTopic {
        /// Exact URI scheme (e.g. `"kafka"`).
        protocol: String,
        /// Non-empty topic prefix.
        prefix: String,
    },
    /// Matches `sqs://{q}` where `q` starts with `prefix`.
    SqsQueue {
        /// Non-empty queue name prefix.
        prefix: String,
    },
    /// Matches `asb://queue/{q}` where unescaped `q` starts with `prefix`.
    AzureServiceBusQueue {
        /// Non-empty queue name prefix.
        prefix: String,
    },
    /// Matches `pubsub://{project}/{topic}` (never 3-segment subscriptions)
    /// inside an exact `project` where `topic` starts with `topic_prefix`.
    PubSubTopic {
        /// Exact Pub/Sub project identifier.
        project: String,
        /// Non-empty topic prefix.
        topic_prefix: String,
    },
    /// Matches `{dialect}://{queue}[/{database}]` for an exact dialect and
    /// database binding where `queue` starts with `queue_prefix`.
    SqlQueue {
        /// Exact SQL dialect.
        dialect: SqlUriDialect,
        /// Exact optional database / schema segment.
        database: Option<String>,
        /// Non-empty queue name prefix.
        queue_prefix: String,
    },
}

impl ReplyUriPrefix {
    fn validate(&self) -> Result<(), WolverineError> {
        match self {
            Self::RabbitMqQueue { prefix }
            | Self::SqsQueue { prefix }
            | Self::AzureServiceBusQueue { prefix } => {
                validate_non_empty_token(prefix, false)?;
            }
            Self::NatsSubject { protocol, prefix }
            | Self::MqttTopic { protocol, prefix }
            | Self::KafkaTopic { protocol, prefix } => {
                validate_scheme(protocol)?;
                validate_non_empty_token(prefix, matches!(self, Self::MqttTopic { .. }))?;
            }
            Self::PubSubTopic {
                project,
                topic_prefix,
            } => {
                validate_non_empty_token(project, false)?;
                validate_non_empty_token(topic_prefix, false)?;
            }
            Self::SqlQueue {
                database,
                queue_prefix,
                ..
            } => {
                if let Some(db) = database {
                    validate_non_empty_token(db, false)?;
                }
                validate_non_empty_token(queue_prefix, false)?;
            }
        }
        Ok(())
    }

    fn matches(&self, uri: &WolverineEndpointUri) -> bool {
        match (self, uri) {
            (Self::RabbitMqQueue { prefix }, WolverineEndpointUri::RabbitMqQueue { queue }) => {
                queue.starts_with(prefix)
            }
            (
                Self::NatsSubject { protocol, prefix },
                WolverineEndpointUri::NatsSubject {
                    protocol: uri_protocol,
                    subject,
                },
            ) => protocol.eq_ignore_ascii_case(uri_protocol) && subject.starts_with(prefix),
            (
                Self::MqttTopic { protocol, prefix },
                WolverineEndpointUri::MqttTopic {
                    protocol: uri_protocol,
                    topic,
                },
            ) => protocol.eq_ignore_ascii_case(uri_protocol) && topic.starts_with(prefix),
            (
                Self::KafkaTopic { protocol, prefix },
                WolverineEndpointUri::KafkaTopic {
                    protocol: uri_protocol,
                    topic,
                },
            ) => protocol.eq_ignore_ascii_case(uri_protocol) && topic.starts_with(prefix),
            (Self::SqsQueue { prefix }, WolverineEndpointUri::SqsQueue { queue }) => {
                queue.starts_with(prefix)
            }
            (
                Self::AzureServiceBusQueue { prefix },
                WolverineEndpointUri::AzureServiceBusQueue { queue },
            ) => queue.starts_with(prefix),
            (
                Self::PubSubTopic {
                    project,
                    topic_prefix,
                },
                WolverineEndpointUri::PubSubTopic {
                    project: uri_project,
                    topic,
                },
            ) => project == uri_project && topic.starts_with(topic_prefix),
            (
                Self::SqlQueue {
                    dialect,
                    database,
                    queue_prefix,
                },
                WolverineEndpointUri::SqlQueue {
                    dialect: uri_dialect,
                    queue,
                    database: uri_database,
                },
            ) => {
                dialect == uri_dialect
                    && database == uri_database
                    && queue.starts_with(queue_prefix)
            }
            _ => false,
        }
    }
}

/// Deny-by-default allowlist gating incoming `reply-uri` headers before any
/// response send.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ReplyUriAllowlist {
    exact: BTreeSet<WolverineEndpointUri>,
    prefixes: BTreeSet<ReplyUriPrefix>,
    temporary_redis: TemporaryRedisDestinations,
}

#[derive(Clone, Default, Eq, PartialEq)]
struct TemporaryRedisDestinations(BTreeSet<WolverineEndpointUri>);

impl std::fmt::Debug for TemporaryRedisDestinations {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("TemporaryRedisDestinations")
            .field(&self.0.len())
            .finish()
    }
}

impl ReplyUriAllowlist {
    /// Creates an empty deny-by-default allowlist.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns `true` when no exact URI or prefix rule is registered.
    pub fn is_empty(&self) -> bool {
        self.exact.is_empty() && self.prefixes.is_empty() && self.temporary_redis.0.is_empty()
    }

    /// Grant an exact invocation-owned Redis URI. Never infer ownership from
    /// a wire header or key prefix, or silently reclassify an application key.
    pub fn allow_temporary_redis(
        &mut self,
        db: i32,
        stream_key: &str,
    ) -> Result<(), WolverineError> {
        let uri = WolverineEndpointUri::RedisStream {
            db,
            stream_key: stream_key.to_owned(),
        };
        if self.exact.contains(&uri)
            || WolverineEndpointUri::parse(&uri.to_string()).as_ref() != Ok(&uri)
        {
            return Err(WolverineError::Configuration);
        }
        self.temporary_redis.0.insert(uri);
        Ok(())
    }

    /// Whether this exact destination requires an active invocation lease.
    pub fn is_temporary_redis(&self, db: i32, stream_key: &str) -> bool {
        self.temporary_redis
            .0
            .contains(&WolverineEndpointUri::RedisStream {
                db,
                stream_key: stream_key.to_owned(),
            })
    }

    /// Adds one exact reply-capable endpoint URI.
    pub fn allow_exact(&mut self, uri: WolverineEndpointUri) -> Result<(), WolverineError> {
        if !uri.is_reply_capable() || self.temporary_redis.0.contains(&uri) {
            return Err(WolverineError::Configuration);
        }
        self.exact.insert(uri);
        Ok(())
    }

    /// Parses and adds one exact reply-capable endpoint URI string.
    pub fn allow_exact_str(&mut self, raw: &str) -> Result<(), WolverineError> {
        let uri = WolverineEndpointUri::parse(raw).map_err(|_| WolverineError::Configuration)?;
        self.allow_exact(uri)
    }

    /// Adds one bounded non-empty prefix rule.
    pub fn allow_prefix(&mut self, prefix: ReplyUriPrefix) -> Result<(), WolverineError> {
        prefix.validate()?;
        self.prefixes.insert(prefix);
        Ok(())
    }

    /// Checks a parsed endpoint URI against this allowlist.
    pub fn validate_uri(&self, uri: &WolverineEndpointUri) -> Result<(), WolverineError> {
        if !uri.is_reply_capable() {
            return Err(WolverineError::UnallowlistedReplyUri);
        }
        if self.exact.contains(uri)
            || self.temporary_redis.0.contains(uri)
            || self.prefixes.iter().any(|rule| rule.matches(uri))
        {
            return Ok(());
        }
        Err(WolverineError::UnallowlistedReplyUri)
    }

    /// Parses and checks a raw `reply-uri` string. Malformed, unsupported,
    /// listen-only, or unlisted URIs all fail with
    /// [`WolverineError::UnallowlistedReplyUri`].
    pub fn validate_str(&self, raw: &str) -> Result<WolverineEndpointUri, WolverineError> {
        let uri =
            WolverineEndpointUri::parse(raw).map_err(|_| WolverineError::UnallowlistedReplyUri)?;
        self.validate_uri(&uri)?;
        Ok(uri)
    }

    /// Parses a named custom-protocol `reply-uri` string and checks it against
    /// this allowlist.
    pub fn validate_custom_str(
        &self,
        raw: &str,
        kind: CustomSchemeKind,
    ) -> Result<WolverineEndpointUri, WolverineError> {
        let uri = WolverineEndpointUri::parse_with_custom_scheme(raw, kind)
            .map_err(|_| WolverineError::UnallowlistedReplyUri)?;
        self.validate_uri(&uri)?;
        Ok(uri)
    }
}

fn split_uri(raw: &str) -> Result<(String, &str, Option<&str>), WolverineError> {
    if raw.is_empty() || raw.len() > MAX_URI_BYTES {
        return Err(WolverineError::Malformed);
    }
    if raw
        .bytes()
        .any(|b| b <= 0x20 || b == 0x7F || matches!(b, b'?' | b'#' | b'\\' | b'@'))
    {
        return Err(WolverineError::Malformed);
    }
    let (scheme_raw, rest) = raw.split_once("://").ok_or(WolverineError::Malformed)?;
    validate_scheme(scheme_raw)?;
    if rest.is_empty() {
        return Err(WolverineError::Malformed);
    }
    let (authority, path) = match rest.split_once('/') {
        Some((auth, p)) => {
            if p.is_empty() {
                return Err(WolverineError::Malformed);
            }
            (auth, Some(p))
        }
        None => (rest, None),
    };
    if authority.is_empty() {
        return Err(WolverineError::Malformed);
    }
    Ok((scheme_raw.to_ascii_lowercase(), authority, path))
}

fn validate_scheme(scheme: &str) -> Result<(), WolverineError> {
    let bytes = scheme.as_bytes();
    if bytes.is_empty()
        || bytes.len() > 64
        || !bytes[0].is_ascii_alphabetic()
        || !bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'.' | b'-'))
    {
        return Err(WolverineError::Malformed);
    }
    Ok(())
}

fn validate_non_empty_token(value: &str, allow_slash: bool) -> Result<(), WolverineError> {
    if value.is_empty()
        || value.len() > MAX_URI_BYTES
        || value
            .bytes()
            .any(|b| b <= 0x20 || b == 0x7F || matches!(b, b'?' | b'#' | b'\\'))
        || (!allow_slash && value.contains('/'))
    {
        return Err(WolverineError::Configuration);
    }
    Ok(())
}

fn split_segments(path: Option<&str>) -> Result<Vec<&str>, WolverineError> {
    let path = path.ok_or(WolverineError::Malformed)?;
    let segments: Vec<&str> = path.split('/').collect();
    if segments.is_empty() || segments.iter().copied().any(str::is_empty) {
        return Err(WolverineError::Malformed);
    }
    Ok(segments)
}

fn parse_rabbitmq(
    authority: &str,
    path: Option<&str>,
) -> Result<WolverineEndpointUri, WolverineError> {
    let segments = split_segments(path)?;
    match authority {
        "queue" if segments.len() == 1 => Ok(WolverineEndpointUri::RabbitMqQueue {
            queue: segments[0].to_owned(),
        }),
        "exchange" if segments.len() == 1 => Ok(WolverineEndpointUri::RabbitMqExchange {
            exchange: segments[0].to_owned(),
        }),
        "exchange" if segments.len() == 3 && segments[1] == "routing" => {
            Ok(WolverineEndpointUri::RabbitMqExchangeRouting {
                exchange: segments[0].to_owned(),
                routing_key: segments[2].to_owned(),
            })
        }
        "topic" if segments.len() == 2 => Ok(WolverineEndpointUri::RabbitMqTopic {
            exchange: segments[0].to_owned(),
            routing_key: segments[1].to_owned(),
        }),
        _ => Err(WolverineError::Malformed),
    }
}

fn parse_kafka(
    protocol: String,
    authority: &str,
    path: Option<&str>,
) -> Result<WolverineEndpointUri, WolverineError> {
    if authority != "topic" {
        return Err(WolverineError::Malformed);
    }
    let segments = split_segments(path)?;
    if segments.len() != 1 {
        return Err(WolverineError::Malformed);
    }
    Ok(WolverineEndpointUri::KafkaTopic {
        protocol,
        topic: segments[0].to_owned(),
    })
}

fn parse_redis(
    authority: &str,
    path: Option<&str>,
) -> Result<WolverineEndpointUri, WolverineError> {
    if authority != "stream" {
        return Err(WolverineError::Malformed);
    }
    let segments = split_segments(path)?;
    // Strictly reject '/' inside stream_key (more than 2 segments).
    if segments.len() != 2 || !segments[0].bytes().all(|b| b.is_ascii_digit()) {
        return Err(WolverineError::Malformed);
    }
    let db = segments[0]
        .parse::<i32>()
        .map_err(|_| WolverineError::Malformed)?;
    Ok(WolverineEndpointUri::RedisStream {
        db,
        stream_key: segments[1].to_owned(),
    })
}

fn parse_nats(
    protocol: String,
    authority: &str,
    path: Option<&str>,
) -> Result<WolverineEndpointUri, WolverineError> {
    if authority != "subject" {
        return Err(WolverineError::Malformed);
    }
    let segments = split_segments(path)?;
    if segments.len() != 1 {
        return Err(WolverineError::Malformed);
    }
    Ok(WolverineEndpointUri::NatsSubject {
        protocol,
        subject: segments[0].to_owned(),
    })
}

fn parse_mqtt(
    protocol: String,
    authority: &str,
    path: Option<&str>,
) -> Result<WolverineEndpointUri, WolverineError> {
    if authority != "topic" {
        return Err(WolverineError::Malformed);
    }
    let segments = split_segments(path)?;
    Ok(WolverineEndpointUri::MqttTopic {
        protocol,
        topic: segments.join("/"),
    })
}

fn parse_pubsub(
    authority: &str,
    path: Option<&str>,
) -> Result<WolverineEndpointUri, WolverineError> {
    let segments = split_segments(path)?;
    match segments.as_slice() {
        [topic] => Ok(WolverineEndpointUri::PubSubTopic {
            project: authority.to_owned(),
            topic: (*topic).to_owned(),
        }),
        [topic, subscription] => Ok(WolverineEndpointUri::PubSubSubscription {
            project: authority.to_owned(),
            topic: (*topic).to_owned(),
            subscription: (*subscription).to_owned(),
        }),
        _ => Err(WolverineError::Malformed),
    }
}

fn parse_asb(authority: &str, path: Option<&str>) -> Result<WolverineEndpointUri, WolverineError> {
    let segments = split_segments(path)?;
    match (authority, segments.as_slice()) {
        ("queue", [queue]) => Ok(WolverineEndpointUri::AzureServiceBusQueue {
            queue: percent_decode_strict(queue)?,
        }),
        ("topic", [topic]) => Ok(WolverineEndpointUri::AzureServiceBusTopic {
            topic: percent_decode_strict(topic)?,
        }),
        ("topic", [topic, subscription]) => Ok(WolverineEndpointUri::AzureServiceBusSubscription {
            topic: percent_decode_strict(topic)?,
            subscription: percent_decode_strict(subscription)?,
        }),
        _ => Err(WolverineError::Malformed),
    }
}

fn parse_sql(
    dialect: SqlUriDialect,
    authority: &str,
    path: Option<&str>,
) -> Result<WolverineEndpointUri, WolverineError> {
    let database = match path {
        None => None,
        Some(_) => {
            let segments = split_segments(path)?;
            if segments.len() != 1 {
                return Err(WolverineError::Malformed);
            }
            Some(segments[0].to_owned())
        }
    };
    Ok(WolverineEndpointUri::SqlQueue {
        dialect,
        queue: authority.to_owned(),
        database,
    })
}

fn percent_encode_unreserved(input: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(byte));
        } else {
            out.push('%');
            out.push(char::from(HEX[usize::from(byte >> 4)]));
            out.push(char::from(HEX[usize::from(byte & 0x0F)]));
        }
    }
    out
}

fn percent_decode_strict(input: &str) -> Result<String, WolverineError> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hi = bytes
                .get(i + 1)
                .copied()
                .and_then(hex_nibble)
                .ok_or(WolverineError::Malformed)?;
            let lo = bytes
                .get(i + 2)
                .copied()
                .and_then(hex_nibble)
                .ok_or(WolverineError::Malformed)?;
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    let decoded = String::from_utf8(out).map_err(|_| WolverineError::Malformed)?;
    if decoded.is_empty() || decoded.bytes().any(|b| b <= 0x1F || b == 0x7F) {
        return Err(WolverineError::Malformed);
    }
    Ok(decoded)
}

fn hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}
