use std::collections::HashMap;

use aws_sdk_sns::Client;
use aws_sdk_sqs::types::QueueAttributeName;
use raddle_sqs::{Queue, Topology as SqsTopology};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{Error, Timing, classify, client_without_retries};

/// Trusted ARN of a preprovisioned or explicitly declared SNS topic.
#[derive(Clone, Eq, PartialEq)]
pub struct Topic {
    arn: String,
    name: String,
}

impl Topic {
    /// Validates an SNS topic ARN, including its account, region and resource name.
    pub fn from_arn(arn: impl Into<String>) -> Result<Self, Error> {
        let arn = arn.into();
        let mut parts = arn.split(':');
        match (
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
            parts.next(),
        ) {
            (
                Some("arn"),
                Some(partition),
                Some("sns"),
                Some(region),
                Some(account),
                Some(name),
                None,
            ) if !partition.is_empty()
                && !region.is_empty()
                && partition.bytes().all(region_character)
                && region.bytes().all(region_character)
                && account.len() == 12
                && account.bytes().all(|byte| byte.is_ascii_digit()) =>
            {
                check_name(name)?;
                Ok(Self {
                    name: name.to_owned(),
                    arn,
                })
            }
            _ => Err(Error::Configuration),
        }
    }

    /// Native topic name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Native SNS topic ARN, for provisioning and explicit subscriptions.
    pub fn arn(&self) -> &str {
        &self.arn
    }

    /// Whether the topic has FIFO publication semantics.
    pub fn is_fifo(&self) -> bool {
        self.name.ends_with(".fifo")
    }
}

impl std::fmt::Debug for Topic {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Topic")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

fn region_character(byte: u8) -> bool {
    byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-'
}

fn check_name(name: &str) -> Result<(), Error> {
    let stem = name.strip_suffix(".fifo").unwrap_or(name);
    if stem.is_empty()
        || name.len() > 256
        || !stem
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Err(Error::Configuration);
    }
    Ok(())
}

/// Topic declaration; service-specific options use native SNS attributes.
pub struct TopicDefinition {
    /// Resolved native topic name, including any application prefix.
    pub name: String,
    /// Native SNS attributes (including content-based deduplication for FIFO).
    pub attributes: HashMap<String, String>,
    /// Application-owned tags.
    pub tags: HashMap<String, String>,
}

impl TopicDefinition {
    /// Validates a configured topic name and uses service defaults.
    pub fn new(name: impl Into<String>) -> Result<Self, Error> {
        let name = name.into();
        check_name(&name)?;
        Ok(Self {
            name,
            attributes: HashMap::new(),
            tags: HashMap::new(),
        })
    }
}

/// Native SQS subscription controls.
#[derive(Clone, Default)]
pub struct SubscriptionOptions {
    /// Deliver the body directly instead of wrapping it in the SNS notification.
    pub raw_message_delivery: bool,
    /// JSON message-attribute filter policy.
    pub filter_policy: Option<serde_json::Map<String, Value>>,
    /// ARN of a dead-letter SQS queue for SNS delivery failures.
    pub dead_letter_target: Option<String>,
    /// Merge a topic-scoped SNS send grant into the queue policy. With `false`,
    /// permission must already be provisioned by the application.
    pub grant_queue_send: bool,
}

/// Observed subscription result. A pending request is not a working subscription.
#[derive(Clone, Eq, PartialEq)]
pub enum Subscription {
    /// The native SNS subscription ARN.
    Confirmed(String),
    /// External confirmation is required; no delivery is implied.
    PendingConfirmation,
}

/// Explicit topic and SQS subscription provisioning.
pub struct Topology {
    client: Client,
    timing: Timing,
}

impl Topology {
    /// Creates an administration handle without contacting the broker.
    pub fn new(client: Client, timing: Timing) -> Self {
        Self {
            client: client_without_retries(&client),
            timing,
        }
    }

    /// Declares an SNS topic, including FIFO creation when the name ends in `.fifo`.
    pub async fn declare(&self, definition: TopicDefinition) -> Result<Topic, Error> {
        let TopicDefinition {
            name,
            mut attributes,
            tags,
        } = definition;
        check_name(&name)?;
        let fifo = name.ends_with(".fifo");
        if let Some(value) = attributes.get("FifoTopic")
            && value != if fifo { "true" } else { "false" }
        {
            return Err(Error::Configuration);
        }
        if fifo {
            attributes.insert("FifoTopic".into(), "true".into());
        }
        let tags = tags
            .into_iter()
            .map(|(key, value)| {
                aws_sdk_sns::types::Tag::builder()
                    .key(key)
                    .value(value)
                    .build()
                    .map_err(|_| Error::Configuration)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let response = tokio::time::timeout(
            self.timing.timeout(),
            self.client
                .create_topic()
                .name(&name)
                .set_attributes(Some(attributes))
                .set_tags((!tags.is_empty()).then_some(tags))
                .send(),
        )
        .await
        .map_err(|_| Error::Uncertain)?
        .map_err(classify)?;
        let topic = observed_topic(response.topic_arn())?;
        if topic.name() != name {
            return Err(Error::Uncertain);
        }
        Ok(topic)
    }

    /// Resolves a preprovisioned topic by case-sensitive name in the client's account and region.
    pub async fn resolve(&self, name: &str) -> Result<Topic, Error> {
        check_name(name)?;
        let limit = tokio::time::Instant::now() + self.timing.timeout();
        let mut token = None;
        loop {
            let response = tokio::time::timeout_at(
                limit,
                self.client
                    .list_topics()
                    .set_next_token(token.clone())
                    .send(),
            )
            .await
            .map_err(|_| Error::Uncertain)?
            .map_err(classify)?;
            for entry in response.topics() {
                if let Some(arn) = entry.topic_arn()
                    && arn.rsplit(':').next() == Some(name)
                {
                    return observed_topic(Some(arn));
                }
            }
            let next = response
                .next_token()
                .filter(|next| !next.is_empty())
                .map(str::to_owned);
            if next.is_none() {
                return Err(Error::Rejected);
            }
            if next == token {
                return Err(Error::Uncertain);
            }
            token = next;
        }
    }

    /// Reads topic attributes for health/diagnostics.
    pub async fn attributes(&self, topic: &Topic) -> Result<HashMap<String, String>, Error> {
        let response = tokio::time::timeout(
            self.timing.timeout(),
            self.client
                .get_topic_attributes()
                .topic_arn(topic.arn())
                .send(),
        )
        .await
        .map_err(|_| Error::Uncertain)?
        .map_err(classify)?;
        Ok(response.attributes().cloned().unwrap_or_default())
    }

    /// Adds or finds an explicit SQS subscription. Queue policy changes are
    /// read-modify-write; coordinate all writers to the same policy externally.
    /// Repeating this operation with the same options is idempotent. SNS can
    /// refuse a second subscription with different attributes for the same endpoint.
    pub async fn subscribe_sqs(
        &self,
        topic: &Topic,
        sqs: &SqsTopology,
        queue: &Queue,
        options: SubscriptionOptions,
    ) -> Result<Subscription, Error> {
        if !topic.is_fifo() && queue.name().is_fifo() {
            return Err(Error::Configuration);
        }
        if options
            .dead_letter_target
            .as_deref()
            .is_some_and(|arn| queue_arn_name(arn).is_none())
        {
            return Err(Error::Configuration);
        }
        let mut names = vec![QueueAttributeName::QueueArn];
        if options.grant_queue_send {
            names.push(QueueAttributeName::Policy);
        }
        let queue_attrs = sqs.attributes(queue, names).await?;
        let queue_arn = queue_attrs
            .get(&QueueAttributeName::QueueArn)
            .filter(|arn| queue_arn_name(arn) == Some(queue.name().as_str()))
            .ok_or(Error::Uncertain)?;
        if options.grant_queue_send {
            let existing = queue_attrs
                .get(&QueueAttributeName::Policy)
                .map(String::as_str);
            if let Some(policy) = add_grant(existing, queue_arn, topic)? {
                sqs.set_attributes(queue, HashMap::from([(QueueAttributeName::Policy, policy)]))
                    .await?;
            }
        }
        let mut attributes = HashMap::from([(
            "RawMessageDelivery".to_owned(),
            options.raw_message_delivery.to_string(),
        )]);
        if let Some(filter) = options.filter_policy {
            attributes.insert("FilterPolicy".into(), Value::Object(filter).to_string());
        }
        if let Some(target) = options.dead_letter_target {
            attributes.insert(
                "RedrivePolicy".into(),
                json!({ "deadLetterTargetArn": target }).to_string(),
            );
        }
        let response = tokio::time::timeout(
            self.timing.timeout(),
            self.client
                .subscribe()
                .topic_arn(topic.arn())
                .protocol("sqs")
                .endpoint(queue_arn)
                .set_attributes(Some(attributes))
                .send(),
        )
        .await
        .map_err(|_| Error::Uncertain)?
        .map_err(classify)?;
        match response.subscription_arn() {
            Some("pending confirmation" | "PendingConfirmation") => {
                Ok(Subscription::PendingConfirmation)
            }
            Some(arn)
                if arn.starts_with(topic.arn())
                    && arn.as_bytes().get(topic.arn().len()) == Some(&b':') =>
            {
                Ok(Subscription::Confirmed(arn.to_owned()))
            }
            _ => Err(Error::Uncertain),
        }
    }

    /// Removes one confirmed subscription. Existing queue grants are left alone.
    pub async fn unsubscribe(&self, subscription: &Subscription) -> Result<(), Error> {
        let Subscription::Confirmed(arn) = subscription else {
            return Err(Error::Configuration);
        };
        tokio::time::timeout(
            self.timing.timeout(),
            self.client.unsubscribe().subscription_arn(arn).send(),
        )
        .await
        .map_err(|_| Error::Uncertain)?
        .map_err(classify)?;
        Ok(())
    }

    /// Deletes the explicitly selected topic and its subscriptions.
    pub async fn delete(&self, topic: &Topic) -> Result<(), Error> {
        tokio::time::timeout(
            self.timing.timeout(),
            self.client.delete_topic().topic_arn(topic.arn()).send(),
        )
        .await
        .map_err(|_| Error::Uncertain)?
        .map_err(classify)?;
        Ok(())
    }
}

fn queue_arn_name(arn: &str) -> Option<&str> {
    let mut parts = arn.split(':');
    match (
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
        parts.next(),
    ) {
        (
            Some("arn"),
            Some(partition),
            Some("sqs"),
            Some(region),
            Some(account),
            Some(name),
            None,
        ) if !partition.is_empty()
            && !region.is_empty()
            && account.len() == 12
            && account.bytes().all(|byte| byte.is_ascii_digit()) =>
        {
            raddle_sqs::QueueName::new(name).ok()?;
            Some(name)
        }
        _ => None,
    }
}

fn observed_topic(value: Option<&str>) -> Result<Topic, Error> {
    Topic::from_arn(value.ok_or(Error::Uncertain)?).map_err(|_| Error::Uncertain)
}

fn add_grant(
    existing: Option<&str>,
    queue_arn: &str,
    topic: &Topic,
) -> Result<Option<String>, Error> {
    let mut policy = match existing.filter(|existing| !existing.is_empty()) {
        Some(existing) => serde_json::from_str(existing).map_err(|_| Error::Configuration)?,
        None => json!({ "Version": "2012-10-17", "Statement": [] }),
    };
    let statements = policy
        .as_object_mut()
        .ok_or(Error::Configuration)?
        .entry("Statement")
        .or_insert_with(|| json!([]));
    if statements.is_object() {
        *statements = Value::Array(vec![std::mem::take(statements)]);
    }
    let statements = statements.as_array_mut().ok_or(Error::Configuration)?;
    let id = Uuid::new_v5(&Uuid::NAMESPACE_OID, topic.arn().as_bytes())
        .simple()
        .to_string();
    let grant = json!({
        "Sid": format!("RaddleSns{id}"),
        "Effect": "Allow",
        "Principal": { "Service": "sns.amazonaws.com" },
        "Action": "sqs:SendMessage",
        "Resource": queue_arn,
        "Condition": { "ArnEquals": { "aws:SourceArn": topic.arn() } },
    });
    if let Some(existing) = statements
        .iter()
        .find(|statement| statement["Sid"] == grant["Sid"])
    {
        return if existing == &grant {
            Ok(None)
        } else {
            Err(Error::Configuration)
        };
    }
    statements.push(grant);
    Ok(Some(policy.to_string()))
}
