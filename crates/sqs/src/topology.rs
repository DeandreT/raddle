use std::collections::HashMap;

use aws_sdk_sqs::Client;
use aws_sdk_sqs::types::QueueAttributeName as Attribute;
use serde_json::json;

use crate::config::{MAX_VISIBILITY, client_without_retries};
use crate::error::classify;
use crate::{Error, Queue, QueueName, Timing};

/// Optional SQS-managed dead-letter redrive. Provision the target first.
#[derive(Clone, Debug)]
pub struct Redrive {
    /// Resolved dead-letter queue ARN, in the same queue class (standard/FIFO).
    pub target_arn: String,
    /// SQS moves an original after this many unsuccessful receives (1–1000).
    pub max_receives: u16,
}

/// Queue declaration. Explicit AWS attributes can set service-specific options.
pub struct QueueDefinition {
    /// Resolved native queue name, including any app/system prefix.
    pub name: QueueName,
    /// Queue attributes such as retention, maximum size, encryption and FIFO deduplication.
    pub attributes: HashMap<Attribute, String>,
    /// Tags for the application/owner.
    pub tags: HashMap<String, String>,
    /// Optional broker-managed dead-letter queue.
    pub redrive: Option<Redrive>,
}

impl QueueDefinition {
    /// Builds a queue declaration with service defaults.
    pub fn new(name: QueueName) -> Self {
        Self {
            name,
            attributes: HashMap::new(),
            tags: HashMap::new(),
            redrive: None,
        }
    }

    /// Configures the documented queue defaults for long polling and visibility.
    pub fn receive_defaults(mut self, wait: u8, visibility: u32) -> Result<Self, Error> {
        if wait > 20 || visibility > MAX_VISIBILITY {
            return Err(Error::Configuration);
        }
        self.attributes
            .insert(Attribute::ReceiveMessageWaitTimeSeconds, wait.to_string());
        self.attributes
            .insert(Attribute::VisibilityTimeout, visibility.to_string());
        Ok(self)
    }
}

/// Explicit SQS administration through a caller-owned AWS client.
pub struct Topology {
    client: Client,
    timing: Timing,
}

/// Approximate queue depth from the broker. An omitted attribute is unknown.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct QueueHealth {
    /// Messages available to receive.
    pub visible: Option<u64>,
    /// Messages currently invisible after a receive.
    pub in_flight: Option<u64>,
    /// Messages delayed by the broker.
    pub delayed: Option<u64>,
}

impl Topology {
    /// Creates an admin handle without performing network operations.
    pub fn new(client: Client, timing: Timing) -> Self {
        Self {
            client: client_without_retries(&client),
            timing,
        }
    }

    /// Looks up a preprovisioned queue in the configured account, or its explicit owner.
    pub async fn resolve(
        &self,
        name: &QueueName,
        owner_account: Option<&str>,
    ) -> Result<Queue, Error> {
        let request = self
            .client
            .get_queue_url()
            .queue_name(name.as_str())
            .set_queue_owner_aws_account_id(owner_account.map(str::to_owned));
        let response = self
            .timing
            .run(request.send())
            .await?
            .map_err(|error| classify(error, false))?;
        resolved(response.queue_url(), name)
    }

    /// Declares a queue idempotently for the same configuration; AWS refuses incompatible settings.
    pub async fn declare(&self, definition: QueueDefinition) -> Result<Queue, Error> {
        let QueueDefinition {
            name,
            mut attributes,
            tags,
            redrive,
        } = definition;
        if let Some(fifo) = attributes.get(&Attribute::FifoQueue)
            && fifo != if name.is_fifo() { "true" } else { "false" }
        {
            return Err(Error::Configuration);
        }
        if name.is_fifo() {
            attributes.insert(Attribute::FifoQueue, "true".into());
        }
        if let Some(redrive) = redrive {
            let target = redrive.target_arn.rsplit(':').next().unwrap_or_default();
            let target_name = QueueName::new(target)?;
            if !valid_queue_arn(&redrive.target_arn)
                || target_name.is_fifo() != name.is_fifo()
                || !(1..=1000).contains(&redrive.max_receives)
                || attributes.contains_key(&Attribute::RedrivePolicy)
            {
                return Err(Error::Configuration);
            }
            attributes.insert(
                Attribute::RedrivePolicy,
                json!({
                    "deadLetterTargetArn": redrive.target_arn,
                    "maxReceiveCount": redrive.max_receives.to_string(),
                })
                .to_string(),
            );
        }
        let request = self
            .client
            .create_queue()
            .queue_name(name.as_str())
            .set_attributes(Some(attributes))
            .set_tags(Some(tags));
        let response = self
            .timing
            .run(request.send())
            .await?
            .map_err(|error| classify(error, false))?;
        resolved(response.queue_url(), &name)
    }

    /// Reads selected native attributes, including queue ARN and approximate depth.
    pub async fn attributes(
        &self,
        queue: &Queue,
        names: Vec<Attribute>,
    ) -> Result<HashMap<Attribute, String>, Error> {
        let response = self
            .timing
            .run(
                self.client
                    .get_queue_attributes()
                    .queue_url(queue.url())
                    .set_attribute_names(Some(names))
                    .send(),
            )
            .await?
            .map_err(|error| classify(error, false))?;
        Ok(response.attributes().cloned().unwrap_or_default())
    }

    /// Probes broker access and approximate depth for this exact queue.
    /// Requires `sqs:GetQueueAttributes`; does not receive or write anything.
    pub async fn health(&self, queue: &Queue) -> Result<QueueHealth, Error> {
        use Attribute::{
            ApproximateNumberOfMessages, ApproximateNumberOfMessagesDelayed,
            ApproximateNumberOfMessagesNotVisible,
        };

        let attributes = self
            .attributes(
                queue,
                vec![
                    ApproximateNumberOfMessages,
                    ApproximateNumberOfMessagesDelayed,
                    ApproximateNumberOfMessagesNotVisible,
                ],
            )
            .await?;
        let count = |name| {
            attributes
                .get(&name)
                .map(|value| value.parse().map_err(|_| Error::Uncertain))
                .transpose()
        };
        Ok(QueueHealth {
            visible: count(ApproximateNumberOfMessages)?,
            in_flight: count(ApproximateNumberOfMessagesNotVisible)?,
            delayed: count(ApproximateNumberOfMessagesDelayed)?,
        })
    }

    /// Applies an explicit application-owned topology change.
    pub async fn set_attributes(
        &self,
        queue: &Queue,
        attributes: HashMap<Attribute, String>,
    ) -> Result<(), Error> {
        self.timing
            .run(
                self.client
                    .set_queue_attributes()
                    .queue_url(queue.url())
                    .set_attributes(Some(attributes))
                    .send(),
            )
            .await?
            .map_err(|error| classify(error, false))?;
        Ok(())
    }

    /// Purges the explicitly selected queue; potentially destructive and asynchronous at AWS.
    pub async fn purge(&self, queue: &Queue) -> Result<(), Error> {
        self.timing
            .run(self.client.purge_queue().queue_url(queue.url()).send())
            .await?
            .map_err(|error| classify(error, false))?;
        Ok(())
    }

    /// Deletes the explicitly selected queue.
    pub async fn delete(&self, queue: &Queue) -> Result<(), Error> {
        self.timing
            .run(self.client.delete_queue().queue_url(queue.url()).send())
            .await?
            .map_err(|error| classify(error, false))?;
        Ok(())
    }
}

fn valid_queue_arn(arn: &str) -> bool {
    let parts: Vec<_> = arn.split(':').collect();
    matches!(parts.as_slice(), ["arn", partition, "sqs", region, account, resource]
        if !partition.is_empty() && !region.is_empty() && account.len() == 12
            && account.bytes().all(|byte| byte.is_ascii_digit()) && !resource.is_empty())
}

fn resolved(value: Option<&str>, name: &QueueName) -> Result<Queue, Error> {
    let queue = Queue::from_url(value.ok_or(Error::Uncertain)?).map_err(|_| Error::Uncertain)?;
    if queue.name() != name {
        return Err(Error::Uncertain);
    }
    Ok(queue)
}
