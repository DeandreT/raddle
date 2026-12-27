use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use aws_sdk_sns::Client;
use aws_sdk_sns::primitives::Blob;
use aws_sdk_sns::types::{MessageAttributeValue, PublishBatchRequestEntry};
use raddle::SubscriptionName;
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, EnvelopeLimits};
use raddle_sqs::project_broker_group;

use crate::{Attribute, Canonical, DeliveryOptions, EnvelopeMapper, Error, Timing, Topic};
use crate::{classify, client_without_retries, service_error};

const MAX_BYTES: usize = 256 * 1024;
const MAX_ENTRIES: usize = 10;

/// A configured publish-only SNS endpoint.
pub struct Route {
    topic: Topic,
    mapper: Option<Arc<dyn EnvelopeMapper>>,
    default_group: Option<String>,
    content_deduplication: bool,
    limits: EnvelopeLimits,
}

impl Route {
    /// Uses a pre-resolved topic and the Raddle canonical JSON codec.
    pub fn new(topic: Topic) -> Self {
        Self {
            topic,
            mapper: None,
            default_group: None,
            content_deduplication: false,
            limits: EnvelopeLimits::default(),
        }
    }

    /// Selects a custom, raw JSON, or CloudEvents mapper.
    pub fn mapper(mut self, mapper: Arc<dyn EnvelopeMapper>) -> Self {
        self.mapper = Some(mapper);
        self
    }

    /// Supplies a group for `Transport::publish` or callers that omit it.
    pub fn default_group(mut self, group: impl Into<String>) -> Self {
        self.default_group = Some(group.into());
        self
    }

    /// Omits the default envelope-ID deduplication key so a FIFO topic with
    /// `ContentBasedDeduplication` hashes the encoded body. An explicit
    /// per-publish deduplication key still takes precedence.
    pub fn broker_content_deduplication(mut self) -> Self {
        self.content_deduplication = true;
        self
    }

    /// Applies local envelope validation before publishing.
    pub fn limits(mut self, limits: EnvelopeLimits) -> Self {
        self.limits = limits;
        self
    }
}

/// An observed SNS acceptance; this does not assert delivery to any subscriber.
#[derive(Debug, Eq, PartialEq)]
pub struct Publication {
    /// Native SNS message identifier.
    pub message_id: String,
    /// SNS ordering sequence when returned by a FIFO topic.
    pub sequence_number: Option<String>,
}

/// Confirmed publisher over explicit topic aliases and a caller-configured client.
pub struct Publisher {
    client: Client,
    routes: BTreeMap<String, Route>,
    timing: Timing,
}

struct Entry {
    message: String,
    attributes: HashMap<String, MessageAttributeValue>,
    group: Option<String>,
    dedup: Option<String>,
    bytes: usize,
}

impl Publisher {
    /// Binds configured aliases without issuing topology requests.
    pub fn new(
        client: Client,
        routes: BTreeMap<String, Route>,
        timing: Timing,
    ) -> Result<Self, Error> {
        if routes.is_empty()
            || routes
                .keys()
                .any(|alias| SubscriptionName::try_new(alias).is_err())
        {
            return Err(Error::Configuration);
        }
        for route in routes.values() {
            if route.content_deduplication && !route.topic.is_fifo() {
                return Err(Error::Configuration);
            }
            DeliveryOptions {
                group: route.default_group.as_deref(),
                ..Default::default()
            }
            .keys(false, uuid::Uuid::nil())
            .map_err(|_| Error::Configuration)?;
        }
        Ok(Self {
            client: client_without_retries(&client),
            routes,
            timing,
        })
    }

    /// Publishes one envelope, with optional group and FIFO deduplication.
    pub async fn publish_with(
        &self,
        alias: &str,
        envelope: &Envelope,
        options: DeliveryOptions<'_>,
    ) -> Result<Publication, Error> {
        let route = self.routes.get(alias).ok_or(Error::Configuration)?;
        let entry = prepare(route, envelope, options)?;
        let request = self
            .client
            .publish()
            .topic_arn(route.topic.arn())
            .message(entry.message)
            .set_message_attributes(Some(entry.attributes))
            .set_message_group_id(entry.group)
            .set_message_deduplication_id(entry.dedup);
        let response = tokio::time::timeout(self.timing.timeout(), request.send())
            .await
            .map_err(|_| Error::Uncertain)?
            .map_err(classify)?;
        publication(response.message_id(), response.sequence_number())
    }

    /// Publishes in native batches bounded by count and total message/attribute bytes.
    /// Results preserve input positions; a failed or unmappable item does not
    /// cause accepted siblings to be replayed.
    pub async fn publish_batch(
        &self,
        alias: &str,
        batch: &[(&Envelope, DeliveryOptions<'_>)],
    ) -> Vec<Result<Publication, Error>> {
        let Some(route) = self.routes.get(alias) else {
            return (0..batch.len())
                .map(|_| Err(Error::Configuration))
                .collect();
        };
        let mut results: Vec<_> = (0..batch.len()).map(|_| Err(Error::Uncertain)).collect();
        let mut chunk = Vec::new();
        let mut bytes = 0;
        for (index, (envelope, options)) in batch.iter().enumerate() {
            match prepare(route, envelope, *options) {
                Ok(entry) => {
                    if !chunk.is_empty()
                        && (chunk.len() == MAX_ENTRIES || bytes + entry.bytes > MAX_BYTES)
                    {
                        self.send_chunk(route, &mut results, std::mem::take(&mut chunk))
                            .await;
                        bytes = 0;
                    }
                    bytes += entry.bytes;
                    chunk.push((index, entry));
                }
                Err(error) => results[index] = Err(error),
            }
        }
        if !chunk.is_empty() {
            self.send_chunk(route, &mut results, chunk).await;
        }
        results
    }

    async fn send_chunk(
        &self,
        route: &Route,
        results: &mut [Result<Publication, Error>],
        chunk: Vec<(usize, Entry)>,
    ) {
        let mut positions = Vec::with_capacity(chunk.len());
        let mut entries = Vec::with_capacity(chunk.len());
        for (index, entry) in chunk {
            let id = index.to_string();
            let native = PublishBatchRequestEntry::builder()
                .id(&id)
                .message(entry.message)
                .set_message_attributes(Some(entry.attributes))
                .set_message_group_id(entry.group)
                .set_message_deduplication_id(entry.dedup)
                .build();
            match native {
                Ok(native) => {
                    positions.push((index, id));
                    entries.push(native);
                }
                Err(_) => results[index] = Err(Error::Mapping),
            }
        }
        if entries.is_empty() {
            return;
        }
        let response = tokio::time::timeout(
            self.timing.timeout(),
            self.client
                .publish_batch()
                .topic_arn(route.topic.arn())
                .set_publish_batch_request_entries(Some(entries))
                .send(),
        )
        .await
        .map_err(|_| Error::Uncertain)
        .and_then(|response| response.map_err(classify));
        for (index, id) in positions {
            results[index] = match &response {
                Err(error) => Err(*error),
                Ok(response) => {
                    let successes = response
                        .successful()
                        .iter()
                        .filter(|entry| entry.id() == Some(id.as_str()));
                    let failures = response.failed().iter().filter(|entry| entry.id() == id);
                    let mut outcomes = successes
                        .map(|entry| publication(entry.message_id(), entry.sequence_number()))
                        .chain(failures.map(|entry| {
                            Err(service_error(
                                entry.code(),
                                if entry.sender_fault() { 400 } else { 500 },
                            ))
                        }));
                    let first = outcomes.next().unwrap_or(Err(Error::Uncertain));
                    if outcomes.next().is_some() {
                        Err(Error::Uncertain)
                    } else {
                        first
                    }
                }
            };
        }
    }
}

fn prepare(
    route: &Route,
    envelope: &Envelope,
    options: DeliveryOptions<'_>,
) -> Result<Entry, Error> {
    if options.delay_seconds != 0 {
        return Err(Error::Rejected);
    }
    if envelope.dispatch().is_some() && route.mapper.is_some() {
        return Err(Error::Rejected);
    }
    let options = DeliveryOptions {
        group: project_broker_group(envelope, options.group)?.or(route.default_group.as_deref()),
        ..options
    };
    let (group, mut dedup) = options.keys(route.topic.is_fifo(), envelope.id())?;
    if route.content_deduplication && options.deduplication.is_none() {
        dedup = None;
    }
    envelope
        .validate(route.limits)
        .map_err(|_| Error::Mapping)?;
    let message = route
        .mapper
        .as_deref()
        .unwrap_or(&Canonical)
        .encode(envelope)?;
    let bytes = message.size()?;
    if bytes > MAX_BYTES {
        return Err(Error::Mapping);
    }
    let attributes = message
        .attributes
        .into_iter()
        .map(|(key, value)| {
            let builder = MessageAttributeValue::builder().data_type(value.data_type());
            let builder = match value {
                Attribute::Text { value, .. } => builder.string_value(value),
                Attribute::Binary { value, .. } => builder.binary_value(Blob::new(value)),
            };
            Ok((key, builder.build().map_err(|_| Error::Mapping)?))
        })
        .collect::<Result<_, _>>()?;
    Ok(Entry {
        message: message.body,
        attributes,
        group,
        dedup,
        bytes,
    })
}

fn publication(id: Option<&str>, sequence: Option<&str>) -> Result<Publication, Error> {
    Ok(Publication {
        message_id: id
            .filter(|id| !id.is_empty())
            .ok_or(Error::Uncertain)?
            .to_owned(),
        sequence_number: sequence.map(str::to_owned),
    })
}

impl Transport for Publisher {
    fn preflight_dispatch(
        &self,
        destination: &str,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        if envelope.dispatch().is_some() {
            let route = self
                .routes
                .get(destination)
                .ok_or(TransportError::Rejected)?;
            prepare(route, envelope, DeliveryOptions::default())?;
        }
        Ok(())
    }

    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        self.publish_with(destination, envelope, DeliveryOptions::default())
            .await?;
        Ok(())
    }
}
