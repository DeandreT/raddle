use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use aws_sdk_sqs::Client;
use aws_sdk_sqs::types::{MessageAttributeValue, SendMessageBatchRequestEntry};
use raddle::SubscriptionName;
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, EnvelopeLimits};
use uuid::Uuid;

use crate::config::{NATIVE_BATCH, client_without_retries, project_broker_group};
use crate::error::{classify, entry_error};
use crate::{Canonical, DeliveryOptions, EnvelopeMapper, Error, Queue, Timing, fragments};

const BATCH_BYTES: usize = 240 * 1024;
const MESSAGE_BYTES: usize = 256 * 1024;

/// SQS endpoint configuration. Aliases are configured separately from native URLs.
pub struct Route {
    queue: Queue,
    mapper: Option<Arc<dyn EnvelopeMapper>>,
    limits: EnvelopeLimits,
    default_group: Option<String>,
    content_deduplication: bool,
    fair_groups: bool,
    fragment: bool,
}

impl Route {
    /// Uses the canonical Raddle envelope and no implicit queue provisioning.
    pub fn new(queue: Queue) -> Self {
        Self {
            queue,
            mapper: None,
            limits: EnvelopeLimits::default(),
            default_group: None,
            content_deduplication: false,
            fair_groups: false,
            fragment: false,
        }
    }

    /// Selects a custom, raw JSON or CloudEvents mapper.
    pub fn mapper(mut self, mapper: Arc<dyn EnvelopeMapper>) -> Self {
        self.mapper = Some(mapper);
        self
    }

    /// Applies local validation before encoding.
    pub fn limits(mut self, limits: EnvelopeLimits) -> Self {
        self.limits = limits;
        self
    }

    /// Supplies a group for `Transport::publish` or callers that omit it.
    pub fn default_group(mut self, group: impl Into<String>) -> Self {
        self.default_group = Some(group.into());
        self
    }

    /// Omits the default envelope-ID deduplication key so a FIFO queue with
    /// `ContentBasedDeduplication` hashes the encoded body. An explicit
    /// per-send deduplication key still takes precedence.
    pub fn broker_content_deduplication(mut self) -> Self {
        self.content_deduplication = true;
        self
    }

    /// Opts standard queues into fair-queue grouping; this provides no ordering.
    pub fn fair_groups(mut self) -> Self {
        self.fair_groups = true;
        self
    }

    /// Opts into native Raddle fragmentation on a route with one reassembly owner.
    pub fn fragment_oversized(mut self) -> Self {
        self.fragment = true;
        self
    }
}

/// Broker acceptance of every SQS message representing one logical publication.
#[derive(Debug, Eq, PartialEq)]
pub struct Publication {
    /// Native message IDs in send order; several IDs denote a fragmented body.
    pub message_ids: Vec<String>,
}

/// Confirmed SQS publisher using a caller-configured AWS SDK client.
pub struct Publisher {
    client: Client,
    routes: BTreeMap<String, Route>,
    timing: Timing,
}

struct Entry {
    body: String,
    attributes: HashMap<String, MessageAttributeValue>,
    group: Option<String>,
    dedup: Option<String>,
    delay: Option<i32>,
    size: usize,
}

impl Publisher {
    #[cfg(feature = "assigned-shards")]
    fn prepare_shard(&self, alias: &str, envelope: &Envelope) -> Result<(&Route, Entry), Error> {
        let route = self.routes.get(alias).ok_or(Error::Configuration)?;
        if route.queue.name().is_fifo() {
            return Err(Error::Configuration);
        }
        let message = Canonical.encode(envelope)?;
        let size = message.size()?;
        if size > MESSAGE_BYTES || message.body.len() > MESSAGE_BYTES - 4096 {
            return Err(Error::Mapping);
        }
        let entry = Entry {
            attributes: message.sqs_attributes()?,
            body: message.body,
            group: None,
            dedup: None,
            delay: None,
            size,
        };
        Ok((route, entry))
    }

    #[cfg(feature = "assigned-shards")]
    pub(crate) fn preflight_shard(&self, alias: &str, envelope: &Envelope) -> Result<(), Error> {
        self.prepare_shard(alias, envelope).map(|_| ())
    }

    #[cfg(feature = "assigned-shards")]
    pub(crate) async fn send_shard(&self, alias: &str, envelope: &Envelope) -> Result<(), Error> {
        let (route, entry) = self.prepare_shard(alias, envelope)?;
        self.send(route, entry).await.map(|_| ())
    }

    /// Binds explicit aliases to queues on this client without creating resources.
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
            if route.fragment && route.queue.name().is_fifo() {
                return Err(Error::Configuration);
            }
            if route.content_deduplication && !route.queue.name().is_fifo() {
                return Err(Error::Configuration);
            }
            DeliveryOptions {
                group: route.default_group.as_deref(),
                ..Default::default()
            }
            .keys(false, Uuid::nil())
            .map_err(|_| Error::Configuration)?;
        }
        Ok(Self {
            client: client_without_retries(&client),
            routes,
            timing,
        })
    }

    /// Sends one envelope and waits for native acceptance; cancellation may leave an accepted send.
    pub async fn publish_with(
        &self,
        alias: &str,
        envelope: &Envelope,
        options: DeliveryOptions<'_>,
    ) -> Result<Publication, Error> {
        let route = self.routes.get(alias).ok_or(Error::Configuration)?;
        let entries = prepare(route, envelope, options)?;
        let mut outcomes = Vec::with_capacity(entries.len());
        for entry in entries {
            let result = self.send(route, entry).await;
            outcomes.push(result);
            if result_is_error(&outcomes) {
                break;
            }
        }
        combine(outcomes)
    }

    async fn send(&self, route: &Route, entry: Entry) -> Result<String, Error> {
        let request = self
            .client
            .send_message()
            .queue_url(route.queue.url())
            .message_body(entry.body)
            .set_message_attributes(Some(entry.attributes))
            .set_message_group_id(entry.group)
            .set_message_deduplication_id(entry.dedup)
            .set_delay_seconds(entry.delay);
        let response = self
            .timing
            .run(request.send())
            .await?
            .map_err(|error| classify(error, false))?;
        message_id(response.message_id())
    }

    /// Sends native batches of up to ten entries within the endpoint byte budget.
    /// Results match the input positions, including local mapping failures.
    /// Retry only the refused/uncertain items as appropriate; successful siblings
    /// are never retried here. For FIFO, a partial acceptance may leave successors
    /// already queued; use single sends if unsent predecessors must block them.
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
        let mut outcomes = vec![Vec::new(); batch.len()];
        let mut chunk = Vec::new();
        let mut bytes = 0;
        for (position, (envelope, options)) in batch.iter().enumerate() {
            match prepare(route, envelope, *options) {
                Ok(entries) => {
                    for entry in entries {
                        if !chunk.is_empty()
                            && (chunk.len() == NATIVE_BATCH || bytes + entry.size > BATCH_BYTES)
                        {
                            self.send_chunk(route, &mut outcomes, std::mem::take(&mut chunk))
                                .await;
                            bytes = 0;
                        }
                        bytes += entry.size;
                        chunk.push((position, entry));
                    }
                }
                Err(error) => outcomes[position].push(Err(error)),
            }
        }
        if !chunk.is_empty() {
            self.send_chunk(route, &mut outcomes, chunk).await;
        }
        outcomes.into_iter().map(combine).collect()
    }

    async fn send_chunk(
        &self,
        route: &Route,
        outcomes: &mut [Vec<Result<String, Error>>],
        chunk: Vec<(usize, Entry)>,
    ) {
        let mut positions = Vec::with_capacity(chunk.len());
        let mut entries = Vec::with_capacity(chunk.len());
        for (index, (position, entry)) in chunk.into_iter().enumerate() {
            let native = SendMessageBatchRequestEntry::builder()
                .id(index.to_string())
                .message_body(entry.body)
                .set_message_attributes(Some(entry.attributes))
                .set_message_group_id(entry.group)
                .set_message_deduplication_id(entry.dedup)
                .set_delay_seconds(entry.delay)
                .build();
            match native {
                Ok(native) => {
                    positions.push((index, position));
                    entries.push(native);
                }
                Err(_) => outcomes[position].push(Err(Error::Mapping)),
            }
        }
        if entries.is_empty() {
            return;
        }
        let response = self
            .timing
            .run(
                self.client
                    .send_message_batch()
                    .queue_url(route.queue.url())
                    .set_entries(Some(entries))
                    .send(),
            )
            .await
            .and_then(|response| response.map_err(|error| classify(error, false)));
        for (index, position) in positions {
            let id = index.to_string();
            let result = match &response {
                Ok(response) => {
                    let success = response
                        .successful()
                        .iter()
                        .filter(|entry| entry.id() == id);
                    let failure = response.failed().iter().filter(|entry| entry.id() == id);
                    one_outcome(
                        success.map(|entry| message_id(Some(entry.message_id()))),
                        failure.map(|entry| {
                            Err(entry_error(entry.code(), entry.sender_fault(), false))
                        }),
                    )
                }
                Err(error) => Err(*error),
            };
            outcomes[position].push(result);
        }
    }
}

fn result_is_error(outcomes: &[Result<String, Error>]) -> bool {
    matches!(outcomes.last(), Some(Err(_)))
}

pub(crate) fn one_outcome<T>(
    successes: impl Iterator<Item = Result<T, Error>>,
    failures: impl Iterator<Item = Result<T, Error>>,
) -> Result<T, Error> {
    let mut results = successes.chain(failures);
    let first = results.next().unwrap_or(Err(Error::Uncertain));
    if results.next().is_some() {
        Err(Error::Uncertain)
    } else {
        first
    }
}

fn message_id(id: Option<&str>) -> Result<String, Error> {
    id.filter(|id| !id.is_empty())
        .map(str::to_owned)
        .ok_or(Error::Uncertain)
}

fn combine(outcomes: Vec<Result<String, Error>>) -> Result<Publication, Error> {
    let mut message_ids = Vec::with_capacity(outcomes.len());
    let mut error = None;
    for outcome in outcomes {
        match outcome {
            Ok(id) => message_ids.push(id),
            Err(next) => {
                error = Some(
                    error
                        .filter(|previous| *previous == next)
                        .unwrap_or_else(|| {
                            if error.is_none() {
                                next
                            } else {
                                Error::Uncertain
                            }
                        }),
                )
            }
        }
    }
    match error {
        Some(error) if message_ids.is_empty() => Err(error),
        Some(_) => Err(Error::Uncertain),
        None if message_ids.is_empty() => Err(Error::Uncertain),
        None => Ok(Publication { message_ids }),
    }
}

fn prepare(
    route: &Route,
    envelope: &Envelope,
    options: DeliveryOptions<'_>,
) -> Result<Vec<Entry>, Error> {
    let fifo = route.queue.name().is_fifo();
    if options.delay_seconds > 900 || (fifo && options.delay_seconds != 0) {
        return Err(Error::Rejected);
    }
    if envelope.dispatch().is_some() && (route.mapper.is_some() || !(fifo || route.fair_groups)) {
        return Err(Error::Rejected);
    }
    let group = project_broker_group(envelope, options.group)?.or(route.default_group.as_deref());
    envelope
        .validate(route.limits)
        .map_err(|_| Error::Mapping)?;
    let message = route
        .mapper
        .as_deref()
        .unwrap_or(&Canonical)
        .encode(envelope)?;
    let size = message.size()?;
    let oversized = size > MESSAGE_BYTES || message.body.len() > MESSAGE_BYTES - 4096;
    let fallback_group = (oversized && route.fragment).then(|| format!("raddle-{}", envelope.id()));
    let options = DeliveryOptions {
        group: if fifo || route.fair_groups {
            group.or(fallback_group.as_deref())
        } else {
            None
        },
        ..options
    };
    let (group, mut dedup) = options.keys(fifo, envelope.id())?;
    if route.content_deduplication && options.deduplication.is_none() {
        dedup = None;
    }
    let delay = (options.delay_seconds != 0).then_some(i32::from(options.delay_seconds));
    let messages = if oversized && route.fragment {
        fragments::split(message, envelope.id(), MESSAGE_BYTES)?
    } else if oversized || (route.fragment && fragments::has_header(&message)) {
        return Err(Error::Mapping);
    } else {
        vec![message]
    };
    let fragmented = messages.len() > 1;
    messages
        .into_iter()
        .enumerate()
        .map(|(index, message)| {
            let size = message.size()?;
            let attributes = message.sqs_attributes()?;
            let dedup = dedup.as_ref().map(|dedup| {
                if fragmented {
                    let id = Uuid::new_v5(&Uuid::NAMESPACE_OID, dedup.as_bytes());
                    format!("{id}-{index}")
                } else {
                    dedup.clone()
                }
            });
            Ok(Entry {
                body: message.body,
                attributes,
                group: group.clone(),
                dedup,
                delay,
                size,
            })
        })
        .collect()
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

#[cfg(test)]
mod tests {
    use super::one_outcome;
    use crate::Error;

    #[test]
    fn outcomes_require_exactly_one_observation_per_entry() {
        assert_eq!(one_outcome([Ok(7)].into_iter(), [].into_iter()), Ok(7));
        assert_eq!(
            one_outcome::<u32>([].into_iter(), [].into_iter()),
            Err(Error::Uncertain)
        );
        assert_eq!(
            one_outcome([Ok(7)].into_iter(), [Err(Error::Rejected)].into_iter()),
            Err(Error::Uncertain)
        );
        assert_eq!(
            one_outcome::<u32>([].into_iter(), [Err(Error::Rejected)].into_iter()),
            Err(Error::Rejected)
        );
    }
}
