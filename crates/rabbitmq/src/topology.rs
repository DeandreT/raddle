use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

use lapin::Channel;
use lapin::options::{
    ExchangeBindOptions, ExchangeDeclareOptions, QueueBindOptions, QueueDeclareOptions,
};
use lapin::types::{AMQPValue, FieldTable, LongString};

use crate::Error;

/// Supported application-owned exchange routing semantics.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ExchangeKind {
    /// Exact binding-key match.
    Direct,
    /// Every bound queue receives a copy; bindings use an empty key.
    Fanout,
    /// Dot-separated binding patterns with `*` and `#` wildcard segments.
    Topic,
}

/// An explicit named exchange declaration; automatic deletion is disabled.
#[derive(Clone, Debug)]
pub struct Exchange {
    /// Application-owned safe ASCII name; `amq.` is reserved.
    pub name: String,
    /// Broker routing semantics.
    pub kind: ExchangeKind,
    /// Whether the exchange survives a broker restart.
    pub durable: bool,
}

/// An explicit named shared queue; non-exclusive, without automatic deletion.
#[derive(Clone, Debug)]
pub struct Queue {
    /// Application-owned safe ASCII name; `amq.` is reserved.
    pub name: String,
    /// Whether the queue survives a broker restart. Messages must also persist.
    pub durable: bool,
}

/// Binds one declared queue to one declared exchange.
#[derive(Clone, Debug)]
pub struct Binding {
    /// Queue declared in the same topology.
    pub queue: String,
    /// Exchange declared in the same topology.
    pub exchange: String,
    /// Explicit key; empty for fanout, exact for direct, pattern for topic.
    pub routing_key: String,
}

/// Optional explicit broker queue type.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum QueueKind {
    /// Ordinary RabbitMQ classic queue.
    Classic,
    /// Durable RabbitMQ quorum queue.
    Quorum,
    /// Durable RabbitMQ stream queue.
    Stream,
}

/// Configured broker dead-letter exchange and optional replacement key.
#[derive(Clone, Debug)]
pub struct DeadLetter {
    /// Declared or externally owned exchange, or the empty default exchange.
    pub exchange: String,
    /// `None` retains the original routing key.
    pub routing_key: Option<String>,
}

/// Optional settings for one application-owned queue declaration.
#[derive(Clone, Debug, Default)]
pub struct QueueOptions {
    /// Overrides the topology's default queue kind when supplied.
    pub kind: Option<QueueKind>,
    /// Optional broker dead-letter routing. Not supported for streams.
    pub dead_letter: Option<DeadLetter>,
    /// Opt-in quorum redelivery limit. `-1` disables it on RabbitMQ 4.
    pub delivery_limit: Option<i32>,
}

/// Routes a declared source exchange through a declared destination exchange.
#[derive(Clone, Debug)]
pub struct ExchangeBinding {
    /// Exchange that receives the publication first.
    pub source: String,
    /// Exchange that receives a copy when the source binding matches.
    pub destination: String,
    /// Binding key interpreted by the source exchange.
    pub routing_key: String,
}

/// Explicit topology options; the defaults preserve ordinary declarations.
#[derive(Clone, Debug, Default)]
pub struct TopologyOptions {
    /// Queue kind to apply to managed queues without an individual override.
    /// `None` leaves the broker default untouched.
    pub default_queue_kind: Option<QueueKind>,
    /// Options keyed by managed queue name.
    pub queues: HashMap<String, QueueOptions>,
    /// Application-owned exchange-to-exchange bindings.
    pub exchange_bindings: Vec<ExchangeBinding>,
    /// Named operator-owned queues. Setup does not declare or bind them.
    pub external_queues: Vec<String>,
    /// Named operator-owned exchanges. Setup does not declare or bind them.
    pub external_exchanges: Vec<String>,
}

/// Fully validated topology with at most 256 total declarations and bindings.
/// No broker side effects occur during construction. All binding references
/// must point into this topology; implicit/default exchange declarations,
/// server-generated names, arbitrary arguments, and cloud provisioning are absent.
#[derive(Clone, Debug)]
pub struct Topology {
    exchanges: Vec<Exchange>,
    queues: Vec<Queue>,
    bindings: Vec<Binding>,
    options: TopologyOptions,
    single_active: bool,
}

/// One explicitly selected resource from a topology's managed declarations.
#[derive(Clone, Copy)]
pub enum ManagedResource<'a> {
    /// Named managed queue.
    Queue(&'a str),
    /// Named managed exchange.
    Exchange(&'a str),
}

impl Topology {
    pub(crate) fn declares_topic_exchange(&self, name: &str) -> bool {
        self.exchanges
            .iter()
            .any(|exchange| exchange.name == name && exchange.kind == ExchangeKind::Topic)
    }

    pub(crate) fn manages(&self, resource: ManagedResource<'_>) -> bool {
        match resource {
            ManagedResource::Queue(name) => self.queues.iter().any(|queue| queue.name == name),
            ManagedResource::Exchange(name) => {
                self.exchanges.iter().any(|exchange| exchange.name == name)
            }
        }
    }

    /// Validates the entire finite plan before it can reach a broker. Iteration
    /// stops after the first over-limit element, including unbounded iterators.
    pub fn new(
        exchanges: impl IntoIterator<Item = Exchange>,
        queues: impl IntoIterator<Item = Queue>,
        bindings: impl IntoIterator<Item = Binding>,
    ) -> Result<Self, Error> {
        Self::new_with_options(exchanges, queues, bindings, TopologyOptions::default())
    }

    /// Validates managed declarations, bindings and operator-owned references
    /// before any broker I/O. Operator-owned resources receive no declaration
    /// (including passive checks), binding, or deletion from this plan.
    pub fn new_with_options(
        exchanges: impl IntoIterator<Item = Exchange>,
        queues: impl IntoIterator<Item = Queue>,
        bindings: impl IntoIterator<Item = Binding>,
        options: TopologyOptions,
    ) -> Result<Self, Error> {
        let exchanges: Vec<_> = exchanges.into_iter().take(257).collect();
        let queues: Vec<_> = queues.into_iter().take(257).collect();
        let bindings: Vec<_> = bindings.into_iter().take(257).collect();
        let count = exchanges
            .len()
            .saturating_add(queues.len())
            .saturating_add(bindings.len())
            .saturating_add(options.exchange_bindings.len())
            .saturating_add(options.external_queues.len())
            .saturating_add(options.external_exchanges.len());
        if !(1..=256).contains(&count) || options.queues.len() > queues.len() {
            return Err(Error::Invalid("invalid topology declaration count"));
        }
        let mut exchange_names = HashMap::new();
        for exchange in &exchanges {
            validate_name(&exchange.name)?;
            if exchange_names
                .insert(exchange.name.as_str(), exchange.kind)
                .is_some()
            {
                return Err(Error::Invalid("duplicate exchange"));
            }
        }
        let mut queue_names = HashSet::new();
        for queue in &queues {
            validate_name(&queue.name)?;
            if !queue_names.insert(queue.name.as_str()) {
                return Err(Error::Invalid("duplicate queue"));
            }
        }
        let mut external_exchanges = HashSet::new();
        for name in &options.external_exchanges {
            validate_name(name)?;
            if exchange_names.contains_key(name.as_str())
                || !external_exchanges.insert(name.as_str())
            {
                return Err(Error::Invalid("duplicate external exchange"));
            }
        }
        let mut external_queues = HashSet::new();
        for name in &options.external_queues {
            validate_name(name)?;
            if queue_names.contains(name.as_str()) || !external_queues.insert(name.as_str()) {
                return Err(Error::Invalid("duplicate external queue"));
            }
        }
        if options
            .queues
            .keys()
            .any(|name| !queue_names.contains(name.as_str()))
        {
            return Err(Error::Invalid("options require a declared queue"));
        }
        let mut unique_bindings = HashSet::new();
        for binding in &bindings {
            let Some(kind) = exchange_names.get(binding.exchange.as_str()) else {
                return Err(Error::Invalid("binding references undeclared exchange"));
            };
            if !queue_names.contains(binding.queue.as_str()) {
                return Err(Error::Invalid("binding references undeclared queue"));
            }
            if !unique_bindings.insert((&binding.queue, &binding.exchange, &binding.routing_key)) {
                return Err(Error::Invalid("duplicate binding"));
            }
            validate_binding_key(*kind, &binding.routing_key)?;
        }
        let mut exchange_bindings = HashSet::new();
        for binding in &options.exchange_bindings {
            let Some(kind) = exchange_names.get(binding.source.as_str()) else {
                return Err(Error::Invalid(
                    "binding references undeclared source exchange",
                ));
            };
            if !exchange_names.contains_key(binding.destination.as_str())
                || binding.source == binding.destination
            {
                return Err(Error::Invalid("invalid binding destination exchange"));
            }
            if !exchange_bindings.insert((
                &binding.source,
                &binding.destination,
                &binding.routing_key,
            )) {
                return Err(Error::Invalid("duplicate exchange binding"));
            }
            validate_binding_key(*kind, &binding.routing_key)?;
        }
        for queue in &queues {
            let Some(arguments) = options.queues.get(&queue.name) else {
                validate_queue_kind(queue, options.default_queue_kind)?;
                continue;
            };
            let kind = arguments.kind.or(options.default_queue_kind);
            validate_queue_kind(queue, kind)?;
            if let Some(limit) = arguments.delivery_limit
                && (kind != Some(QueueKind::Quorum) || limit < -1)
            {
                return Err(Error::Invalid("invalid quorum queue delivery limit"));
            }
            if let Some(dead) = &arguments.dead_letter {
                if kind == Some(QueueKind::Stream)
                    || !dead.exchange.is_empty()
                        && !exchange_names.contains_key(dead.exchange.as_str())
                        && !external_exchanges.contains(dead.exchange.as_str())
                {
                    return Err(Error::Invalid("invalid dead-letter exchange for queue"));
                }
                if let Some(key) = &dead.routing_key
                    && (key.len() > 255 || key.contains('\0'))
                {
                    return Err(Error::Invalid("invalid dead-letter routing key"));
                }
            }
        }
        Ok(Self {
            exchanges,
            queues,
            bindings,
            options,
            single_active: false,
        })
    }

    pub(crate) fn native_ack_shards(names: &[String]) -> Result<Self, Error> {
        let queues = names.iter().cloned().map(|name| Queue {
            name,
            durable: true,
        });
        let options = TopologyOptions {
            default_queue_kind: Some(QueueKind::Classic),
            ..Default::default()
        };
        let mut topology = Self::new_with_options([], queues, [], options)?;
        topology.single_active = true;
        Ok(topology)
    }

    pub(crate) fn in_prefix(&self, prefix: Option<&str>) -> Result<Cow<'_, Self>, Error> {
        let Some(prefix) = prefix else {
            return Ok(Cow::Borrowed(self));
        };
        let qualify = |name: &str| prefixed_name(prefix, name);
        let mut topology = self.clone();
        for exchange in &mut topology.exchanges {
            exchange.name = qualify(&exchange.name)?;
        }
        for queue in &mut topology.queues {
            queue.name = qualify(&queue.name)?;
        }
        for binding in &mut topology.bindings {
            binding.queue = qualify(&binding.queue)?;
            binding.exchange = qualify(&binding.exchange)?;
        }
        let options = &mut topology.options;
        for binding in &mut options.exchange_bindings {
            binding.source = qualify(&binding.source)?;
            binding.destination = qualify(&binding.destination)?;
        }
        for (name, mut arguments) in std::mem::take(&mut options.queues) {
            if let Some(dead) = &mut arguments.dead_letter {
                if dead.exchange.is_empty() {
                    let key = dead
                        .routing_key
                        .as_mut()
                        .ok_or(Error::Invalid("prefixed default DLX requires a queue name"))?;
                    if !options.external_queues.contains(key) {
                        *key = qualify(key)?;
                    }
                } else if !options.external_exchanges.contains(&dead.exchange) {
                    dead.exchange = qualify(&dead.exchange)?;
                }
            }
            options.queues.insert(qualify(&name)?, arguments);
        }
        // Revalidate physical names, including collisions with literal
        // operator-owned resources, before any broker operation.
        Self::new_with_options(
            topology.exchanges,
            topology.queues,
            topology.bindings,
            topology.options,
        )
        .map(|mut physical| {
            physical.single_active = self.single_active;
            Cow::Owned(physical)
        })
    }

    pub(crate) async fn declare(&self, channel: &Channel) -> Result<(), Error> {
        for exchange in &self.exchanges {
            let kind = match exchange.kind {
                ExchangeKind::Direct => lapin::ExchangeKind::Direct,
                ExchangeKind::Fanout => lapin::ExchangeKind::Fanout,
                ExchangeKind::Topic => lapin::ExchangeKind::Topic,
            };
            channel
                .exchange_declare(
                    exchange.name.clone().into(),
                    kind,
                    ExchangeDeclareOptions {
                        durable: exchange.durable,
                        ..Default::default()
                    },
                    FieldTable::default(),
                )
                .await
                .map_err(|_| Error::Broker)?;
        }
        for queue in &self.queues {
            let mut args = queue_arguments(
                self.options.queues.get(&queue.name),
                self.options.default_queue_kind,
            );
            if self.single_active {
                args.insert("x-single-active-consumer".into(), AMQPValue::Boolean(true));
            }
            channel
                .queue_declare(
                    queue.name.clone().into(),
                    QueueDeclareOptions {
                        durable: queue.durable,
                        ..Default::default()
                    },
                    args,
                )
                .await
                .map_err(|_| Error::Broker)?;
        }
        for binding in &self.options.exchange_bindings {
            channel
                .exchange_bind(
                    binding.destination.clone().into(),
                    binding.source.clone().into(),
                    binding.routing_key.clone().into(),
                    ExchangeBindOptions::default(),
                    FieldTable::default(),
                )
                .await
                .map_err(|_| Error::Broker)?;
        }
        for binding in &self.bindings {
            channel
                .queue_bind(
                    binding.queue.clone().into(),
                    binding.exchange.clone().into(),
                    binding.routing_key.clone().into(),
                    QueueBindOptions::default(),
                    FieldTable::default(),
                )
                .await
                .map_err(|_| Error::Broker)?;
        }
        Ok(())
    }
}

fn validate_queue_kind(queue: &Queue, kind: Option<QueueKind>) -> Result<(), Error> {
    if matches!(kind, Some(QueueKind::Quorum | QueueKind::Stream)) && !queue.durable {
        return Err(Error::Invalid("quorum queues and streams must be durable"));
    }
    Ok(())
}

fn queue_arguments(options: Option<&QueueOptions>, default: Option<QueueKind>) -> FieldTable {
    let mut args = FieldTable::default();
    if let Some(kind) = options.and_then(|options| options.kind).or(default) {
        let name = match kind {
            QueueKind::Classic => "classic",
            QueueKind::Quorum => "quorum",
            QueueKind::Stream => "stream",
        };
        args.insert(
            "x-queue-type".into(),
            AMQPValue::LongString(LongString::from(name)),
        );
    }
    if let Some(limit) = options.and_then(|options| options.delivery_limit) {
        args.insert("x-delivery-limit".into(), AMQPValue::LongInt(limit));
    }
    if let Some(dead) = options.and_then(|options| options.dead_letter.as_ref()) {
        args.insert(
            "x-dead-letter-exchange".into(),
            AMQPValue::LongString(LongString::from(dead.exchange.as_str())),
        );
        if let Some(key) = &dead.routing_key {
            args.insert(
                "x-dead-letter-routing-key".into(),
                AMQPValue::LongString(LongString::from(key.as_str())),
            );
        }
    }
    args
}

fn validate_binding_key(kind: ExchangeKind, key: &str) -> Result<(), Error> {
    if key.len() > 255
        || !key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-*#".contains(&b))
        || kind == ExchangeKind::Fanout && !key.is_empty()
        || kind != ExchangeKind::Topic && key.contains(['*', '#'])
        || kind == ExchangeKind::Topic
            && (key.is_empty()
                || key.split('.').any(|part| {
                    part.is_empty() || (part.contains(['*', '#']) && part != "*" && part != "#")
                }))
    {
        return Err(Error::Invalid("invalid binding key"));
    }
    Ok(())
}

pub(crate) fn concrete_topic(key: &str) -> bool {
    !key.contains(['*', '#']) && validate_binding_key(ExchangeKind::Topic, key).is_ok()
}

pub(crate) fn validate_name(name: &str) -> Result<(), Error> {
    if name.is_empty()
        || name.len() > 255
        || name.starts_with("amq.")
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    {
        return Err(Error::Invalid("invalid topology name"));
    }
    Ok(())
}

pub(crate) fn prefixed_name(prefix: &str, name: &str) -> Result<String, Error> {
    validate_name(name)?;
    let physical = format!("{prefix}-{name}");
    validate_name(&physical)?;
    Ok(physical)
}
