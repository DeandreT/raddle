use std::time::Duration;

use rdkafka::config::ClientConfig;
use uuid::Uuid;

use crate::{ClientSettings, Error, Topic};

/// Membership protocols have distinct broker and client prerequisites.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Membership {
    /// Traditional eager assignment, compatible with older Kafka groups.
    Classic,
    /// Classic group protocol with cooperative-sticky partition movement.
    Cooperative,
    /// Kafka 4 consumer group protocol (KIP-848), not just cooperative rebalance.
    Consumer,
}

/// One credential-free final-resolution diagnostic per removed option.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum ConfigurationWarning {
    /// KIP-848 delegates this classic-only option to the broker instead.
    RemovedClassicSetting(&'static str),
}

/// Final native configuration and the warnings that its caller should report.
/// Native configuration is deliberately not formatted: it may hold credentials.
pub struct ResolvedConsumerConfig {
    pub(crate) native: ClientConfig,
    pub(crate) warnings: Vec<ConfigurationWarning>,
}

impl ResolvedConsumerConfig {
    /// Final client settings, without opening a native connection.
    pub fn native(&self) -> &ClientConfig {
        &self.native
    }

    /// One warning for each explicitly configured classic-only option removed.
    pub fn warnings(&self) -> &[ConfigurationWarning] {
        &self.warnings
    }
}

/// Offset custody strategies never enable automatic storing of fetched records.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CommitStrategy {
    /// Store only a safe custody watermark; the native auto-committer flushes it.
    StoreThenAutoFlush(Duration),
    /// Confirm each newly completed safe prefix synchronously with the broker.
    PerMessage,
    /// Commit after a bounded number of new completions since a successful flush.
    /// Retained completed records do not count again. A full admission
    /// window must also flush so an oversized batch cannot deadlock progress.
    BatchCount(u16),
    /// Flush safe completed prefixes periodically, without waiting for new input.
    Interval(Duration),
}

/// Explicit configured group and topic subscriptions; wire headers cannot select
/// a group, membership protocol, tenant client or native bootstrap destination.
pub struct ConsumerSettings {
    pub(crate) group: String,
    pub(crate) topics: Vec<Topic>,
    pub(crate) membership: Membership,
    pub(crate) instance: Option<String>,
    pub(crate) strategy: CommitStrategy,
    pub(crate) from_beginning: bool,
    pub(crate) tail_service: Option<String>,
}

impl ClientSettings {
    /// Builds an endpoint-local settings pair for `Receiver::connect`. An omitted
    /// group or membership inherits the transport's native options. The endpoint
    /// can override either without modifying the transport or sibling listeners.
    /// Static identity and assignor conflicts are still checked by `ConsumerSettings::resolve`.
    /// No client is created and no instance identifier is discovered.
    pub fn consumer_endpoint(
        &self,
        group: Option<&str>,
        topics: Vec<Topic>,
        membership: Option<Membership>,
        instance: Option<String>,
        strategy: CommitStrategy,
    ) -> Result<(Self, ConsumerSettings), Error> {
        let group = group
            .or_else(|| self.native.get("group.id"))
            .ok_or(Error::Configuration)?;
        let membership = match membership {
            Some(explicit) => explicit,
            None => match self.native.get("group.protocol") {
                Some("consumer") => Membership::Consumer,
                None | Some("classic") => match self.native.get("partition.assignment.strategy") {
                    Some("cooperative-sticky") => Membership::Cooperative,
                    _ => Membership::Classic,
                },
                _ => return Err(Error::Configuration),
            },
        };
        let subscription =
            ConsumerSettings::try_new(group, topics, membership, instance, strategy)?;
        // Only these two transport defaults are superseded. The ordinary resolver
        // installs their final values and validates the remaining native settings.
        let mut native = self.native.clone();
        native.remove("group.id");
        native.remove("group.protocol");
        Ok((
            Self {
                native,
                limits: self.limits,
            },
            subscription,
        ))
    }
}

impl ConsumerSettings {
    /// Declares one group with explicit subscription and custody behavior.
    pub fn try_new(
        group: impl Into<String>,
        topics: Vec<Topic>,
        membership: Membership,
        instance: Option<String>,
        strategy: CommitStrategy,
    ) -> Result<Self, Error> {
        let group = group.into();
        if !identifier(&group)
            || topics.is_empty()
            || topics.len() > 256
            || instance.as_deref().is_some_and(|value| !identifier(value))
        {
            return Err(Error::Configuration);
        }
        let mut names: Vec<_> = topics.iter().map(Topic::as_str).collect();
        names.sort_unstable();
        if names.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(Error::Configuration);
        }
        match strategy {
            CommitStrategy::BatchCount(0) => return Err(Error::Configuration),
            CommitStrategy::Interval(value) | CommitStrategy::StoreThenAutoFlush(value)
                if !(Duration::from_millis(10)..=Duration::from_secs(300)).contains(&value) =>
            {
                return Err(Error::Configuration);
            }
            _ => {}
        }
        Ok(Self {
            group,
            topics,
            membership,
            instance,
            strategy,
            from_beginning: false,
            tail_service: None,
        })
    }

    /// Starts a live broadcast subscription with a fresh group for this listener.
    /// Construct settings inside each service attempt so a restart starts at the
    /// latest offset rather than resuming a previous group's progress.
    ///
    /// The service name supplies the group prefix. The consumer stores completed
    /// custody locally and Kafka auto-commits the safe position to this ephemeral
    /// group. This mode is for live delivery, without backlog catch-up.
    pub fn tail_from_latest(
        service_name: &str,
        topic: Topic,
        membership: Membership,
    ) -> Result<Self, Error> {
        if !identifier(service_name) {
            return Err(Error::Configuration);
        }
        let suffix = format!("-hot-tail-{}", Uuid::new_v4().simple());
        let prefix = &service_name[..service_name.floor_char_boundary(249 - suffix.len())];
        let mut subscription = Self::try_new(
            format!("{prefix}{suffix}"),
            vec![topic],
            membership,
            None,
            CommitStrategy::StoreThenAutoFlush(Duration::from_secs(5)),
        )?;
        subscription.tail_service = Some(service_name.to_owned());
        Ok(subscription)
    }

    /// Selects the missing-offset fallback only. Existing group offsets are never
    /// reset by this setting; independent replay uses a separately owned group.
    /// This is incompatible with a live-tail subscription.
    pub fn from_beginning(mut self) -> Self {
        self.from_beginning = true;
        self
    }

    /// Builds the exact provider settings without connecting or starting tasks.
    /// Use resolve to also retain KIP-848 normalization warnings.
    pub fn native_config(&self, settings: &ClientSettings) -> Result<ClientConfig, Error> {
        Ok(self.resolve(settings)?.native)
    }

    /// Resolves explicit membership, preserving static identity and unrelated
    /// native options. KIP-848 removes incompatible classic settings with one
    /// typed warning per removal; contradictory explicit protocols still fail.
    pub fn resolve(&self, settings: &ClientSettings) -> Result<ResolvedConsumerConfig, Error> {
        let mut native = settings.native.clone();
        let mut warnings = Vec::new();
        if self.tail_service.is_some() {
            if self.from_beginning {
                return Err(Error::Configuration);
            }
            native.remove("group.id");
            native.remove("group.instance.id");
        }
        let expected = if self.membership == Membership::Consumer {
            "consumer"
        } else {
            "classic"
        };
        if native
            .get("group.protocol")
            .is_some_and(|value| value != expected)
            || native
                .get("group.id")
                .is_some_and(|value| value != self.group)
            || native.get("group.instance.id").is_some_and(|value| {
                !identifier(value)
                    || self
                        .instance
                        .as_deref()
                        .is_some_and(|instance| value != instance)
            })
        {
            return Err(Error::Configuration);
        }
        if self.membership == Membership::Consumer {
            for unsupported in [
                "partition.assignment.strategy",
                "session.timeout.ms",
                "heartbeat.interval.ms",
                "group.protocol.type",
            ] {
                if native.get(unsupported).is_some() {
                    native.remove(unsupported);
                    warnings.push(ConfigurationWarning::RemovedClassicSetting(unsupported));
                }
            }
        } else if native.get("group.remote.assignor").is_some() {
            return Err(Error::Configuration);
        }
        let assignor = match self.membership {
            Membership::Classic => Some("range"),
            Membership::Cooperative => Some("cooperative-sticky"),
            Membership::Consumer => None,
        };
        if let Some(assignor) = assignor {
            if native
                .get("partition.assignment.strategy")
                .is_some_and(|value| value != assignor)
            {
                return Err(Error::Configuration);
            }
            native.set("partition.assignment.strategy", assignor);
        }
        // librdkafka accepts both names for one topic setting. Never let
        // ClientConfig iteration order choose the subscription's start point.
        native.remove("topic.auto.offset.reset");
        native
            .set("group.protocol", expected)
            .set("group.id", &self.group)
            .set("enable.auto.offset.store", "false")
            .set(
                "auto.offset.reset",
                if self.from_beginning {
                    "earliest"
                } else {
                    "latest"
                },
            );
        if let Some(instance) = &self.instance {
            native.set("group.instance.id", instance);
        }
        match self.strategy {
            CommitStrategy::StoreThenAutoFlush(interval) => {
                native
                    .set("enable.auto.commit", "true")
                    .set("auto.commit.interval.ms", interval.as_millis().to_string());
            }
            _ => {
                native.set("enable.auto.commit", "false");
            }
        }
        configure_fetch(&mut native, settings);
        Ok(ResolvedConsumerConfig { native, warnings })
    }

    /// Configured subscription; no application-message metadata is inspected.
    pub fn topics(&self) -> &[Topic] {
        &self.topics
    }
}

pub(crate) fn identifier(value: &str) -> bool {
    !value.is_empty() && value.len() <= 249 && !value.chars().any(char::is_control)
}

pub(crate) fn configure_fetch(native: &mut ClientConfig, settings: &ClientSettings) {
    // Match the live listener's default and preserve explicit isolation settings.
    if native.get("isolation.level").is_none() {
        native.set("isolation.level", "read_uncommitted");
    }
    native
        .set(
            "fetch.max.bytes",
            (settings.limits.max_record_bytes + 4096).to_string(),
        )
        .set(
            "fetch.message.max.bytes",
            settings.limits.max_record_bytes.max(1024).to_string(),
        )
        .set(
            "queued.max.messages.kbytes",
            ((settings.limits.max_record_bytes * settings.limits.max_pending) / 1024)
                .max(1)
                .to_string(),
        );
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::{CommitStrategy, ConfigurationWarning, ConsumerSettings, Membership};
    use crate::{ClientSettings, Limits, Topic};
    use rdkafka::client::ClientContext;
    use rdkafka::config::ClientConfig;
    use rdkafka::config::RDKafkaLogLevel;
    use rdkafka::consumer::{BaseConsumer, ConsumerContext};
    use rdkafka::error::KafkaError;
    use std::time::Duration;

    struct ConstructionContext;
    impl ClientContext for ConstructionContext {
        fn log(&self, _: RDKafkaLogLevel, _: &str, _: &str) {}
        fn error(&self, _: KafkaError, _: &str) {}
    }
    impl ConsumerContext for ConstructionContext {}

    #[test]
    fn constructed_options_pass_native_cross_property_validation_without_network() {
        for membership in [
            Membership::Classic,
            Membership::Cooperative,
            Membership::Consumer,
        ] {
            let settings = client(|_| {});
            let mut native = subscription(membership).native_config(&settings).unwrap();
            // Configuration construction must not contact a developer's broker.
            // Retain all cross-property options but remove every bootstrap route.
            native.set("bootstrap.servers", "");
            let consumer: BaseConsumer<ConstructionContext> =
                native.create_with_context(ConstructionContext).unwrap();
            drop(consumer);
        }
    }

    fn client(configure: impl FnOnce(&mut ClientConfig)) -> ClientSettings {
        let mut native = ClientConfig::new();
        native
            .set("bootstrap.servers", "127.0.0.1:9092")
            .set("security.protocol", "plaintext");
        configure(&mut native);
        ClientSettings::try_new(native, Limits::default()).unwrap()
    }
    fn subscription(membership: Membership) -> ConsumerSettings {
        ConsumerSettings::try_new(
            "test-group",
            vec![Topic::try_new("test-topic").unwrap()],
            membership,
            None,
            CommitStrategy::PerMessage,
        )
        .unwrap()
    }

    #[test]
    fn live_tail_replaces_shared_identity_and_keeps_safe_auto_commit() {
        let settings = client(|native| {
            native
                .set("group.id", "durable")
                .set("group.instance.id", "static-member")
                .set("auto.offset.reset", "earliest")
                .set("topic.auto.offset.reset", "earliest")
                .set("enable.auto.commit", "false")
                .set("enable.auto.offset.store", "true");
        });
        let tail = || {
            ConsumerSettings::tail_from_latest(
                "service",
                Topic::try_new("test-topic").unwrap(),
                Membership::Classic,
            )
            .unwrap()
        };
        let first = tail().native_config(&settings).unwrap();
        let second = tail().native_config(&settings).unwrap();
        assert!(
            first
                .get("group.id")
                .unwrap()
                .starts_with("service-hot-tail-")
        );
        assert_ne!(first.get("group.id"), second.get("group.id"));
        assert_eq!(first.get("group.instance.id"), None);
        assert_eq!(first.get("topic.auto.offset.reset"), None);
        assert_eq!(first.get("auto.offset.reset"), Some("latest"));
        assert_eq!(first.get("enable.auto.commit"), Some("true"));
        assert_eq!(first.get("enable.auto.offset.store"), Some("false"));
        assert!(tail().from_beginning().resolve(&settings).is_err());
    }

    #[test]
    fn subscription_owns_both_spellings_of_the_missing_offset_policy() {
        for (beginning, inherited, expected) in
            [(false, "earliest", "latest"), (true, "latest", "earliest")]
        {
            let settings = client(|native| {
                native.set("topic.auto.offset.reset", inherited);
            });
            let mut sub = subscription(Membership::Classic);
            if beginning {
                sub = sub.from_beginning();
            }
            let resolved = sub.native_config(&settings).unwrap();
            assert_eq!(resolved.get("topic.auto.offset.reset"), None);
            assert_eq!(resolved.get("auto.offset.reset"), Some(expected));
            assert_eq!(
                settings.native.get("topic.auto.offset.reset"),
                Some(inherited)
            );
        }
    }

    #[test]
    fn membership_does_not_confuse_next_generation_and_cooperative_protocols() {
        let cooperative = subscription(Membership::Cooperative)
            .native_config(&client(|_| {}))
            .unwrap();
        assert_eq!(cooperative.get("group.protocol"), Some("classic"));
        assert_eq!(
            cooperative.get("partition.assignment.strategy"),
            Some("cooperative-sticky")
        );
        let consumer = subscription(Membership::Consumer)
            .native_config(&client(|_| {}))
            .unwrap();
        assert_eq!(consumer.get("group.protocol"), Some("consumer"));
        assert_eq!(consumer.get("partition.assignment.strategy"), None);
        assert_eq!(consumer.get("enable.auto.offset.store"), Some("false"));
        assert_eq!(consumer.get("enable.auto.commit"), Some("false"));
        assert_eq!(consumer.get("isolation.level"), Some("read_uncommitted"));
        assert_eq!(consumer.get("allow.auto.create.topics"), Some("false"));
    }
    #[test]
    fn isolation_defaults_to_uncommitted_and_preserves_committed_opt_in() {
        let subscription = subscription(Membership::Classic);
        assert_eq!(
            subscription
                .native_config(&client(|_| {}))
                .unwrap()
                .get("isolation.level"),
            Some("read_uncommitted")
        );
        assert_eq!(
            subscription
                .native_config(&client(|native| {
                    native.set("isolation.level", "read_committed");
                }))
                .unwrap()
                .get("isolation.level"),
            Some("read_committed")
        );
    }
    #[test]
    fn every_strategy_disables_fetched_offset_storage_and_only_store_enables_auto_commit() {
        for strategy in [
            CommitStrategy::StoreThenAutoFlush(Duration::from_secs(1)),
            CommitStrategy::PerMessage,
            CommitStrategy::BatchCount(10),
            CommitStrategy::Interval(Duration::from_secs(1)),
        ] {
            let subscription = ConsumerSettings::try_new(
                "safe-group",
                vec![Topic::try_new("safe-topic").unwrap()],
                Membership::Classic,
                None,
                strategy,
            )
            .unwrap();
            let config = subscription
                .native_config(&client(|native| {
                    native.set("enable.auto.offset.store", "true");
                    native.set("enable.auto.commit", "true");
                }))
                .unwrap();
            assert_eq!(config.get("enable.auto.offset.store"), Some("false"));
            assert_eq!(
                config.get("enable.auto.commit"),
                Some(
                    if matches!(strategy, CommitStrategy::StoreThenAutoFlush(_)) {
                        "true"
                    } else {
                        "false"
                    }
                )
            );
        }
    }
    #[test]
    fn consumer_protocol_normalizes_classic_options_once_and_preserves_identity() {
        let removed = [
            "partition.assignment.strategy",
            "session.timeout.ms",
            "heartbeat.interval.ms",
            "group.protocol.type",
        ];
        let settings = client(|native| {
            for key in removed {
                native.set(key, "42");
            }
            native.set("group.instance.id", "stable-member");
            native.set("fetch.min.bytes", "17");
        });
        let resolved = subscription(Membership::Consumer)
            .resolve(&settings)
            .unwrap();
        assert_eq!(
            resolved.warnings(),
            removed.map(ConfigurationWarning::RemovedClassicSetting)
        );
        for key in removed {
            assert_eq!(resolved.native().get(key), None);
        }
        assert_eq!(
            resolved.native().get("group.instance.id"),
            Some("stable-member")
        );
        assert_eq!(resolved.native().get("fetch.min.bytes"), Some("17"));
        assert_eq!(settings.native.get("group.protocol.type"), Some("42"));
        let classic = subscription(Membership::Classic)
            .resolve(&client(|native| {
                native.set("group.protocol", "classic");
                native.set("session.timeout.ms", "45000");
                native.set("heartbeat.interval.ms", "3000");
                native.set("group.protocol.type", "consumer");
            }))
            .unwrap();
        assert!(classic.warnings().is_empty());
        assert_eq!(classic.native().get("session.timeout.ms"), Some("45000"));
        assert_eq!(classic.native().get("heartbeat.interval.ms"), Some("3000"));
        assert_eq!(
            classic.native().get("group.protocol.type"),
            Some("consumer")
        );
    }
    #[test]
    fn contradictory_explicit_protocols_and_assignors_fail() {
        assert!(
            subscription(Membership::Classic)
                .native_config(&client(|native| {
                    native.set("group.remote.assignor", "range");
                }))
                .is_err()
        );
        assert!(
            subscription(Membership::Cooperative)
                .native_config(&client(|native| {
                    native.set("partition.assignment.strategy", "range");
                }))
                .is_err()
        );
        assert!(
            subscription(Membership::Consumer)
                .native_config(&client(|native| {
                    native.set("group.protocol", "classic");
                }))
                .is_err()
        );
    }
}
