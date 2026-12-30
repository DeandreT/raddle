use rdkafka::consumer::{Consumer, ConsumerContext, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::message::OwnedMessage;

use crate::context::QuietContext;
use crate::{
    ClientSettings, CommitStrategy, ConfigurationWarning, ConsumerSettings, Error, Limits,
    Membership, ResolvedConsumerConfig, Topic,
};

impl ConsumerContext for QuietContext {}

/// A subscription with no application custody or settlement API.
pub struct ObserverSettings(ConsumerSettings);

impl ObserverSettings {
    /// Kafka can commit a fetched record before validation or processing.
    /// Use a dedicated group: its progress can skip work for every group member.
    /// Requires explicit native `enable.auto.commit=true` and automatic storage.
    /// For manual safe storage use [`crate::Receiver`] with
    /// [`CommitStrategy::StoreThenAutoFlush`] instead.
    pub fn automatic(
        group: impl Into<String>,
        topics: Vec<Topic>,
        membership: Membership,
        instance: Option<String>,
    ) -> Result<Self, Error> {
        // Reuse subscription validation and membership resolution. No Receiver
        // or application commit strategy is installed on the native observer.
        ConsumerSettings::try_new(
            group,
            topics,
            membership,
            instance,
            CommitStrategy::PerMessage,
        )
        .map(Self)
    }

    /// Join a fresh broadcast group at latest, without storing or committing
    /// positions. Construct again on each restart. Reassignment can skip data.
    pub fn uncommitted_tail(
        service_name: &str,
        topic: Topic,
        membership: Membership,
    ) -> Result<Self, Error> {
        let mut subscription = ConsumerSettings::tail_from_latest(service_name, topic, membership)?;
        subscription.strategy = CommitStrategy::PerMessage;
        Ok(Self(subscription))
    }

    /// Start at earliest when the automatic group has no committed offset.
    /// Incompatible with an uncommitted tail.
    pub fn from_beginning(self) -> Self {
        Self(self.0.from_beginning())
    }

    /// Inspect the effective options and membership warnings without connecting.
    pub fn resolve(&self, settings: &ClientSettings) -> Result<ResolvedConsumerConfig, Error> {
        let mut resolved = self.0.resolve(settings)?;
        if self.0.tail_service.is_none() {
            let native = &settings.native;
            resolved
                .native
                .set(
                    "enable.auto.commit",
                    native
                        .get("enable.auto.commit")
                        .ok_or(Error::Configuration)?,
                )
                .set(
                    "enable.auto.offset.store",
                    native.get("enable.auto.offset.store").unwrap_or("true"),
                );
            let config = resolved
                .native
                .create_native_config()
                .map_err(|_| Error::Configuration)?;
            let option = |name| config.get(name).map_err(|_| Error::Configuration);
            if option("enable.auto.commit")? != "true"
                || option("enable.auto.offset.store")? != "true"
                || option("auto.commit.interval.ms")? == "0"
            {
                return Err(Error::Configuration);
            }
        }
        Ok(resolved)
    }
}

/// Caller-polled Kafka observations. No delivery token, failure handoff,
/// assignment authority or confirmation of processing is provided.
pub struct Observer {
    consumer: StreamConsumer<QuietContext>,
    limits: Limits,
    warnings: Vec<ConfigurationWarning>,
}

impl Observer {
    /// Subscribe without provisioning. Assignment and starting offsets are
    /// resolved while polling, not when this function returns.
    pub async fn connect(
        settings: ClientSettings,
        subscription: ObserverSettings,
    ) -> Result<Self, Error> {
        let resolved = subscription.resolve(&settings)?;
        tokio::task::spawn_blocking(move || {
            let consumer: StreamConsumer<QuietContext> = resolved
                .native
                .create_with_context(QuietContext)
                .map_err(|_| Error::Configuration)?;
            let topics: Vec<_> = subscription.0.topics().iter().map(Topic::as_str).collect();
            consumer
                .subscribe(&topics)
                .map_err(|_| Error::Configuration)?;
            Ok(Self {
                consumer,
                limits: settings.limits,
                warnings: resolved.warnings,
            })
        })
        .await
        .map_err(|_| Error::Native)?
    }

    /// Membership settings removed during protocol normalization.
    pub fn configuration_warnings(&self) -> &[ConfigurationWarning] {
        &self.warnings
    }

    /// Wait for one bounded native record. `None` signals partition EOF when
    /// enabled, not the end of the subscription. Poll within max.poll.interval.ms.
    /// Waiting is cancellation-safe; a rejected record may already be committed.
    pub async fn receive(&mut self) -> Result<Option<OwnedMessage>, Error> {
        match self.consumer.recv().await {
            Ok(message) => {
                crate::record::validate_received(&message, self.limits)?;
                Ok(Some(message.detach()))
            }
            Err(KafkaError::PartitionEOF(_)) => Ok(None),
            Err(_) => Err(Error::Native),
        }
    }

    /// Drop the client off the async worker. Kafka may commit an automatic
    /// group's position on close. This does not confirm any offset.
    pub async fn shutdown(self) -> Result<(), Error> {
        tokio::task::spawn_blocking(move || drop(self))
            .await
            .map_err(|_| Error::Native)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use rdkafka::config::ClientConfig;

    fn client(options: &[(&str, &str)]) -> ClientSettings {
        let mut native = ClientConfig::new();
        native
            .set("bootstrap.servers", "127.0.0.1:1")
            .set("security.protocol", "plaintext");
        for &(key, value) in options {
            native.set(key, value);
        }
        ClientSettings::try_new(native, Limits::default()).unwrap()
    }

    #[test]
    fn automatic_requires_explicit_periodic_commit_and_fetched_storage() {
        let topic = Topic::try_new("events").unwrap();
        let observer =
            ObserverSettings::automatic("observer", vec![topic], Membership::Consumer, None)
                .unwrap();
        let enable = ("enable.auto.commit", "true");
        for options in [
            &[][..],
            &[("enable.auto.commit", "false")],
            &[enable, ("enable.auto.offset.store", "false")],
            &[enable, ("auto.commit.interval.ms", "0")],
            &[enable, ("group.id", "other")],
        ] {
            assert!(matches!(
                observer.resolve(&client(options)),
                Err(Error::Configuration)
            ));
        }
        for explicit in [false, true] {
            let mut settings = client(&[
                enable,
                ("session.timeout.ms", "10000"),
                ("isolation.level", "read_committed"),
            ]);
            if explicit {
                settings.native.set("enable.auto.offset.store", "true");
            }
            let resolved = observer.resolve(&settings).unwrap();
            assert_eq!(
                resolved.warnings(),
                &[ConfigurationWarning::RemovedClassicSetting(
                    "session.timeout.ms"
                )]
            );
            assert_eq!(
                resolved.native().get("enable.auto.offset.store"),
                Some("true")
            );
            assert_eq!(
                resolved.native().get("isolation.level"),
                Some("read_committed")
            );
            assert_eq!(
                resolved.native().get("allow.auto.create.topics"),
                Some("false")
            );
        }
    }

    #[test]
    fn uncommitted_tail_overrides_group_identity_and_automatic_options() {
        let settings = client(&[
            ("group.id", "durable"),
            ("group.instance.id", "stable"),
            ("enable.auto.commit", "true"),
            ("enable.auto.offset.store", "true"),
            ("auto.offset.reset", "earliest"),
            ("topic.auto.offset.reset", "earliest"),
        ]);
        let tail = ObserverSettings::uncommitted_tail(
            "service",
            Topic::try_new("events").unwrap(),
            Membership::Classic,
        )
        .unwrap();
        let resolved = tail.resolve(&settings).unwrap();
        let native = resolved.native();
        assert!(
            native
                .get("group.id")
                .unwrap()
                .starts_with("service-hot-tail-")
        );
        assert_eq!(native.get("group.instance.id"), None);
        assert_eq!(native.get("topic.auto.offset.reset"), None);
        assert_eq!(native.get("auto.offset.reset"), Some("latest"));
        assert_eq!(native.get("enable.auto.commit"), Some("false"));
        assert_eq!(native.get("enable.auto.offset.store"), Some("false"));
        assert!(matches!(
            tail.from_beginning().resolve(&settings),
            Err(Error::Configuration)
        ));
    }
}
