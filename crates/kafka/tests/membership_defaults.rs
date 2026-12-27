//! Public consumer endpoint resolution without creating a native client.

#![allow(clippy::unwrap_used)]

use raddle_kafka::{
    ClientSettings, CommitStrategy, ConfigurationWarning, ConsumerSettings, Error, Limits,
    Membership, Topic,
};
use rdkafka::config::ClientConfig;

fn transport(options: &[(&str, &str)]) -> ClientSettings {
    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", "127.0.0.1:9092")
        .set("security.protocol", "plaintext");
    for &(key, value) in options {
        config.set(key, value);
    }
    ClientSettings::try_new(config, Limits::default()).unwrap()
}

fn orders() -> Vec<Topic> {
    vec![Topic::try_new("orders").unwrap()]
}

#[test]
fn topic_inherits_consumer_or_opts_out_without_mutating_siblings() {
    let transport = transport(&[
        ("group.id", "warehouse"),
        ("group.protocol", "consumer"),
        ("group.instance.id", "worker-3"),
        ("fetch.min.bytes", "17"),
        ("partition.assignment.strategy", "range"),
        ("session.timeout.ms", "45000"),
        ("heartbeat.interval.ms", "3000"),
        ("group.protocol.type", "consumer"),
    ]);
    let (client, classic) = transport
        .consumer_endpoint(
            Some("legacy"),
            orders(),
            Some(Membership::Classic),
            None,
            CommitStrategy::PerMessage,
        )
        .unwrap();
    let resolved = classic.resolve(&client).unwrap();
    assert!(resolved.warnings().is_empty());
    assert_eq!(resolved.native().get("group.id"), Some("legacy"));
    assert_eq!(resolved.native().get("group.protocol"), Some("classic"));
    assert_eq!(resolved.native().get("session.timeout.ms"), Some("45000"));
    assert_eq!(resolved.native().get("group.instance.id"), Some("worker-3"));

    let (client, inherited) = transport
        .consumer_endpoint(None, orders(), None, None, CommitStrategy::PerMessage)
        .unwrap();
    let resolved = inherited.resolve(&client).unwrap();
    let native = resolved.native();
    assert_eq!(native.get("group.id"), Some("warehouse"));
    assert_eq!(native.get("group.protocol"), Some("consumer"));
    assert_eq!(native.get("group.instance.id"), Some("worker-3"));
    assert_eq!(native.get("fetch.min.bytes"), Some("17"));
    let removed = [
        "partition.assignment.strategy",
        "session.timeout.ms",
        "heartbeat.interval.ms",
        "group.protocol.type",
    ];
    assert_eq!(
        resolved.warnings(),
        removed.map(ConfigurationWarning::RemovedClassicSetting)
    );
    for key in removed {
        assert_eq!(native.get(key), None);
    }
    let strict = ConsumerSettings::try_new(
        "warehouse",
        orders(),
        Membership::Classic,
        None,
        CommitStrategy::PerMessage,
    )
    .unwrap();
    assert!(strict.resolve(&transport).is_err());
}

#[test]
fn classic_default_and_explicit_protocol_keep_native_validation() {
    let defaults = transport(&[("group.id", "orders")]);
    for (membership, protocol) in [(None, "classic"), (Some(Membership::Consumer), "consumer")] {
        let (client, sub) = defaults
            .consumer_endpoint(
                None,
                orders(),
                membership,
                Some("member-1".into()),
                CommitStrategy::PerMessage,
            )
            .unwrap();
        let native = sub.native_config(&client).unwrap();
        assert_eq!(native.get("group.protocol"), Some(protocol));
        assert_eq!(native.get("group.id"), Some("orders"));
        assert_eq!(native.get("group.instance.id"), Some("member-1"));
    }
    let cooperative = transport(&[
        ("partition.assignment.strategy", "cooperative-sticky"),
        ("group.instance.id", "worker"),
    ]);
    let endpoint = |instance| {
        cooperative
            .consumer_endpoint(
                Some("inventory"),
                orders(),
                None,
                instance,
                CommitStrategy::PerMessage,
            )
            .unwrap()
    };
    let (client, sub) = endpoint(None);
    assert_eq!(
        sub.native_config(&client)
            .unwrap()
            .get("partition.assignment.strategy"),
        Some("cooperative-sticky")
    );
    let (client, conflict) = endpoint(Some("other".into()));
    assert!(conflict.resolve(&client).is_err());
    assert!(
        transport(&[])
            .consumer_endpoint(None, orders(), None, None, CommitStrategy::PerMessage)
            .is_err()
    );
}

#[test]
fn explicit_membership_ignores_only_the_unused_protocol_default() {
    let transport = transport(&[("group.id", "warehouse"), ("group.protocol", "unsupported")]);
    let (client, subscription) = transport
        .consumer_endpoint(
            None,
            orders(),
            Some(Membership::Classic),
            None,
            CommitStrategy::PerMessage,
        )
        .unwrap();
    let resolved = subscription.resolve(&client).unwrap();
    assert_eq!(resolved.native().get("group.id"), Some("warehouse"));
    assert_eq!(resolved.native().get("group.protocol"), Some("classic"));
    assert!(matches!(
        transport.consumer_endpoint(None, orders(), None, None, CommitStrategy::PerMessage),
        Err(Error::Configuration)
    ));
}
