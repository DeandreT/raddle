use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;

use chrono::Utc;
use raddle_kafka::{Failure, RetryPlacement, RetryPlan};

use super::*;

fn fixture_address(variable: &str) -> SocketAddr {
    let address: SocketAddr = std::env::var(variable).unwrap().parse().unwrap();
    assert_eq!(address.ip(), Ipv4Addr::LOCALHOST);
    assert_ne!(address.port(), 0);
    address
}

fn cluster_client(address: SocketAddr) -> ClientConfig {
    let mut native = ClientConfig::new();
    native
        .set("bootstrap.servers", address.to_string())
        .set("security.protocol", "plaintext");
    native
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires two isolated Kafka 4 fixtures on distinct loopback ports"]
async fn same_topic_names_keep_failure_custody_on_the_configured_cluster() {
    let default_address = fixture_address("RADDLE_KAFKA_TEST_BROKERS");
    let tenant_address = fixture_address("RADDLE_KAFKA_TEST_TENANT_BROKERS");
    assert_ne!(default_address, tenant_address);
    let settings = |address| {
        ClientSettings::try_new(
            cluster_client(address),
            Limits {
                deadline: Duration::from_secs(10),
                ..Default::default()
            },
        )
        .unwrap()
    };
    let source = name("tenant-source");
    let dead = name("tenant-dead");
    let source_spec = TopicSpec::managed(source.clone(), 1, 1).unwrap();
    let dead_spec = TopicSpec::managed(dead.clone(), 1, 1).unwrap();
    let default_admin = Admin::connect(&settings(default_address)).await.unwrap();
    let tenant_admin = Admin::connect(&settings(tenant_address)).await.unwrap();
    for outcome in default_admin
        .declare(&[source_spec.clone(), dead_spec.clone()])
        .await
        .unwrap()
    {
        assert_eq!(outcome.result, Ok(TopologyOutcome::Created));
    }
    assert_eq!(
        tenant_admin.declare(&[source_spec]).await.unwrap()[0].result,
        Ok(TopologyOutcome::Created)
    );

    let group = format!("raddle-cluster-{}", Uuid::new_v4());
    let subscription = || {
        ConsumerSettings::try_new(
            &group,
            vec![source.clone()],
            Membership::Classic,
            None,
            CommitStrategy::PerMessage,
        )
        .unwrap()
        .from_beginning()
    };
    let routes = || BTreeMap::from([("dead".into(), dead.clone())]);
    let retry = Arc::new(
        RetryPlan::new(
            source.clone(),
            &[Duration::from_secs(1)],
            dead.clone(),
            "Terminal",
        )
        .unwrap(),
    );
    assert!(matches!(
        retry
            .connect(
                settings(tenant_address),
                subscription(),
                RetryPlacement::TenantCluster
            )
            .await,
        Err(Error::Configuration)
    ));

    for (address, body) in [
        (default_address, b"default-work".as_slice()),
        (tenant_address, b"tenant-original".as_slice()),
    ] {
        let publisher = Publisher::connect(settings(address), route(&source))
            .await
            .unwrap();
        publisher
            .publish_record("input", Record::value(Some(b"same-key"), body, &[]))
            .await
            .unwrap();
        publisher.shutdown().await.unwrap();
    }

    let cause = Failure {
        exception_type: "Terminal",
        message: "fixture failure",
        stack: "",
        failed_at: Utc::now(),
        attempts: 1,
    };
    let mut tenant =
        Receiver::connect_with_failure_routes(settings(tenant_address), subscription(), routes())
            .await
            .unwrap();
    let mut original = next(&mut tenant).await;
    assert_eq!(
        original.message().payload(),
        Some(b"tenant-original".as_slice())
    );
    assert!(matches!(
        tenant.handoff_failure(&mut original, "dead", cause).await,
        Err(Error::MissingTopic | Error::Uncertain)
    ));

    let mut default = Receiver::connect(settings(default_address), subscription())
        .await
        .unwrap();
    let neighbor = next(&mut default).await;
    assert_eq!(
        neighbor.message().payload(),
        Some(b"default-work".as_slice())
    );
    assert_eq!(
        default.complete(&neighbor).await.unwrap(),
        Settlement::Committed
    );
    default.shutdown().await.unwrap();
    tenant.shutdown().await.unwrap();

    assert_eq!(
        tenant_admin.declare(&[dead_spec]).await.unwrap()[0].result,
        Ok(TopologyOutcome::Created)
    );
    let mut reopened =
        Receiver::connect_with_failure_routes(settings(tenant_address), subscription(), routes())
            .await
            .unwrap();
    let mut redelivery = next(&mut reopened).await;
    assert_eq!(redelivery.message().offset(), original.message().offset());
    assert_eq!(
        redelivery.message().partition(),
        original.message().partition()
    );
    assert_eq!(redelivery.message().payload(), original.message().payload());
    let receipt = reopened
        .handoff_failure(&mut redelivery, "dead", cause)
        .await
        .unwrap();
    assert_eq!(receipt.settlement, Ok(Settlement::Committed));
    reopened.shutdown().await.unwrap();

    let peer = |address| -> BaseConsumer {
        cluster_client(address)
            .set("group.id", format!("raddle-peer-{}", Uuid::new_v4()))
            .set("enable.auto.commit", "false")
            .create()
            .unwrap()
    };
    let default_peer = peer(default_address);
    let tenant_peer = peer(tenant_address);
    let end = |reader: &BaseConsumer| {
        reader
            .fetch_watermarks(dead.as_str(), 0, Duration::from_secs(10))
            .unwrap()
    };
    assert_eq!(end(&default_peer), (0, 0));
    assert_eq!(end(&tenant_peer), (0, 1));
    let mut assigned = TopicPartitionList::new();
    assigned
        .add_partition_offset(dead.as_str(), 0, Offset::Beginning)
        .unwrap();
    tenant_peer.assign(&assigned).unwrap();
    let copy = tenant_peer.poll(Duration::from_secs(15)).unwrap().unwrap();
    assert_eq!(copy.payload(), original.message().payload());
    assert_eq!(copy.key(), Some(b"same-key".as_slice()));
    assert_eq!(copy.offset(), receipt.publication.offset);
    default_admin.shutdown().await.unwrap();
    tenant_admin.shutdown().await.unwrap();
    println!(
        "same-name source, group and DLQ stayed cluster-local; repaired tenant DLQ has one copy, default DLQ is empty, and default work completed independently"
    );
}
