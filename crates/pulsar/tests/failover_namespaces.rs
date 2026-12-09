//! Native Failover and native tenant paths on a disposable Pulsar broker.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use raddle::transport::Transport;
use raddle::wire::{Envelope, WireMessage};
use raddle_pulsar::{Connection, Error, InitialPosition, Topic};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::time::{sleep, timeout};

#[path = "failover_namespaces/partition_loss.rs"]
mod partition_loss;

const WAIT: Duration = Duration::from_secs(10);
const QUIET: Duration = Duration::from_millis(400);
const SUBSCRIPTION: &str = "orders";

#[derive(Deserialize, Serialize)]
struct Order(u8);

impl WireMessage for Order {
    const NAME: &'static str = "fixture.pulsar-failover";
    const VERSION: u32 = 1;
}

async fn snapshot(topic: &Topic) -> Value {
    let admin = std::env::var("RADDLE_PULSAR_TEST_ADMIN_URL").unwrap();
    assert!(admin.starts_with("http://127.0.0.1:"));
    let path = topic.as_str().strip_prefix("persistent://").unwrap();
    reqwest::Client::builder()
        .no_proxy()
        .timeout(WAIT)
        .build()
        .unwrap()
        .get(format!(
            "{admin}/admin/v2/persistent/{path}/stats?getPreciseBacklog=true"
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap()
}

async fn wait_for_backlog(topic: &Topic, expected: u64) {
    timeout(WAIT, async {
        loop {
            let stats = snapshot(topic).await;
            if stats["subscriptions"][SUBSCRIPTION]["msgBacklog"].as_u64() == Some(expected) {
                break;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires a disposable loopback Pulsar broker"]
async fn failover_hands_the_original_unsettled_record_to_its_standby() {
    let uri = std::env::var("RADDLE_PULSAR_TEST_URI").unwrap();
    let namespace = std::env::var("RADDLE_PULSAR_TEST_NAMESPACE").unwrap();
    let topic = Topic::try_new(&format!("persistent://{namespace}/failover")).unwrap();
    let broker = Connection::connect(&uri).await.unwrap();
    let publisher = broker.publisher("producer", &topic).await.unwrap();
    let mut first = broker
        .receiver_failover(&topic, SUBSCRIPTION, InitialPosition::Earliest)
        .await
        .unwrap();
    let other_broker = Connection::connect(&uri).await.unwrap();
    let mut second = other_broker
        .receiver_failover(&topic, SUBSCRIPTION, InitialPosition::Latest)
        .await
        .unwrap();
    let stats = snapshot(&topic).await;
    let subscription = &stats["subscriptions"][SUBSCRIPTION];
    assert_eq!(subscription["type"], "Failover");
    assert_eq!(subscription["consumers"].as_array().unwrap().len(), 2);

    let accepted = Envelope::encode(&Order(1)).unwrap();
    publisher.publish("producer", &accepted).await.unwrap();
    let first_is_active = tokio::select! {
        result = first.receive(WAIT) => {
            let held = result.unwrap().unwrap();
            assert_eq!(held.decode().unwrap().id(), accepted.id());
            held.complete().await.unwrap();
            true
        }
        result = second.receive(WAIT) => {
            let held = result.unwrap().unwrap();
            assert_eq!(held.decode().unwrap().id(), accepted.id());
            held.complete().await.unwrap();
            false
        }
    };
    let (mut active, mut standby) = if first_is_active {
        (first, second)
    } else {
        (second, first)
    };
    wait_for_backlog(&topic, 0).await;

    let outstanding = Envelope::encode(&Order(2)).unwrap();
    publisher.publish("producer", &outstanding).await.unwrap();
    let held = active.receive(WAIT).await.unwrap().unwrap();
    assert_eq!(held.decode().unwrap().id(), outstanding.id());
    assert_eq!(held.topic(), topic.as_str());
    let original_id = held.message_id();
    assert!(standby.receive(QUIET).await.unwrap().is_none());
    assert!(matches!(held.retry().await, Err(Error::Invalid(_))));
    wait_for_backlog(&topic, 1).await;
    active.close().await.unwrap();

    let recovered = standby.receive(WAIT).await.unwrap().unwrap();
    assert_eq!(recovered.message_id(), original_id);
    assert_eq!(recovered.decode().unwrap().id(), outstanding.id());
    recovered.complete().await.unwrap();
    wait_for_backlog(&topic, 0).await;
    standby.close().await.unwrap();
    let mut reopened = broker
        .receiver_failover(&topic, SUBSCRIPTION, InitialPosition::Earliest)
        .await
        .unwrap();
    assert!(reopened.receive(QUIET).await.unwrap().is_none());
    reopened.close().await.unwrap();
    publisher.close().await.unwrap();
    println!(
        "Pulsar reported Failover with two consumers; standby recovered the same unsettled broker ID after active close, without replaying a confirmed cursor"
    );
}

#[tokio::test]
#[ignore = "requires two native tenant namespaces on a disposable loopback Pulsar broker"]
async fn same_native_namespace_leaf_and_subscription_remain_tenant_specific() {
    let uri = std::env::var("RADDLE_PULSAR_TEST_URI").unwrap();
    let alpha = std::env::var("RADDLE_PULSAR_TEST_TENANT_A").unwrap();
    let beta = std::env::var("RADDLE_PULSAR_TEST_TENANT_B").unwrap();
    assert_ne!(alpha, beta);
    let [alpha_topic, beta_topic] = [alpha, beta]
        .map(|tenant| Topic::try_new(&format!("persistent://{tenant}/orders/in")).unwrap());
    let broker = Connection::connect(&uri).await.unwrap();
    let alpha_publisher = broker.publisher("producer", &alpha_topic).await.unwrap();
    let beta_publisher = broker.publisher("producer", &beta_topic).await.unwrap();
    let mut alpha_receiver = broker
        .receiver(&alpha_topic, SUBSCRIPTION, InitialPosition::Earliest)
        .await
        .unwrap();
    let mut beta_receiver = broker
        .receiver(&beta_topic, SUBSCRIPTION, InitialPosition::Earliest)
        .await
        .unwrap();
    let alpha_order = Envelope::encode(&Order(1))
        .unwrap()
        .with_header("topic".into(), beta_topic.as_str().into())
        .unwrap();
    let beta_order = Envelope::encode(&Order(2))
        .unwrap()
        .with_header("topic".into(), alpha_topic.as_str().into())
        .unwrap();
    alpha_publisher
        .publish("producer", &alpha_order)
        .await
        .unwrap();
    beta_publisher
        .publish("producer", &beta_order)
        .await
        .unwrap();
    let alpha = alpha_receiver.receive(WAIT).await.unwrap().unwrap();
    assert_eq!(alpha.topic(), alpha_topic.as_str());
    assert_eq!(alpha.decode().unwrap().id(), alpha_order.id());
    alpha.complete().await.unwrap();
    wait_for_backlog(&alpha_topic, 0).await;
    wait_for_backlog(&beta_topic, 1).await;
    assert!(alpha_receiver.receive(QUIET).await.unwrap().is_none());

    let beta = beta_receiver.receive(WAIT).await.unwrap().unwrap();
    assert_eq!(beta.topic(), beta_topic.as_str());
    assert_eq!(beta.decode().unwrap().id(), beta_order.id());
    beta.complete().await.unwrap();
    wait_for_backlog(&beta_topic, 0).await;
    assert!(beta_receiver.receive(QUIET).await.unwrap().is_none());
    alpha_receiver.close().await.unwrap();
    beta_receiver.close().await.unwrap();
    alpha_publisher.close().await.unwrap();
    beta_publisher.close().await.unwrap();
    println!(
        "two actual Pulsar tenants kept the same namespace leaf, topic, and subscription independent; neither header nor settlement crossed the native path"
    );
}
