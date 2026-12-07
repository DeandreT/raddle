//! Broker-held delayed delivery through the ordinary public Pulsar route.
#![allow(clippy::unwrap_used)]

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle_pulsar::{Connection, InitialPosition, Receiver, Topic};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::time::{sleep, timeout};
use url::{Host, Url};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(10);
const QUIET: Duration = Duration::from_millis(250);

#[derive(Serialize, Deserialize)]
struct Event(u32);

impl WireMessage for Event {
    const NAME: &'static str = "fixture.pulsar-delayed-send";
    const VERSION: u32 = 1;
}

async fn receive_and_complete(
    receiver: &mut Receiver,
    topic: &Topic,
    expected: &Envelope,
) -> SystemTime {
    let held = receiver.receive(WAIT).await.unwrap().unwrap();
    let observed_at = SystemTime::now();
    assert_eq!(held.topic(), topic.as_str());
    let envelope = held.decode().unwrap();
    assert_eq!(envelope.id(), expected.id());
    assert_eq!(envelope.to_vec().unwrap(), expected.to_vec().unwrap());
    held.complete().await.unwrap();
    observed_at
}

async fn wait_for_stats(
    http: &reqwest::Client,
    stats_url: &Url,
    subscription: &str,
    delayed: u64,
    backlog: u64,
) {
    timeout(WAIT, async {
        loop {
            let stats: Value = http
                .get(stats_url.clone())
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            let cursor = &stats["subscriptions"][subscription];
            if cursor["type"] == "Shared"
                && cursor["msgDelayed"].as_u64() == Some(delayed)
                && cursor["msgBacklog"].as_u64() == Some(backlog)
                && cursor["unackedMessages"].as_u64() == Some(0)
            {
                return;
            }
            sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("broker did not report delayed={delayed}, backlog={backlog}"));
}

#[tokio::test]
#[ignore = "requires a disposable loopback Pulsar broker with strict delayed delivery"]
async fn confirmed_delayed_sends_are_held_by_the_broker_while_immediate_work_flows() {
    let admin = Url::parse(&std::env::var("RADDLE_PULSAR_TEST_ADMIN_URL").unwrap()).unwrap();
    assert_eq!(admin.scheme(), "http");
    assert!(matches!(admin.host(), Some(Host::Ipv4(host)) if host.is_loopback()));
    let uri = std::env::var("RADDLE_PULSAR_TEST_URI").unwrap();
    assert!(uri.starts_with("pulsar://127.0.0.1:"));
    let namespace = std::env::var("RADDLE_PULSAR_TEST_NAMESPACE").unwrap();
    assert!(namespace.starts_with("public/"));
    let nonce = Uuid::new_v4().simple();
    let path = format!("{namespace}/scheduled-{nonce}");
    let topic = Topic::try_new(&format!("persistent://{path}")).unwrap();
    let subscription = format!("shared-{nonce}");
    let stats_url = admin
        .join(&format!(
            "/admin/v2/persistent/{path}/stats?getPreciseBacklog=true"
        ))
        .unwrap();
    let http = reqwest::Client::builder()
        .timeout(WAIT)
        .no_proxy()
        .build()
        .unwrap();

    let sending = Connection::connect(&uri).await.unwrap();
    let listening = Connection::connect(&uri).await.unwrap();
    let publisher = sending.publisher("orders", &topic).await.unwrap();
    let mut receiver = listening
        .receiver_shared(&topic, &subscription, InitialPosition::Latest)
        .await
        .unwrap();
    let [at, after, immediate] = [1, 2, 3].map(|value| {
        Envelope::encode(&Event(value))
            .unwrap()
            .correlated(Uuid::new_v4(), Uuid::new_v4())
            .unwrap()
            .with_header("origin".into(), format!("fixture-{value}"))
            .unwrap()
    });
    assert_eq!(
        publisher
            .publish_at("orders", &at, UNIX_EPOCH - Duration::from_millis(1))
            .await,
        Err(TransportError::Rejected)
    );
    assert_eq!(
        publisher
            .publish_after("other-route", &after, Duration::from_secs(1))
            .await,
        Err(TransportError::Rejected)
    );

    let due_at = SystemTime::now() + Duration::from_secs(7);
    publisher.publish_at("orders", &at, due_at).await.unwrap();
    let delay = Duration::from_secs(10);
    let earliest_after = SystemTime::now() + delay;
    publisher
        .publish_after("orders", &after, delay)
        .await
        .unwrap();
    assert!(
        SystemTime::now() < due_at,
        "send receipts arrived after the first deadline"
    );
    publisher.publish("orders", &immediate).await.unwrap();
    publisher.close().await.unwrap();
    drop(sending);
    assert!(
        receive_and_complete(&mut receiver, &topic, &immediate).await < due_at,
        "the immediate message did not pass the delayed work"
    );
    wait_for_stats(&http, &stats_url, &subscription, 2, 2).await;
    assert!(SystemTime::now() + QUIET < due_at);
    assert!(receiver.receive(QUIET).await.unwrap().is_none());
    println!(
        "two broker send receipts before due; sender closed; immediate message ACKed while two sends remained delayed"
    );

    let at_received = receive_and_complete(&mut receiver, &topic, &at).await;
    let after_received = receive_and_complete(&mut receiver, &topic, &after).await;
    assert!(
        at_received >= due_at,
        "absolute scheduled message arrived early"
    );
    assert!(
        after_received >= earliest_after,
        "relative scheduled message arrived early"
    );
    wait_for_stats(&http, &stats_url, &subscription, 0, 0).await;
    assert!(receiver.receive(QUIET).await.unwrap().is_none());
    println!(
        "absolute and relative delivery received at or after due with original wire identity; broker backlog and unacked count returned to zero"
    );
    receiver.close().await.unwrap();
}
