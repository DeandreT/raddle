//! The same public pattern receiver observes a topic created after opening.
#![allow(clippy::unwrap_used)]

use std::time::{Duration, Instant};

use pulsar::{Pulsar, TokioExecutor};
use raddle::transport::Transport;
use raddle::wire::{Envelope, WireMessage};
use raddle_pulsar::{Connection, Error, InitialPosition, Receiver, Topic};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::time::{sleep, timeout};
use url::{Host, Url};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(10);
const QUIET: Duration = Duration::from_millis(250);

#[derive(Deserialize, Serialize)]
struct Event(u32);

impl WireMessage for Event {
    const NAME: &'static str = "fixture.pulsar-pattern";
    const VERSION: u32 = 1;
}

async fn receive(
    receiver: &mut Receiver,
    wait: Duration,
    topic: &Topic,
    expected: &Envelope,
    ack: bool,
) {
    let held = receiver.receive(wait).await.unwrap().unwrap();
    assert_eq!(held.topic(), topic.as_str());
    assert_eq!(
        held.decode().unwrap().to_vec().unwrap(),
        expected.to_vec().unwrap()
    );
    if ack {
        held.complete().await.unwrap();
    }
}

async fn stats(http: &reqwest::Client, admin: &Url, topic: &str) -> Value {
    let (domain, path) = topic.split_once("://").unwrap();
    let url = admin
        .join(&format!(
            "/admin/v2/{domain}/{path}/stats?getPreciseBacklog=true"
        ))
        .unwrap();
    http.get(url)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap()
}

async fn wait_for_cursor(
    http: &reqwest::Client,
    admin: &Url,
    topic: &Topic,
    subscription: &str,
    expected: (u64, u64),
) {
    let mut last = (None, None);
    timeout(WAIT, async {
        loop {
            let snapshot = stats(http, admin, topic.as_str()).await;
            let cursor = &snapshot["subscriptions"][subscription];
            last = (
                cursor["msgBacklog"].as_u64(),
                cursor["nonContiguousDeletedMessagesRanges"].as_u64(),
            );
            if last == (Some(expected.0), Some(expected.1)) {
                return;
            }
            sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "unexpected cursor for {} / {subscription}: {last:?}",
            topic.as_str()
        )
    });
}

#[tokio::test]
#[ignore = "requires a disposable loopback Pulsar broker and two isolated namespaces"]
async fn persistent_pattern_discovers_a_new_topic_and_acks_its_delivery_individually() {
    let admin = Url::parse(&std::env::var("RADDLE_PULSAR_TEST_ADMIN_URL").unwrap()).unwrap();
    assert_eq!(admin.scheme(), "http");
    assert!(matches!(admin.host(), Some(Host::Ipv4(host)) if host.is_loopback()));
    let uri = std::env::var("RADDLE_PULSAR_TEST_URI").unwrap();
    assert!(uri.starts_with("pulsar://127.0.0.1:"));
    let namespace = std::env::var("RADDLE_PULSAR_TEST_NAMESPACE").unwrap();
    let outside_namespace = std::env::var("RADDLE_PULSAR_TEST_OTHER_NAMESPACE").unwrap();
    assert!(namespace.starts_with("public/") && outside_namespace.starts_with("public/"));
    assert_ne!(namespace, outside_namespace);
    let run = Uuid::new_v4().simple();
    let subscription = format!("pattern-{run}");
    let prefix = format!("orders-{run}");
    let pattern = format!("{prefix}-(initial|later)");
    let initial = Topic::try_new(&format!("persistent://{namespace}/{prefix}-initial")).unwrap();
    let later = Topic::try_new(&format!("persistent://{namespace}/{prefix}-later")).unwrap();
    let nonmatching =
        Topic::try_new(&format!("persistent://{namespace}/{prefix}-initial-extra")).unwrap();
    let outside = Topic::try_new(&format!(
        "persistent://{outside_namespace}/{prefix}-initial"
    ))
    .unwrap();
    let nonpersistent = format!("non-persistent://{namespace}/{prefix}-initial");
    let http = reqwest::Client::builder()
        .timeout(WAIT)
        .no_proxy()
        .build()
        .unwrap();

    let connection = Connection::connect(&uri).await.unwrap();
    let initial_pub = connection.publisher("initial", &initial).await.unwrap();
    let other_pub = connection.publisher("other", &nonmatching).await.unwrap();
    let outside_pub = connection.publisher("outside", &outside).await.unwrap();
    // No Raddle nonpersistent publisher is exposed. Seed this negative-control
    // topic through the same pinned SDK; all subscription and ACK work is Raddle.
    let native = Pulsar::builder(&uri, TokioExecutor).build().await.unwrap();
    let mut nonpersistent_pub = native
        .producer()
        .with_topic(&nonpersistent)
        .build()
        .await
        .unwrap();
    let [existing, pending, acknowledged, live, excluded] = [1, 2, 3, 4, 5].map(|n| {
        Envelope::encode(&Event(n))
            .unwrap()
            .with_header("topic".into(), nonmatching.as_str().into())
            .unwrap()
    });
    initial_pub.publish("initial", &existing).await.unwrap();
    other_pub.publish("other", &excluded).await.unwrap();
    outside_pub.publish("outside", &excluded).await.unwrap();
    nonpersistent_pub
        .send_non_blocking(excluded.to_vec().unwrap())
        .await
        .unwrap()
        .await
        .unwrap();

    assert!(matches!(
        connection
            .receiver_pattern(
                "public/*",
                &pattern,
                &subscription,
                InitialPosition::Earliest
            )
            .await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        connection
            .receiver_pattern(
                &namespace,
                "orders-(",
                &subscription,
                InitialPosition::Earliest
            )
            .await,
        Err(Error::Invalid(_))
    ));
    let mut receiver = connection
        .receiver_pattern(
            &namespace,
            &pattern,
            &subscription,
            InitialPosition::Earliest,
        )
        .await
        .unwrap();
    receive(&mut receiver, WAIT, &initial, &existing, true).await;
    wait_for_cursor(&http, &admin, &initial, &subscription, (0, 0)).await;
    assert!(receiver.receive(QUIET).await.unwrap().is_none());
    println!(
        "pattern receiver active: retained message received from the initial persistent member"
    );

    // The first producer on this name creates the topic after that same
    // receiver has already consumed and acknowledged its initial member.
    let later_pub = connection.publisher("later", &later).await.unwrap();
    later_pub.publish("later", &pending).await.unwrap();
    later_pub.publish("later", &acknowledged).await.unwrap();
    let started = Instant::now();
    receive(
        &mut receiver,
        Duration::from_secs(45),
        &later,
        &pending,
        false,
    )
    .await;
    receive(&mut receiver, WAIT, &later, &acknowledged, true).await;
    wait_for_cursor(&http, &admin, &later, &subscription, (1, 1)).await;
    println!(
        "same receiver discovered the newly created member after {:.2?}; it ACKed only the second delivery",
        started.elapsed()
    );
    for excluded_topic in [nonmatching.as_str(), outside.as_str(), &nonpersistent] {
        let snapshot = stats(&http, &admin, excluded_topic).await;
        assert!(
            snapshot["subscriptions"][&subscription].is_null(),
            "{excluded_topic}"
        );
    }
    receiver.close().await.unwrap();
    drop(connection);

    let reopened = Connection::connect(&uri).await.unwrap();
    let mut receiver = reopened
        .receiver_pattern(&namespace, &pattern, &subscription, InitialPosition::Latest)
        .await
        .unwrap();
    later_pub.publish("later", &live).await.unwrap();
    receive(&mut receiver, WAIT, &later, &pending, true).await;
    receive(&mut receiver, WAIT, &later, &live, true).await;
    wait_for_cursor(&http, &admin, &later, &subscription, (0, 0)).await;
    assert!(receiver.receive(QUIET).await.unwrap().is_none());
    println!(
        "reopen preserved the new member's cursor; only its unacknowledged delivery and later live message arrived"
    );
    receiver.close().await.unwrap();
    later_pub.close().await.unwrap();
    outside_pub.close().await.unwrap();
    other_pub.close().await.unwrap();
    initial_pub.close().await.unwrap();
    nonpersistent_pub.close().await.unwrap();
}
