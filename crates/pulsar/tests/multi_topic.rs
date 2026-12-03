//! Explicit topic membership and individual ACKs through a real Pulsar broker.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeSet;
use std::time::Duration;

use raddle::transport::Transport;
use raddle::wire::{Envelope, WireMessage};
use raddle_pulsar::{Connection, Error, InitialPosition, Receiver, Topic};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::time::{sleep, timeout};
use url::{Host, Url};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(10);

#[derive(Serialize, Deserialize)]
struct Order(String);

impl WireMessage for Order {
    const NAME: &'static str = "fixture.pulsar-multi-topic";
    const VERSION: u32 = 1;
}

struct Expected<'a> {
    topic: &'a Topic,
    envelope: &'a Envelope,
    complete: bool,
}

async fn receive_set(receiver: &mut Receiver, expected: &[Expected<'_>]) {
    let mut observed = BTreeSet::new();
    for _ in 0..expected.len() {
        let held = receiver.receive(WAIT).await.unwrap().unwrap();
        let envelope = held.decode().unwrap();
        let expected = expected
            .iter()
            .find(|item| item.envelope.id() == envelope.id())
            .unwrap_or_else(|| {
                panic!(
                    "unexpected envelope {} from {}",
                    envelope.id(),
                    held.topic()
                )
            });
        assert_eq!(held.topic(), expected.topic.as_str());
        assert_eq!(
            envelope.to_vec().unwrap(),
            expected.envelope.to_vec().unwrap()
        );
        assert!(observed.insert(envelope.id()));
        if expected.complete {
            held.complete().await.unwrap();
        }
    }
}

async fn topic_stats(client: &reqwest::Client, base: &Url, topic: &Topic) -> Value {
    let path = topic.as_str().strip_prefix("persistent://").unwrap();
    let endpoint = base
        .join(&format!(
            "/admin/v2/persistent/{path}/stats?getPreciseBacklog=true"
        ))
        .unwrap();
    client
        .get(endpoint)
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
    client: &reqwest::Client,
    base: &Url,
    topic: &Topic,
    subscription: &str,
    backlog: u64,
    deleted_ranges: u64,
) {
    let mut last = (None, None);
    timeout(WAIT, async {
        loop {
            let stats = topic_stats(client, base, topic).await;
            let cursor = &stats["subscriptions"][subscription];
            // Exclusive subscriptions do not expose shared-dispatcher unacked counts.
            last = (
                cursor["msgBacklog"].as_u64(),
                cursor["nonContiguousDeletedMessagesRanges"].as_u64(),
            );
            if last == (Some(backlog), Some(deleted_ranges)) {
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
#[ignore = "requires a disposable loopback Pulsar broker and namespace with retention"]
async fn explicit_topics_preserve_provenance_and_individual_cursors_on_reopen() {
    let admin = Url::parse(&std::env::var("RADDLE_PULSAR_TEST_ADMIN_URL").unwrap()).unwrap();
    assert_eq!(admin.scheme(), "http");
    assert!(matches!(admin.host(), Some(Host::Ipv4(host)) if host.is_loopback()));
    let uri = std::env::var("RADDLE_PULSAR_TEST_URI").unwrap();
    assert!(uri.starts_with("pulsar://127.0.0.1:"));
    let namespace = std::env::var("RADDLE_PULSAR_TEST_NAMESPACE").unwrap();
    assert!(namespace.starts_with("public/"));
    let run = Uuid::new_v4().simple();
    let [a, b, other] = ["a", "b", "nonmember"].map(|suffix| {
        Topic::try_new(&format!("persistent://{namespace}/orders-{run}-{suffix}")).unwrap()
    });
    let subscription = format!("multi-{run}");
    let http = reqwest::Client::builder()
        .timeout(WAIT)
        .no_proxy()
        .build()
        .unwrap();

    let connection = Connection::connect(&uri).await.unwrap();
    let a_pub = connection.publisher("a", &a).await.unwrap();
    let b_pub = connection.publisher("b", &b).await.unwrap();
    let other_pub = connection.publisher("other", &other).await.unwrap();
    let message = |body: &str| {
        Envelope::encode(&Order(body.into()))
            .unwrap()
            .with_header("topic".into(), other.as_str().into())
            .unwrap()
    };
    let [a1, a2, a3, b1, b2, b3, excluded] =
        ["a1", "a2", "a3", "b1", "b2", "b3", "excluded"].map(message);
    a_pub.publish("a", &a1).await.unwrap();
    a_pub.publish("a", &a2).await.unwrap();
    b_pub.publish("b", &b1).await.unwrap();
    b_pub.publish("b", &b2).await.unwrap();
    other_pub.publish("other", &excluded).await.unwrap();

    assert!(matches!(
        connection
            .receiver_topics(&[], &subscription, InitialPosition::Earliest)
            .await,
        Err(Error::Invalid(_))
    ));
    let mut receiver = connection
        .receiver_topics(
            &[a.clone(), b.clone(), a.clone()],
            &subscription,
            InitialPosition::Earliest,
        )
        .await
        .unwrap();
    let expect = |topic, envelope, complete| Expected {
        topic,
        envelope,
        complete,
    };
    receive_set(
        &mut receiver,
        &[
            expect(&a, &a1, false),
            expect(&a, &a2, true),
            expect(&b, &b1, true),
            expect(&b, &b2, false),
        ],
    )
    .await;
    wait_for_cursor(&http, &admin, &a, &subscription, 1, 1).await;
    wait_for_cursor(&http, &admin, &b, &subscription, 1, 0).await;
    assert!(topic_stats(&http, &admin, &other).await["subscriptions"][&subscription].is_null());
    println!(
        "explicit members only: broker topic provenance on both members; ACK a2 and b1 separately"
    );
    receiver.close().await.unwrap();
    drop(connection);

    a_pub.publish("a", &a3).await.unwrap();
    b_pub.publish("b", &b3).await.unwrap();
    let reopened = Connection::connect(&uri).await.unwrap();
    let mut receiver = reopened
        .receiver_topics(
            &[b.clone(), a.clone()],
            &subscription,
            InitialPosition::Latest,
        )
        .await
        .unwrap();
    receive_set(
        &mut receiver,
        &[
            expect(&a, &a1, true),
            expect(&a, &a3, true),
            expect(&b, &b2, true),
            expect(&b, &b3, true),
        ],
    )
    .await;
    wait_for_cursor(&http, &admin, &a, &subscription, 0, 0).await;
    wait_for_cursor(&http, &admin, &b, &subscription, 0, 0).await;
    assert!(
        receiver
            .receive(Duration::from_millis(200))
            .await
            .unwrap()
            .is_none()
    );
    assert!(topic_stats(&http, &admin, &other).await["subscriptions"][&subscription].is_null());
    println!(
        "reopen at Latest: a1 and b2 redelivered; a2 and b1 did not; both members received new messages"
    );
    receiver.close().await.unwrap();
    a_pub.close().await.unwrap();
    b_pub.close().await.unwrap();
    other_pub.close().await.unwrap();
}
