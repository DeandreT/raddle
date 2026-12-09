//! Live replay and cursor isolation using Raddle's public client API.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use raddle::transport::Transport;
use raddle::wire::{Envelope, WireMessage};
use raddle_pulsar::{
    Connection, Error, InitialPosition, Receiver, ReplayBound, ReplayMessageId, ReplayRange, Topic,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio::time::{sleep, timeout};
use url::{Host, Url};
use uuid::Uuid;

#[cfg(feature = "handler-replay")]
#[path = "bounded_replay/handlers.rs"]
mod handlers;

#[cfg(feature = "handler-tail")]
#[path = "hot_tail/live.rs"]
mod hot_tail;

#[cfg(feature = "hosted-tail")]
#[path = "hot_tail/policy.rs"]
mod hot_tail_policy;

const WAIT: Duration = Duration::from_secs(10);
const LIVE: &str = "durable-live";

#[derive(Serialize, Deserialize)]
struct Event(u32);

impl WireMessage for Event {
    const NAME: &'static str = "fixture.pulsar-replay";
    const VERSION: u32 = 1;
}

struct Fixture {
    topic: Topic,
    admin: reqwest::Client,
    admin_topic: Url,
}

impl Fixture {
    async fn new() -> (Self, Connection) {
        let admin_url =
            Url::parse(&std::env::var("RADDLE_PULSAR_TEST_ADMIN_URL").unwrap()).unwrap();
        assert_eq!(admin_url.scheme(), "http");
        assert!(matches!(admin_url.host(), Some(Host::Ipv4(host)) if host.is_loopback()));
        let uri = std::env::var("RADDLE_PULSAR_TEST_URI").unwrap();
        assert!(uri.starts_with("pulsar://127.0.0.1:"));
        let namespace = std::env::var("RADDLE_PULSAR_TEST_NAMESPACE").unwrap();
        assert!(namespace.starts_with("public/"));
        let path = format!("{namespace}/replay-{}", Uuid::new_v4().simple());
        let topic = Topic::try_new(&format!("persistent://{path}")).unwrap();
        let admin_topic = admin_url
            .join(&format!("/admin/v2/persistent/{path}/"))
            .unwrap();
        let admin = reqwest::Client::builder()
            .timeout(WAIT)
            .no_proxy()
            .build()
            .unwrap();
        let connection = Connection::connect(&uri).await.unwrap();
        (
            Self {
                topic,
                admin,
                admin_topic,
            },
            connection,
        )
    }

    async fn get(&self, resource: &str) -> Value {
        self.admin
            .get(self.admin_topic.join(resource).unwrap())
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap()
    }

    async fn last_position(&self) -> (u64, u64) {
        let id = self.get("lastMessageId").await;
        (
            id["ledgerId"].as_u64().unwrap(),
            id["entryId"].as_u64().unwrap(),
        )
    }

    async fn subscriptions(&self) -> Map<String, Value> {
        self.get("stats?getPreciseBacklog=true").await["subscriptions"]
            .as_object()
            .unwrap()
            .clone()
    }

    async fn wait_for_subscriptions(&self, ready: impl Fn(&Map<String, Value>) -> bool) {
        timeout(WAIT, async {
            loop {
                if ready(&self.subscriptions().await) {
                    break;
                }
                sleep(Duration::from_millis(40)).await;
            }
        })
        .await
        .unwrap();
    }

    async fn live_ack_state(&self) -> (String, String) {
        let stats = self.get("internalStats").await;
        let cursor = &stats["cursors"][LIVE];
        (
            cursor["markDeletePosition"].as_str().unwrap().to_owned(),
            cursor["individuallyDeletedMessages"]
                .as_str()
                .unwrap()
                .to_owned(),
        )
    }
}

fn assert_position(id: ReplayMessageId, broker: (u64, u64)) {
    assert_eq!(
        (id.ledger_id, id.entry_id, id.batch_index),
        (broker.0, broker.1, None)
    );
}

async fn expect_live(receiver: &mut Receiver, envelope: &Envelope, ack: bool) {
    let held = receiver.receive(WAIT).await.unwrap().unwrap();
    assert_eq!(
        held.decode().unwrap().to_vec().unwrap(),
        envelope.to_vec().unwrap()
    );
    if ack {
        held.complete().await.unwrap();
    }
}

#[tokio::test]
#[ignore = "requires a disposable loopback Pulsar broker and namespace with retention"]
async fn replay_stops_at_broker_snapshot_and_leaves_named_cursor_intact() {
    let (fixture, connection) = Fixture::new().await;
    let topic = &fixture.topic;
    let publisher = connection.publisher("orders", topic).await.unwrap();
    let mut live = connection
        .receiver(topic, LIVE, InitialPosition::Earliest)
        .await
        .unwrap();
    let history = [1, 2, 3].map(|value| Envelope::encode(&Event(value)).unwrap());
    let mut positions = Vec::new();
    for envelope in &history {
        publisher.publish("orders", envelope).await.unwrap();
        positions.push(fixture.last_position().await);
    }
    expect_live(&mut live, &history[0], true).await;
    expect_live(&mut live, &history[1], false).await;
    expect_live(&mut live, &history[2], true).await;
    fixture
        .wait_for_subscriptions(|subs| subs[LIVE]["msgBacklog"] == 1)
        .await;
    let ack_state = fixture.live_ack_state().await;
    assert_eq!(
        ack_state.0,
        format!("{}:{}", positions[0].0, positions[0].1)
    );
    assert_ne!(ack_state.1, "[]");

    let mut replay = connection.replay(topic).await.unwrap();
    let boundary = replay.end_message_id().unwrap();
    assert_position(boundary, positions[2]);
    let subs = fixture.subscriptions().await;
    assert_eq!(subs.len(), 2);
    let (reader_name, reader) = subs.iter().find(|(name, _)| name.as_str() != LIVE).unwrap();
    assert_eq!(reader["durable"], false);
    assert_eq!(subs[LIVE]["durable"], true);
    println!(
        "live={LIVE}, non-durable reader={reader_name}, boundary={boundary:?}, live ACK state={ack_state:?}"
    );

    let late = Envelope::encode(&Event(4)).unwrap();
    publisher.publish("orders", &late).await.unwrap();
    let late_id = fixture.last_position().await;
    assert!(late_id > positions[2]);

    for (envelope, position) in history.iter().zip(positions) {
        let replayed = replay.read_next().await.unwrap().unwrap();
        assert_eq!(replayed.topic(), topic.as_str());
        assert_position(replayed.message_id(), position);
        assert_eq!(
            replayed.decode().unwrap().to_vec().unwrap(),
            envelope.to_vec().unwrap()
        );
        println!("replayed broker ID {:?}", replayed.message_id());
    }
    assert!(replay.read_next().await.unwrap().is_none());
    assert_eq!(replay.end_message_id(), Some(boundary));
    fixture
        .wait_for_subscriptions(|subs| subs.len() == 1 && subs[LIVE]["msgBacklog"] == 2)
        .await;
    assert_eq!(fixture.live_ack_state().await, ack_state);

    live.close().await.unwrap();
    let mut live = connection
        .receiver(topic, LIVE, InitialPosition::Latest)
        .await
        .unwrap();
    expect_live(&mut live, &history[1], true).await;
    expect_live(&mut live, &late, true).await;
    fixture
        .wait_for_subscriptions(|subs| {
            subs[LIVE]["msgBacklog"] == 0 && subs[LIVE]["unackedMessages"] == 0
        })
        .await;
    assert!(
        live.receive(Duration::from_millis(200))
            .await
            .unwrap()
            .is_none()
    );
    println!(
        "excluded later broker ID {late_id:?}; original cursor and selective ACKs preserved across reopen"
    );
    live.close().await.unwrap();
    publisher.close().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a disposable loopback Pulsar broker and namespace with retention"]
async fn replay_finishes_on_empty_and_without_a_later_message() {
    let (fixture, connection) = Fixture::new().await;
    let topic = &fixture.topic;
    let publisher = connection.publisher("orders", topic).await.unwrap();
    let mut empty = connection.replay(topic).await.unwrap();
    assert_eq!(empty.end_message_id(), None);
    assert!(empty.read_next().await.unwrap().is_none());
    fixture.wait_for_subscriptions(Map::is_empty).await;

    let envelope = Envelope::encode(&Event(1)).unwrap();
    publisher.publish("orders", &envelope).await.unwrap();
    assert!(empty.read_next().await.unwrap().is_none());
    let mut replay = connection.replay(topic).await.unwrap();
    let last = replay.read_next().await.unwrap().unwrap();
    assert_eq!(Some(last.message_id()), replay.end_message_id());
    assert_eq!(
        last.decode().unwrap().to_vec().unwrap(),
        envelope.to_vec().unwrap()
    );
    assert!(
        timeout(Duration::from_secs(2), replay.read_next())
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    fixture.wait_for_subscriptions(Map::is_empty).await;

    let abandoned = connection.replay(topic).await.unwrap();
    assert_eq!(fixture.subscriptions().await.len(), 1);
    drop(abandoned);
    fixture.wait_for_subscriptions(Map::is_empty).await;
    println!(
        "empty snapshot stayed empty, end required no new publish, and dropping a replay removed its reader"
    );
    publisher.close().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a disposable loopback Pulsar broker and namespace with retention"]
async fn replay_rejects_explicit_bounds_on_a_single_partition_topic() {
    let (fixture, connection) = Fixture::new().await;
    fixture
        .admin
        .put(fixture.admin_topic.join("partitions").unwrap())
        .json(&1)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let range = ReplayRange {
        from: Some(ReplayBound::PublishTime(std::time::UNIX_EPOCH)),
        to: None,
    };
    assert!(matches!(
        connection.replay_range(&fixture.topic, range).await,
        Err(Error::Invalid(_))
    ));
    let mut empty = connection.replay(&fixture.topic).await.unwrap();
    assert!(empty.end_message_id().is_none());
    assert!(empty.partition_end_message_ids().is_empty());
    assert!(empty.read_next().await.unwrap().is_none());
}
