//! Live single-topic creation and cursor checks. Admin HTTP observes the broker
//! cursor; every publication, subscription and ACK uses Raddle's public API.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle_pulsar::{Connection, InitialPosition, Receiver, Topic};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::time::{sleep, timeout};
use url::{Host, Url};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(10);

#[derive(Serialize, Deserialize)]
struct Event(u32);

impl WireMessage for Event {
    const NAME: &'static str = "fixture.pulsar-event";
    const VERSION: u32 = 1;
}

#[test]
fn topic_requires_a_fully_qualified_persistent_name() {
    let name = "persistent://public/fixture/orders";
    assert_eq!(Topic::try_new(name).unwrap().as_str(), name);
    for name in [
        "orders",
        "persistent://public/orders",
        "persistent://public//orders",
        "non-persistent://public/fixture/orders",
        "persistent://public/fixture/.*",
        "persistent://public/fixture/orders/extra",
    ] {
        assert!(Topic::try_new(name).is_err(), "{name}");
    }
    assert_eq!(InitialPosition::default(), InitialPosition::Latest);
}

async fn expect(receiver: &mut Receiver, envelope: &Envelope, value: u32, ack: bool) {
    let held = receiver.receive(WAIT).await.unwrap().unwrap();
    let actual = held.decode().unwrap();
    assert_eq!(actual.id(), envelope.id());
    assert_eq!(actual.to_vec().unwrap(), envelope.to_vec().unwrap());
    assert_eq!(actual.decode::<Event>().unwrap().0, value);
    if ack {
        held.complete().await.unwrap();
    }
}

async fn wait_for_ack(client: &reqwest::Client, stats: &Url, subscription: &str) {
    timeout(WAIT, async {
        loop {
            let stats: Value = client
                .get(stats.clone())
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            let cursor = &stats["subscriptions"][subscription];
            if cursor["msgBacklog"].as_u64() == Some(0)
                && cursor["unackedMessages"].as_u64() == Some(0)
            {
                return;
            }
            sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires a disposable loopback Pulsar broker and namespace with retention"]
async fn subscription_initial_position() {
    let admin = Url::parse(&std::env::var("RADDLE_PULSAR_TEST_ADMIN_URL").unwrap()).unwrap();
    assert_eq!(admin.scheme(), "http");
    assert!(matches!(admin.host(), Some(Host::Ipv4(host)) if host.is_loopback()));
    let uri = std::env::var("RADDLE_PULSAR_TEST_URI").unwrap();
    assert!(uri.starts_with("pulsar://127.0.0.1:"));
    let namespace = std::env::var("RADDLE_PULSAR_TEST_NAMESPACE").unwrap();
    assert!(namespace.starts_with("public/"));
    let suffix = Uuid::new_v4().simple();
    let path = format!("{namespace}/orders-{suffix}");
    let topic = Topic::try_new(&format!("persistent://{path}")).unwrap();
    let earliest = format!("early-{suffix}");
    let latest = format!("late-{suffix}");
    let stats = admin
        .join(&format!(
            "/admin/v2/persistent/{path}/stats?getPreciseBacklog=true"
        ))
        .unwrap();
    let admin = reqwest::Client::builder()
        .timeout(WAIT)
        .no_proxy()
        .build()
        .unwrap();
    let connection = Connection::connect(&uri).await.unwrap();
    let publisher = connection.publisher("orders", &topic).await.unwrap();
    let [first, second, live, while_closed, after_reopen] =
        [1, 2, 3, 4, 5].map(|value| Envelope::encode(&Event(value)).unwrap());

    assert_eq!(
        publisher.publish("unknown", &first).await,
        Err(TransportError::Rejected)
    );
    publisher.publish("orders", &first).await.unwrap();
    publisher.publish("orders", &second).await.unwrap();

    let mut late = connection
        .receiver(&topic, &latest, InitialPosition::default())
        .await
        .unwrap();
    let mut early = connection
        .receiver(&topic, &earliest, InitialPosition::Earliest)
        .await
        .unwrap();
    expect(&mut early, &first, 1, true).await;
    expect(&mut early, &second, 2, true).await;
    wait_for_ack(&admin, &stats, &earliest).await;
    assert!(
        late.receive(Duration::from_millis(200))
            .await
            .unwrap()
            .is_none()
    );
    println!("creation: Earliest consumed pre-existing 1,2; default Latest had no backlog");

    publisher.publish("orders", &live).await.unwrap();
    expect(&mut early, &live, 3, false).await;
    expect(&mut late, &live, 3, true).await;
    wait_for_ack(&admin, &stats, &latest).await;
    early.close().await.unwrap();
    late.close().await.unwrap();
    publisher.publish("orders", &while_closed).await.unwrap();
    drop(connection);

    let reopened = Connection::connect(&uri).await.unwrap();
    let mut early = reopened
        .receiver(&topic, &earliest, InitialPosition::Latest)
        .await
        .unwrap();
    let mut late = reopened
        .receiver(&topic, &latest, InitialPosition::Earliest)
        .await
        .unwrap();
    expect(&mut early, &live, 3, true).await;
    expect(&mut early, &while_closed, 4, true).await;
    expect(&mut late, &while_closed, 4, true).await;
    wait_for_ack(&admin, &stats, &earliest).await;
    wait_for_ack(&admin, &stats, &latest).await;
    println!(
        "reopen with swapped positions: Earliest resumed at unacked 3, then 4; Latest resumed at 4"
    );

    publisher.publish("orders", &after_reopen).await.unwrap();
    expect(&mut early, &after_reopen, 5, true).await;
    expect(&mut late, &after_reopen, 5, true).await;
    wait_for_ack(&admin, &stats, &earliest).await;
    wait_for_ack(&admin, &stats, &latest).await;
    println!(
        "both reopened subscriptions consumed live 5; broker reports zero backlog and unacked messages"
    );
    early.close().await.unwrap();
    late.close().await.unwrap();
    publisher.close().await.unwrap();
}
