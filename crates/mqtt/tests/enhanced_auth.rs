//! MQTT 5 authentication through the ordinary Raddle client and a real subscribed socket.
#![cfg(feature = "enhanced-auth")]
#![allow(clippy::unwrap_used)]

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Once};

use raddle::wire::{Envelope, WireMessage};
use raddle_mqtt::{
    Acceptance, AuthenticatedSession, Authenticator, Bounds, Error, MqttOptions, QoS, Route,
    Session, Source,
};
use serde::{Deserialize, Serialize};

const METHOD: &str = "raddle-fixture-auth";
const INITIAL: &str = "fixture-initial-91d6";
const REFRESH: &str = "fixture-refresh-91d6";
const DENIED: &str = "fixture-denied-91d6";
const CHALLENGE: &str = "fixture-challenge-91d6";
const PROOF: &str = "fixture-proof-91d6";
const FINAL: &str = "fixture-final-91d6";
const MARKERS: [&str; 6] = [INITIAL, REFRESH, DENIED, CHALLENGE, PROOF, FINAL];
const ID_PREFIX: &str = "raddle-auth-fixture";

struct DiagnosticAudit {
    leaking: AtomicBool,
    observed_trace: AtomicBool,
}

impl log::Log for DiagnosticAudit {
    fn enabled(&self, _metadata: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
        let message = record.args().to_string();
        if MARKERS.iter().any(|marker| {
            let rust_byte_list = format!("{:?}", marker.as_bytes());
            message.contains(marker) || message.contains(&rust_byte_list)
        }) {
            self.leaking.store(true, Ordering::Relaxed);
        }
        if message == "MQTT AUTH fixture logger control" {
            self.observed_trace.store(true, Ordering::Relaxed);
        }
    }

    fn flush(&self) {}
}

static AUDIT: DiagnosticAudit = DiagnosticAudit {
    leaking: AtomicBool::new(false),
    observed_trace: AtomicBool::new(false),
};

#[derive(Serialize, Deserialize)]
struct Order(u32);

impl WireMessage for Order {
    const NAME: &'static str = "test.mqtt-auth-order";
    const VERSION: u32 = 1;
}

#[derive(Default)]
struct Exchanges {
    started: AtomicUsize,
    challenges: AtomicUsize,
    finished: AtomicUsize,
}

struct SyntheticAuthority {
    counts: Arc<Exchanges>,
    refuse_refresh: bool,
}

impl Authenticator for SyntheticAuthority {
    fn start(&mut self) -> Result<Option<Vec<u8>>, Error> {
        let exchange = self.counts.started.fetch_add(1, Ordering::Relaxed);
        let data = match (exchange, self.refuse_refresh) {
            (0, _) => INITIAL,
            (_, true) => DENIED,
            (_, false) => REFRESH,
        };
        Ok(Some(data.as_bytes().to_vec()))
    }

    fn respond(&mut self, challenge: Option<&[u8]>) -> Result<Option<Vec<u8>>, Error> {
        if challenge != Some(CHALLENGE.as_bytes()) {
            return Err(Error::Refused);
        }
        self.counts.challenges.fetch_add(1, Ordering::Relaxed);
        Ok(Some(PROOF.as_bytes().to_vec()))
    }

    fn finish(&mut self, data: Option<&[u8]>) -> Result<(), Error> {
        if data != Some(FINAL.as_bytes()) {
            return Err(Error::Refused);
        }
        self.counts.finished.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

fn fixture_port() -> u16 {
    std::env::var("RADDLE_MQTT_AUTH_PORT")
        .unwrap()
        .parse()
        .unwrap()
}

fn source() -> Source {
    Source {
        client: "loopback-broker".into(),
        tenant: "configured-tenant".into(),
        endpoint: "orders".into(),
    }
}

async fn subscriber(id: &str, refuse_refresh: bool) -> (AuthenticatedSession, Arc<Exchanges>) {
    let counts = Arc::<Exchanges>::default();
    let session = AuthenticatedSession::connect(
        &format!("mqtt://127.0.0.1:{}", fixture_port()),
        id,
        METHOD,
        source(),
        Bounds::default(),
        SyntheticAuthority {
            counts: counts.clone(),
            refuse_refresh,
        },
    )
    .await
    .unwrap();
    (session, counts)
}

fn publisher(topic: &str) -> Session {
    Session::new(
        MqttOptions::new(
            format!("publisher-{}", uuid::Uuid::new_v4().simple()),
            "127.0.0.1",
            fixture_port(),
        ),
        source(),
        vec![Route {
            alias: "orders".into(),
            topic: topic.into(),
        }],
        Bounds::default(),
    )
    .unwrap()
}

async fn send(publisher: &mut Session, value: u32) -> Envelope {
    let envelope = Envelope::encode(&Order(value)).unwrap();
    assert_eq!(
        publisher
            .publish("orders", &envelope, QoS::AtLeastOnce, Default::default())
            .await
            .unwrap(),
        Acceptance::PubAck,
    );
    envelope
}

fn audit() {
    static INIT: Once = Once::new();
    INIT.call_once(|| {
        log::set_logger(&AUDIT).unwrap();
        log::set_max_level(log::LevelFilter::Trace);
        log::trace!("MQTT AUTH fixture logger control");
    });
}

fn assert_diagnostics() {
    assert!(
        !AUDIT.leaking.load(Ordering::Relaxed),
        "authentication data reached diagnostics"
    );
    assert!(
        AUDIT.observed_trace.load(Ordering::Relaxed),
        "TRACE diagnostics were not enabled"
    );
}

#[tokio::test]
#[ignore = "requires owned Mosquitto MQTT5 authentication plugin"]
async fn continued_auth_refreshes_same_subscribed_socket_without_losing_held_delivery() {
    audit();
    let id = format!("{ID_PREFIX}-stay");
    let topic = "raddle-fixture/continued-auth";
    let (mut receiver, counts) = subscriber(&id, false).await;
    receiver.subscribe(topic, QoS::AtLeastOnce).await.unwrap();
    let mut sender = publisher(topic);
    let original = send(&mut sender, 11).await;
    let held = receiver.receive().await.unwrap();
    assert_eq!(held.envelope().id(), original.id());
    assert_eq!(held.source(), &source());

    receiver.refresh().await.unwrap();
    receiver.complete(held).await.unwrap();
    assert_eq!(counts.started.load(Ordering::Relaxed), 2);
    assert_eq!(counts.challenges.load(Ordering::Relaxed), 2);
    assert_eq!(counts.finished.load(Ordering::Relaxed), 2);
    let later = send(&mut sender, 12).await;
    let delivered = receiver.receive().await.unwrap();
    assert_eq!(
        delivered.envelope().to_vec().unwrap(),
        later.to_vec().unwrap()
    );
    receiver.complete(delivered).await.unwrap();
    receiver.close().await.unwrap();
    sender.close().await.unwrap();
    assert_diagnostics();
}

#[tokio::test]
#[ignore = "requires owned Mosquitto MQTT5 authentication plugin"]
async fn refused_refresh_retires_old_socket_and_requires_explicit_reconnect() {
    audit();
    let id = format!("{ID_PREFIX}-replace");
    let topic = "raddle-fixture/refused-auth";
    let (mut first, refused) = subscriber(&id, true).await;
    first.subscribe(topic, QoS::AtLeastOnce).await.unwrap();
    let mut sender = publisher(topic);
    let original = send(&mut sender, 20).await;
    let held = first.receive().await.unwrap();
    assert_eq!(held.envelope().id(), original.id());
    assert!(matches!(first.refresh().await, Err(Error::Refused)));
    assert!(matches!(
        first.subscribe(topic, QoS::AtLeastOnce).await,
        Err(Error::Unresolved)
    ));
    assert_eq!(refused.started.load(Ordering::Relaxed), 2);
    assert_eq!(refused.finished.load(Ordering::Relaxed), 1);
    drop(first);

    let (mut replacement, accepted) = subscriber(&id, false).await;
    replacement
        .subscribe(topic, QoS::AtLeastOnce)
        .await
        .unwrap();
    assert!(matches!(replacement.complete(held).await, Err(Error::Lost)));
    let next = send(&mut sender, 21).await;
    let delivered = replacement.receive().await.unwrap();
    assert_eq!(delivered.envelope().id(), next.id());
    replacement.complete(delivered).await.unwrap();
    replacement.close().await.unwrap();
    sender.close().await.unwrap();
    assert_eq!(accepted.started.load(Ordering::Relaxed), 1);
    assert_diagnostics();
}
