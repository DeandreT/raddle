//! Two isolated, password-protected Mosquitto brokers over TLS and secure WebSocket.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use raddle::wire::{Envelope, WireMessage};
use raddle_mqtt::{
    Acceptance, Bounds, Clients, Error, MqttOptions, NetworkTransport, PublishOptions, QoS, Route,
    Session, Source,
};
use serde::{Deserialize, Serialize};

const WAIT: Duration = Duration::from_secs(5);
const QOS: QoS = QoS::AtLeastOnce;
const PASSWORD: &str = "fixture-password";

#[derive(Serialize, Deserialize)]
struct Order(u32);

impl WireMessage for Order {
    const NAME: &'static str = "test.secure-order";
    const VERSION: u32 = 1;
}

fn session(options: MqttOptions, tenant: &str) -> Session {
    Session::new(
        options,
        Source {
            client: "regional".into(),
            tenant: tenant.into(),
            endpoint: "orders".into(),
        },
        [("orders", "shared/orders"), ("reply", "shared/reply")]
            .map(|(alias, topic)| Route {
                alias: alias.into(),
                topic: topic.into(),
            })
            .into(),
        Bounds {
            timeout: WAIT,
            ..Bounds::default()
        },
    )
    .unwrap()
}

#[tokio::test]
#[ignore = "requires two disposable Mosquitto brokers with fixture TLS and WSS listeners"]
async fn tls_and_wss_tenants_keep_their_own_custody_and_fence_denied_credentials() {
    let tls_port = std::env::var("RADDLE_MQTT_TLS_PORT")
        .unwrap()
        .parse()
        .unwrap();
    let wss_port = std::env::var("RADDLE_MQTT_WSS_PORT")
        .unwrap()
        .parse()
        .unwrap();
    let ca = std::fs::read(std::env::var("RADDLE_MQTT_CA_FILE").unwrap()).unwrap();
    let mut north = MqttOptions::new("transport-fixture-north", "127.0.0.1", tls_port);
    north
        .set_transport(NetworkTransport::tls(ca.clone(), None, None))
        .set_credentials("fixture-user", PASSWORD)
        .set_clean_start(false)
        .set_session_expiry_interval(Some(60));
    let mut south = MqttOptions::new(
        "transport-fixture-south",
        format!("wss://127.0.0.1:{wss_port}/mqtt"),
        wss_port,
    );
    south
        .set_transport(NetworkTransport::wss(ca, None, None))
        .set_credentials("fixture-user", PASSWORD);
    let mut clients = Clients::new(vec![
        (
            "regional".into(),
            "north".into(),
            session(north.clone(), "north"),
        ),
        ("regional".into(), "south".into(), session(south, "south")),
    ])
    .unwrap();
    assert!(clients.get_mut("regional", "unknown").is_err());
    let sessions = [("north", "south", 1), ("south", "north", 2)];
    for (tenant, _, _) in sessions {
        clients
            .get_mut("regional", tenant)
            .unwrap()
            .subscribe("shared/+", QOS)
            .await
            .unwrap();
    }
    let mut published = Vec::new();
    for (tenant, wrong, value) in sessions {
        let original = Envelope::encode(&Order(value)).unwrap();
        let client = clients.get_mut("regional", tenant).unwrap();
        assert_eq!(
            client
                .publish(
                    "orders",
                    &original,
                    QOS,
                    PublishOptions {
                        reply_alias: Some("reply".into()),
                        correlation: Some(vec![1, 2, 3]),
                        user_properties: vec![("tenant-id".into(), wrong.into())],
                        ..PublishOptions::default()
                    }
                )
                .await
                .unwrap(),
            Acceptance::PubAck
        );
        published.push((tenant, original.id()));
    }
    for (tenant, original) in published {
        let client = clients.get_mut("regional", tenant).unwrap();
        let mut page = client.receive(2, Duration::from_millis(300)).await.unwrap();
        assert_eq!(page.len(), 1);
        let mut held = page.pop().unwrap();
        assert_eq!(held.decode().unwrap().id(), original);
        assert_eq!(held.source().tenant, tenant);
        assert_eq!(held.topic(), b"shared/orders");
        assert_ne!(held.user_properties()[0].1, tenant);
        let reply = Envelope::encode(&Order(3)).unwrap();
        client.respond(&held, "reply", &reply, QOS).await.unwrap();
        client.complete(&mut held).await.unwrap();
        let mut observed = client.receive(1, WAIT).await.unwrap().pop().unwrap();
        assert_eq!(observed.topic(), b"shared/reply");
        assert_eq!(observed.decode().unwrap().id(), reply.id());
        client.complete(&mut observed).await.unwrap();
    }

    let client = clients.get_mut("regional", "north").unwrap();
    client
        .refresh_credentials("fixture-user".into(), "denied-fixture-token".into(), None)
        .unwrap();
    let next = Envelope::encode(&Order(4)).unwrap();
    assert!(matches!(
        client
            .publish("orders", &next, QOS, PublishOptions::default())
            .await,
        Err(Error::Refused)
    ));
    assert!(client.is_unresolved());
    *client = session(north, "north");
    assert_eq!(
        client
            .publish("orders", &next, QOS, PublishOptions::default())
            .await
            .unwrap(),
        Acceptance::PubAck
    );
    let mut resumed = client.receive(1, WAIT).await.unwrap().pop().unwrap();
    assert_eq!(resumed.decode().unwrap().id(), next.id());
    client.complete(&mut resumed).await.unwrap();
    drop(resumed);
    assert!(
        client
            .receive(1, Duration::from_millis(150))
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        clients
            .close()
            .await
            .into_iter()
            .all(|result| result.is_ok())
    );
    println!(
        "TLS and WSS PubAck; isolated tenant and named reply topics; explicit denial fenced the session and replacement resumed its persisted subscription"
    );
}
