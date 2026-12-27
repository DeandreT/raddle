use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::time::Duration;

use raddle::wire::Envelope;
use raddle_mqtt::{Acceptance, Bounds, Error, MqttOptions, PublishOptions, QoS, Session};
use uuid::Uuid;

use super::{Order, port, routes, source};

fn persistent_session(client: &str, prefix: &str, port: u16) -> Session {
    let mut options = MqttOptions::new(client, "127.0.0.1", port);
    options
        .set_clean_start(false)
        .set_session_expiry_interval(Some(300));
    Session::new(
        options,
        source("configured-tenant"),
        routes(prefix),
        Bounds {
            timeout: Duration::from_secs(12),
            prefetch: 4,
            ..Default::default()
        },
    )
    .unwrap()
}

async fn restart_owned_broker() -> u16 {
    tokio::task::spawn_blocking(|| {
        let path = std::env::var("RADDLE_MQTT_RESTART_CONTROL").unwrap();
        let mut control = UnixStream::connect(path).unwrap();
        control
            .set_read_timeout(Some(Duration::from_secs(120)))
            .unwrap();
        control
            .set_write_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        control.write_all(b"restart\n").unwrap();
        let mut response = String::new();
        BufReader::new(control).read_line(&mut response).unwrap();
        response
            .strip_prefix("ready:")
            .unwrap()
            .trim_end()
            .parse()
            .unwrap()
    })
    .await
    .unwrap()
}

#[tokio::test]
#[ignore = "requires a disposable persisted Mosquitto MQTT5 broker and its restart hook"]
async fn persisted_qos1_redelivers_held_original_to_the_same_client_after_restart() {
    let prefix = format!("t{}", Uuid::new_v4().simple());
    let topic = format!("{prefix}/orders");
    let client = format!("{prefix}-consumer");
    let mut old = persistent_session(&client, &prefix, port());
    old.subscribe(&topic, QoS::AtLeastOnce).await.unwrap();
    let original = Envelope::encode(&Order(17)).unwrap();
    let mut publisher = persistent_session(&format!("{prefix}-producer"), &prefix, port());
    let options = PublishOptions {
        user_properties: vec![("tenant-id".into(), "foreign".into())],
        ..Default::default()
    };
    assert_eq!(
        publisher
            .publish("orders", &original, QoS::AtLeastOnce, options)
            .await
            .unwrap(),
        Acceptance::PubAck,
    );
    publisher.close().await.unwrap();
    let wait = Duration::from_secs(12);
    let mut held = old.receive(1, wait).await.unwrap().remove(0);
    assert_eq!(held.raw(), original.to_vec().unwrap());
    assert_eq!(held.qos(), QoS::AtLeastOnce);
    assert!(!held.duplicate() && !held.retained());
    println!("initial_qos1_held=true puback_not_submitted=true");
    let resumed_port = restart_owned_broker().await;
    drop(old);

    let mut resumed = persistent_session(&client, &prefix, resumed_port);
    assert!(matches!(
        resumed.complete(&mut held).await,
        Err(Error::Lost)
    ));
    // No SUBSCRIBE after restart: deliver the persisted subscription's in-flight
    // original, not a new delivery to a newly configured consumer.
    let mut recovered = resumed.receive(1, wait).await.unwrap().remove(0);
    assert_eq!(recovered.raw(), held.raw());
    assert_eq!(recovered.decode().unwrap().id(), original.id());
    assert_eq!(recovered.topic(), topic.as_bytes());
    assert_eq!(recovered.source().tenant, "configured-tenant");
    assert_eq!(recovered.qos(), QoS::AtLeastOnce);
    assert!(recovered.duplicate() && !recovered.retained());
    resumed.complete(&mut recovered).await.unwrap();
    resumed.close().await.unwrap();
    let mut observer = persistent_session(&client, &prefix, resumed_port);
    assert!(
        observer
            .receive(1, Duration::from_millis(750))
            .await
            .unwrap()
            .is_empty()
    );
    observer.close().await.unwrap();
    println!(
        "persisted_subscription_reused=true stale_local_receipt_refused=true redelivered_same_original=true native_dup=true completed_then_empty=true"
    );
}
