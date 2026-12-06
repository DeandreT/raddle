//! Named broker selection with caller-owned connections to two independent servers.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use raddle::wire::{Envelope, WireMessage};
use raddle_redis::{
    AckMode, Broker, Clients, Config, Durability, Error, GroupStart, Ownership, Route, Source,
};
use redis::aio::MultiplexedConnection;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct Order(u32);

impl WireMessage for Order {
    const NAME: &'static str = "test.order";
    const VERSION: u32 = 1;
}

async fn connection(variable: &str) -> MultiplexedConnection {
    redis::Client::open(std::env::var(variable).unwrap())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap()
}

async fn client_id(connection: &mut MultiplexedConnection) -> u64 {
    redis::cmd("CLIENT")
        .arg("ID")
        .query_async(connection)
        .await
        .unwrap()
}

#[tokio::test]
#[ignore = "requires two independent disposable Redis fixture servers"]
async fn identical_streams_and_groups_are_isolated_by_named_tenant_binding() {
    let mut north_connection = connection("RADDLE_REDIS_URL").await;
    let mut south_connection = connection("RADDLE_REDIS_SECOND_URL").await;
    let north_client = client_id(&mut north_connection).await;
    let south_client = client_id(&mut south_connection).await;
    let stream = format!("orders-{}", uuid::Uuid::new_v4().simple());
    let routes = || {
        vec![Route {
            alias: "orders".into(),
            stream: stream.clone(),
        }]
    };
    let config = Config {
        durability: Durability::Volatile,
        ..Config::default()
    };
    let north = Broker::from_connection(north_connection.clone(), config.clone(), routes())
        .await
        .unwrap();
    let south = Broker::from_connection(south_connection.clone(), config, routes())
        .await
        .unwrap();
    let clients = Clients::new(vec![
        ("regional".into(), "north".into(), north),
        ("regional".into(), "south".into(), south),
    ])
    .unwrap();
    assert!(clients.get("regional", "unconfigured").is_err());

    let mut published = Vec::new();
    for (tenant, other, number) in [("north", "south", 1), ("south", "north", 2)] {
        let bus = clients.get("regional", tenant).unwrap();
        let receiver = bus
            .receiver(
                "orders",
                "workers",
                Source {
                    client: "regional".into(),
                    tenant: tenant.into(),
                    endpoint: "orders".into(),
                },
                Ownership::Owned,
                GroupStart::Beginning,
            )
            .await
            .unwrap();
        let message = Envelope::encode(&Order(number))
            .unwrap()
            .with_header("tenant".into(), other.into())
            .unwrap();
        let receipt = bus.send("orders", &message).await.unwrap();
        published.push((receiver, tenant, message.id(), receipt.id));
    }

    for (mut receiver, tenant, message, entry) in published {
        let wait = Duration::from_secs(1);
        let reclaim_after = Duration::from_secs(30);
        let mut page = receiver.receive(2, wait, reclaim_after).await.unwrap();
        assert_eq!(page.len(), 1, "{tenant} received only its own original");
        let mut held = page.pop().unwrap();
        assert_eq!(held.id(), entry);
        assert_eq!(held.source().tenant, tenant);
        assert_eq!(held.source().client, "regional");
        let decoded = held.decode().unwrap();
        assert_eq!(decoded.id(), message);
        assert_ne!(decoded.headers().get("tenant").unwrap(), tenant);
        held.complete().await.unwrap();
        assert!(receiver.pending(1).await.unwrap().is_empty());
        assert!(
            receiver
                .receive(1, Duration::from_millis(100), reclaim_after)
                .await
                .unwrap()
                .is_empty()
        );
    }

    drop(clients);
    assert_eq!(client_id(&mut north_connection).await, north_client);
    assert_eq!(client_id(&mut south_connection).await, south_client);
    println!(
        "same stream and group on independent servers; configured tenant over inbound header; \
         settled only local original; caller-owned connections retained"
    );
}

#[tokio::test]
#[ignore = "requires a disposable Redis fixture without the XACKDEL command"]
async fn unavailable_ack_delete_refuses_startup_and_retain_keeps_the_body() {
    let mut external = connection("RADDLE_REDIS_NO_XACKDEL_URL").await;
    let stream = format!("capability-{}", uuid::Uuid::new_v4().simple());
    let routes = vec![Route {
        alias: "orders".into(),
        stream: stream.clone(),
    }];
    let config = Config {
        durability: Durability::Volatile,
        ..Config::default()
    };
    assert!(matches!(
        Broker::from_connection(
            external.clone(),
            Config {
                acknowledgement: AckMode::DeleteWhenAcknowledged,
                ..config.clone()
            },
            routes.clone(),
        )
        .await,
        Err(Error::Unsupported)
    ));
    let broker = Broker::from_connection(external.clone(), config, routes)
        .await
        .unwrap();
    assert!(!broker.capabilities().atomic_ack_delete);
    let mut receiver = broker
        .receiver(
            "orders",
            "workers",
            Source {
                client: "fixture".into(),
                tenant: "trusted".into(),
                endpoint: "orders".into(),
            },
            Ownership::Owned,
            GroupStart::Beginning,
        )
        .await
        .unwrap();
    let original = Envelope::encode(&Order(3)).unwrap();
    broker.send("orders", &original).await.unwrap();
    let mut held = receiver
        .receive(1, Duration::from_secs(1), Duration::from_secs(30))
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(held.decode().unwrap().id(), original.id());
    held.complete().await.unwrap();
    assert!(receiver.pending(1).await.unwrap().is_empty());
    let retained: usize = redis::cmd("XLEN")
        .arg(&stream)
        .query_async(&mut external)
        .await
        .unwrap();
    assert_eq!(retained, 1);
    println!(
        "missing XACKDEL refused deletion mode; explicit retain mode acknowledged without deletion"
    );
}
