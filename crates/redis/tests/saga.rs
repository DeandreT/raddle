//! Typed saga lifecycle against a disposable Redis server.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use raddle_redis::{MultiplexedConnection, SagaError, SagaStore};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Order {
    count: u32,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Shipment {
    shipped: bool,
}

async fn connection() -> MultiplexedConnection {
    let options = redis::AsyncConnectionConfig::new()
        .set_connection_timeout(Duration::from_secs(3))
        .set_response_timeout(Duration::from_secs(3));
    redis::Client::open(std::env::var("RADDLE_REDIS_URL").unwrap())
        .unwrap()
        .get_multiplexed_async_connection_with_config(&options)
        .await
        .unwrap()
}

fn mapping<S: Serialize + DeserializeOwned>(
    connection: MultiplexedConnection,
    prefix: &str,
    kind: &str,
) -> SagaStore<S, u32> {
    let namespace = format!("{prefix}:{kind}");
    SagaStore::from_connection(connection, Duration::from_secs(3), move |tenant, id| {
        let scope = match tenant {
            Some(tenant) => format!("tenant:{}:{tenant}", tenant.len()),
            None => "unscoped".to_owned(),
        };
        format!("{namespace}:{scope}:{id}")
    })
    .unwrap()
}

#[tokio::test]
#[ignore = "requires a disposable real Redis fixture"]
async fn typed_sagas_fence_two_clients_and_isolate_configured_scopes() {
    let (left, right) = tokio::join!(connection(), connection());
    let prefix = uuid::Uuid::new_v4().simple().to_string();
    let orders_a = mapping::<Order>(left, &prefix, "orders");
    let orders_b = mapping::<Order>(right.clone(), &prefix, "orders");
    let shipments = mapping::<Shipment>(right, &prefix, "shipments");
    let id = 42;
    let tenant = Some("north");
    let other_tenant = Some("south");

    assert!(orders_a.load(tenant, &id).await.unwrap().is_none());
    let (a, b) = tokio::join!(
        orders_a.create(tenant, &id, Order { count: 7 }),
        orders_b.create(tenant, &id, Order { count: 99 }),
    );
    let initial_count = match (a, b) {
        (Ok(winner), Err(SagaError::AlreadyExists)) => {
            assert_eq!(winner.revision(), 1);
            assert_eq!(winner.state().count, 7);
            7
        }
        (Err(SagaError::AlreadyExists), Ok(winner)) => {
            assert_eq!(winner.revision(), 1);
            assert_eq!(winner.state().count, 99);
            99
        }
        _ => panic!("expected one create and one explicit conflict"),
    };
    println!("two independent connections: one revision-1 create, one conflict");

    let tenant_control = orders_a
        .create(other_tenant, &id, Order { count: 300 })
        .await
        .unwrap();
    let type_control = shipments
        .create(tenant, &id, Shipment { shipped: true })
        .await
        .unwrap();
    assert!(orders_b.load(None, &id).await.unwrap().is_none());

    let mut current = orders_a.load(tenant, &id).await.unwrap().unwrap();
    let mut stale = orders_b.load(tenant, &id).await.unwrap().unwrap();
    for snapshot in [&current, &stale] {
        assert_eq!(snapshot.revision(), 1);
        assert_eq!(snapshot.state().count, initial_count);
    }

    current.state_mut().count += 1;
    current.save().await.unwrap();
    assert_eq!(current.revision(), 2);
    stale.state_mut().count = 1000;
    assert!(matches!(stale.save().await, Err(SagaError::StaleRevision)));
    assert!(matches!(
        stale.complete().await,
        Err(SagaError::StaleRevision)
    ));
    assert_eq!(stale.revision(), 1);
    let mut before_completion = orders_b.load(tenant, &id).await.unwrap().unwrap();
    assert_eq!(before_completion.revision(), 2);
    assert_eq!(before_completion.state(), current.state());
    println!("revision 2 committed; revision-1 update and completion both refused");

    current.complete().await.unwrap();
    assert!(orders_b.load(tenant, &id).await.unwrap().is_none());
    before_completion.state_mut().count = 2000;
    assert!(matches!(
        before_completion.save().await,
        Err(SagaError::Missing)
    ));
    before_completion.complete().await.unwrap();
    assert!(orders_a.load(tenant, &id).await.unwrap().is_none());
    println!("completion deleted the saga; old save refused, repeated completion succeeded");

    let replacement = orders_b
        .create(tenant, &id, Order { count: 11 })
        .await
        .unwrap();
    assert_eq!(replacement.revision(), 1);
    assert!(matches!(stale.save().await, Err(SagaError::StaleRevision)));
    assert!(matches!(
        stale.complete().await,
        Err(SagaError::StaleRevision)
    ));
    let reloaded = orders_a.load(tenant, &id).await.unwrap().unwrap();
    assert_eq!(reloaded.revision(), 1);
    assert_eq!(reloaded.state(), &Order { count: 11 });
    replacement.complete().await.unwrap();
    println!("explicit new instance at revision 1 remained fenced from the old revision-1 handle");

    let other = orders_b.load(other_tenant, &id).await.unwrap().unwrap();
    assert_eq!(other.revision(), 1);
    assert_eq!(other.state(), &Order { count: 300 });
    let other = shipments.load(tenant, &id).await.unwrap().unwrap();
    assert_eq!(other.revision(), 1);
    assert_eq!(other.state(), &Shipment { shipped: true });
    assert!(orders_b.load(None, &id).await.unwrap().is_none());
    tenant_control.complete().await.unwrap();
    type_control.complete().await.unwrap();
    println!("same ID in another tenant and another mapped type unaffected; unscoped read absent");
}
