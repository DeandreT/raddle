//! Independent Azure Blob clients against an admitted loopback Azurite fixture.
#![allow(clippy::unwrap_used)]

use std::{
    net::SocketAddr,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use raddle::SubscriptionName;
use raddle_azure_blob::{Container, Credentials, Documents, Error, Sagas};
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize)]
struct Order {
    id: String,
    quantity: u32,
}

fn order(quantity: u32) -> Order {
    Order {
        id: "same-id".into(),
        quantity,
    }
}

fn identity(order: &Order) -> &str {
    &order.id
}

#[tokio::test]
#[ignore = "requires task-owned loopback Azurite"]
async fn azurite_tenant_documents_and_sagas_use_exact_container_and_etags() {
    let address: SocketAddr = std::env::var("RADDLE_AZURITE_ADDR")
        .unwrap()
        .parse()
        .unwrap();
    assert!(address.ip().is_loopback());
    let key = std::env::var("RADDLE_AZURITE_TEST_KEY").unwrap();
    let endpoint = format!("http://{address}/raddleblob");
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let container = format!("storage-{stamp}");
    let client = || {
        Container::new(
            &endpoint,
            &container,
            Credentials::shared_key("raddleblob", &key).unwrap(),
            Duration::from_secs(5),
            4096,
        )
        .unwrap()
    };
    let collection = || SubscriptionName::try_new("orders").unwrap();
    let documents = Documents::new(client(), collection(), identity);
    assert!(matches!(
        documents.load("north", "same-id").await,
        Err(Error::ContainerMissing)
    ));
    assert!(matches!(
        documents.store("north", &order(1)).await,
        Err(Error::ContainerMissing)
    ));
    assert!(matches!(
        documents.delete("north", "same-id").await,
        Err(Error::ContainerMissing)
    ));
    client().create_container().await.unwrap();
    assert!(documents.load("north", "same-id").await.unwrap().is_none());
    assert!(!documents.delete("north", "same-id").await.unwrap());
    documents.store("north", &order(11)).await.unwrap();
    documents.store("south", &order(22)).await.unwrap();
    let observer = Documents::new(client(), collection(), identity);
    assert_eq!(
        observer
            .load("north", "same-id")
            .await
            .unwrap()
            .unwrap()
            .quantity,
        11
    );
    assert_eq!(
        observer
            .load("south", "same-id")
            .await
            .unwrap()
            .unwrap()
            .quantity,
        22
    );
    assert!(observer.delete("north", "same-id").await.unwrap());
    assert!(!observer.delete("north", "same-id").await.unwrap());

    let a = Sagas::new(client(), collection(), identity);
    let b = Sagas::new(client(), collection(), identity);
    let (first, second) = tokio::join!(a.create("north", order(1)), b.create("north", order(1)));
    let (winner, other) = match (first, second) {
        (Ok(_), Err(Error::Conflict)) => (&a, &b),
        (Err(Error::Conflict), Ok(_)) => (&b, &a),
        _ => panic!("expected exactly one conditional create"),
    };
    let mut current = winner.load("north", "same-id").await.unwrap().unwrap();
    let mut stale = other.load("north", "same-id").await.unwrap().unwrap();
    let stale_completion = other.load("north", "same-id").await.unwrap().unwrap();
    current.state_mut().quantity = 2;
    winner.update(&mut current).await.unwrap();
    assert!(matches!(
        other.update(&mut stale).await,
        Err(Error::Conflict)
    ));
    assert!(matches!(
        other.complete(stale_completion).await,
        Err(Error::Conflict)
    ));
    let before_recreation = other.load("north", "same-id").await.unwrap().unwrap();
    winner.complete(current).await.unwrap();
    let recreated = other.create("north", order(5)).await.unwrap();
    assert!(matches!(
        other.complete(before_recreation).await,
        Err(Error::Conflict)
    ));
    assert_eq!(
        winner
            .load("north", "same-id")
            .await
            .unwrap()
            .unwrap()
            .state()
            .quantity,
        5
    );
    assert!(winner.load("south", "same-id").await.unwrap().is_none());
    assert_eq!(
        observer
            .load("south", "same-id")
            .await
            .unwrap()
            .unwrap()
            .quantity,
        22
    );
    other.complete(recreated).await.unwrap();
}
