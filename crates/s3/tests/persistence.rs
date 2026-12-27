//! Consistency of typed document and saga maps against a disposable S3 server.
#![allow(clippy::unwrap_used)]

use std::{net::SocketAddr, time::Duration};

use aws_sdk_s3::{
    Client,
    config::{BehaviorVersion, Credentials, Region},
};
use raddle::SubscriptionName;
use raddle_s3::{Bucket, Documents, Encoding, Error, Sagas};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Order {
    id: String,
    total: u32,
}

fn identity(order: &Order) -> &str {
    &order.id
}

#[tokio::test]
#[ignore = "requires a task-owned loopback S3 fixture"]
async fn document_and_saga_mappings_are_selective_and_writes_are_conditional() {
    let address: SocketAddr = std::env::var("RADDLE_S3_PERSISTENCE_FIXTURE")
        .unwrap()
        .parse()
        .unwrap();
    assert!(address.ip().is_loopback());
    let client = Client::from_conf(
        aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .credentials_provider(Credentials::new(
                "fixture", "fixture", None, None, "fixture",
            ))
            .region(Region::new("us-east-1"))
            .force_path_style(true)
            .endpoint_url(format!("http://{address}"))
            .build(),
    );
    let name = format!("persistence-{}", Uuid::new_v4().simple());
    client.create_bucket().bucket(&name).send().await.unwrap();
    let bucket = Bucket::new(client.clone(), &name, Duration::from_secs(5), 2048).unwrap();
    let collection = SubscriptionName::try_new("orders").unwrap();
    let docs = Documents::new(bucket.clone(), collection.clone(), identity, Encoding::Gzip);
    let plain = Documents::new(bucket.clone(), collection.clone(), identity, Encoding::Json);
    let sagas = Sagas::new(bucket.clone(), collection.clone(), identity, Encoding::Json);
    let other_handle = Sagas::new(bucket, collection, identity, Encoding::Gzip);

    let order = Order {
        id: "same/id".into(),
        total: 12,
    };
    let key = &order.id;
    docs.store("east", &order).await.unwrap();
    assert_eq!(plain.load("east", key).await.unwrap(), Some(order.clone()));
    assert_eq!(docs.load("west", key).await.unwrap(), None);
    assert!(sagas.load("east", key).await.unwrap().is_none());
    let entries = client.list_objects_v2().bucket(&name).send().await.unwrap();
    let object_key = entries.contents()[0].key().unwrap();
    assert_eq!(
        object_key,
        "raddle/documents/v1/orders/65617374/73616d652f6964"
    );
    let object = client
        .head_object()
        .bucket(&name)
        .key(object_key)
        .send()
        .await
        .unwrap();
    assert_eq!(object.content_encoding(), Some("gzip"));
    let small = Bucket::new(client.clone(), &name, Duration::from_secs(5), 64).unwrap();
    let small = Documents::new(
        small,
        SubscriptionName::try_new("orders").unwrap(),
        identity,
        Encoding::Gzip,
    );
    let large = Order {
        id: "z".repeat(200),
        total: 900,
    };
    assert_eq!(small.store("east", &large).await, Err(Error::Content));
    docs.store("east", &large).await.unwrap();
    assert_eq!(small.load("east", &large.id).await, Err(Error::Content));
    docs.delete("east", &large.id).await.unwrap();

    let (first, second) = tokio::join!(
        sagas.create("east", &order),
        other_handle.create("east", &order)
    );
    assert!(matches!(
        (&first, &second),
        (Ok(_), Err(Error::Conflict)) | (Err(Error::Conflict), Ok(_))
    ));
    let (_, before) = sagas.load("east", key).await.unwrap().unwrap();
    let (_, stale) = other_handle.load("east", key).await.unwrap().unwrap();
    let updated = Order {
        total: 37,
        ..order.clone()
    };
    let revision = sagas.update("east", &updated, &before).await.unwrap();
    assert!(matches!(
        other_handle.update("east", &order, &stale).await,
        Err(Error::Conflict)
    ));
    assert!(matches!(
        other_handle.complete("east", key, &stale).await,
        Err(Error::Conflict)
    ));
    assert!(matches!(
        sagas.complete("west", key, &revision).await,
        Err(Error::Invalid)
    ));
    assert_eq!(sagas.load("east", key).await.unwrap().unwrap().0, updated);
    assert_eq!(docs.load("east", key).await.unwrap(), Some(order.clone()));

    plain.store("west", &updated).await.unwrap();
    sagas.complete("east", key, &revision).await.unwrap();
    sagas.create("east", &updated).await.unwrap();
    assert!(matches!(
        sagas.complete("east", key, &revision).await,
        Err(Error::Conflict)
    ));
    let (_, recreated) = sagas.load("east", key).await.unwrap().unwrap();
    sagas.complete("east", key, &recreated).await.unwrap();
    docs.delete("east", key).await.unwrap();
    docs.delete("east", key).await.unwrap();
    assert_eq!(docs.load("east", key).await.unwrap(), None);
    assert_eq!(docs.load("west", key).await.unwrap(), Some(updated));
    docs.delete("west", key).await.unwrap();
    client.delete_bucket().bucket(&name).send().await.unwrap();
}
