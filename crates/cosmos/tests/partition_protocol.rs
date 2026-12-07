//! Cosmos DB SQL API partition and ETag checks on an independent HTTP fixture.
#![allow(clippy::unwrap_used)]

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Json, Router,
    extract::{Path, State as AxumState},
    http::{HeaderMap, StatusCode, header::AUTHORIZATION},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{TimeDelta, Utc};
use hmac::{Hmac, Mac};
use raddle::{
    SubscriptionName,
    wire::{Envelope, WireMessage},
};
use raddle_cosmos::{
    Credentials, Error, Identity, Key, Lane, Partition, SagaPlacement, Settlement, State, Store,
    Tenant,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::Sha256;

const SECRET: [u8; 32] = [21; 32];
type Address = (String, String, String);

#[derive(Default)]
struct Database {
    version: u64,
    writes: usize,
    throttle: bool,
    items: HashMap<Address, Value>,
}

type Fixture = Arc<Mutex<Database>>;

#[cfg(feature = "host")]
#[path = "partition_protocol/hosted.rs"]
mod hosted;

fn address(headers: &HeaderMap, verb: &str, container: &str, id: Option<&str>) -> Option<String> {
    let date = headers["x-ms-date"].to_str().unwrap().to_ascii_lowercase();
    let mut resource = format!("dbs/test/colls/{container}");
    if let Some(id) = id {
        resource.push_str(&format!("/docs/{id}"));
    }
    let mut mac = Hmac::<Sha256>::new_from_slice(&SECRET).unwrap();
    mac.update(format!("{verb}\ndocs\n{resource}\n{date}\n\n").as_bytes());
    let raw = format!(
        "type=master&ver=1.0&sig={}",
        STANDARD.encode(mac.finalize().into_bytes())
    );
    let encoded: String = url::form_urlencoded::byte_serialize(raw.as_bytes()).collect();
    assert_eq!(headers[AUTHORIZATION], encoded);
    headers
        .get("x-ms-documentdb-partitionkey")
        .map(|value| value.to_str().unwrap().into())
}

async fn read(
    AxumState(db): AxumState<Fixture>,
    Path((container, id)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    let partition = address(&headers, "get", &container, Some(&id)).unwrap();
    match db
        .lock()
        .unwrap()
        .items
        .get(&(container, partition, id))
        .cloned()
    {
        Some(item) => Json(item).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn batch(
    AxumState(db): AxumState<Fixture>,
    Path(container): Path<String>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let partition = address(&headers, "post", &container, None);
    if headers.get("x-ms-documentdb-isquery").is_some() {
        return query_page(
            &db.lock().unwrap(),
            &headers,
            &container,
            partition.as_deref(),
            &body,
        );
    }
    let partition = partition.unwrap();
    let operations = body.as_array().unwrap();
    assert_eq!(headers["x-ms-cosmos-is-batch-request"], "True");
    assert_eq!(headers["x-ms-cosmos-batch-atomic"], "true");
    let mut db = db.lock().unwrap();
    db.writes += 1;
    if std::mem::take(&mut db.throttle) {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    }
    let mut version = db.version;
    let mut items = db.items.clone();
    let mut results = Vec::new();
    for (index, operation) in operations.iter().enumerate() {
        let kind = operation["operationType"].as_str().unwrap();
        let mut item = operation["resourceBody"].clone();
        let id = operation["id"]
            .as_str()
            .or_else(|| item["id"].as_str())
            .unwrap();
        let key = (container.clone(), partition.clone(), id.into());
        let current = items.get(&key);
        let failure = match kind {
            "Create" if current.is_some() => Some(409),
            "Replace" | "Delete"
                if current.and_then(|item| item["_etag"].as_str())
                    != operation["ifMatch"].as_str() =>
            {
                Some(412)
            }
            _ => None,
        };
        if let Some(failure) = failure {
            let mut aborted = vec![json!({ "statusCode": 424 }); operations.len()];
            aborted[index] = json!({ "statusCode": failure });
            return (StatusCode::MULTI_STATUS, Json(aborted)).into_response();
        }
        if kind == "Delete" {
            items.remove(&key);
            results.push(json!({ "statusCode": 204 }));
        } else {
            assert!(matches!(kind, "Create" | "Replace" | "Upsert"));
            let item_partition = match item.get("partitionKey") {
                Some(partition) => serde_json::to_string(&[partition]).unwrap(),
                None => "[{}]".into(),
            };
            assert_eq!(item_partition, partition);
            version += 1;
            item["_etag"] = json!(format!("\"fixture-{version}\""));
            items.insert(key, item);
            results.push(json!({ "statusCode": 200 }));
        }
    }
    db.items = items;
    db.version = version;
    Json(results).into_response()
}

fn query_page(
    db: &Database,
    headers: &HeaderMap,
    container: &str,
    partition: Option<&str>,
    body: &Value,
) -> Response {
    assert!(headers.get("x-ms-cosmos-is-batch-request").is_none());
    assert_eq!(headers["content-type"], "application/query+json");
    assert_eq!(
        headers
            .get("x-ms-documentdb-query-enablecrosspartition")
            .is_some(),
        partition.is_none()
    );
    assert!(
        body["query"]
            .as_str()
            .unwrap()
            .contains("c.value.due_ms <= @cutoff")
    );
    let parameters: HashMap<_, _> = body["parameters"]
        .as_array()
        .unwrap()
        .iter()
        .map(|param| (param["name"].as_str().unwrap(), &param["value"]))
        .collect();
    let limit = headers["x-ms-max-item-count"]
        .to_str()
        .unwrap()
        .parse::<usize>()
        .unwrap();
    let start = headers
        .get("x-ms-continuation")
        .map_or(0, |cursor| cursor.to_str().unwrap().parse().unwrap());
    let mut selected: Vec<_> = db
        .items
        .iter()
        .filter(|((db_container, key, _), item)| {
            let value = &item["value"];
            db_container == container
                && partition.is_none_or(|partition| key == partition)
                && value["scope"] == *parameters["@scope"]
                && value["lane"] == *parameters["@lane"]
                && value["destination"] == *parameters["@route"]
                && value["state"] == "Pending"
                && value["due_ms"]
                    .as_i64()
                    .is_some_and(|due| due <= parameters["@cutoff"].as_i64().unwrap())
        })
        .collect();
    selected.sort_by_key(|(key, _)| *key);
    let page: Vec<_> = selected
        .iter()
        .skip(start)
        .take(limit)
        .map(|(_, item)| item)
        .collect();
    let next = start + page.len();
    if next < selected.len() {
        (
            [("x-ms-continuation", next.to_string())],
            Json(json!({ "Documents": page })),
        )
            .into_response()
    } else {
        Json(json!({ "Documents": page })).into_response()
    }
}

#[derive(Serialize, Deserialize)]
struct Order(u32);

impl WireMessage for Order {
    const NAME: &'static str = "test.cosmos-order";
    const VERSION: u32 = 1;
}

async fn start_fixture() -> (
    Fixture,
    std::net::SocketAddr,
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    let db = Arc::new(Mutex::new(Database::default()));
    let app = Router::new()
        .route("/dbs/test/colls/{container}/docs/{id}", get(read))
        .route("/dbs/test/colls/{container}/docs", post(batch))
        .with_state(db.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
    });
    (db, address, stop, task)
}

#[tokio::test]
async fn identity_placement_etags_and_one_partition_batches_are_explicit() {
    let (db, address, stop, task) = start_fixture().await;
    let connect = |container| {
        Store::new(
            &format!("http://{address}"),
            "test",
            container,
            Credentials::master_key(&STANDARD.encode(SECRET)).unwrap(),
            Duration::from_secs(3),
        )
        .unwrap()
    };
    let store = connect("Orders");
    let north = Tenant::new(
        store.clone(),
        "north",
        Identity::IdOnly,
        SagaPlacement::PerIdentity,
    )
    .unwrap();
    let peer = Tenant::new(
        connect("Orders"),
        "north",
        Identity::IdOnly,
        SagaPlacement::PerIdentity,
    )
    .unwrap();
    let legacy = Tenant::new(
        store.clone(),
        "north",
        Identity::IdAndDestination,
        SagaPlacement::LegacyUndefined,
    )
    .unwrap();
    let other_container = Tenant::new(
        connect("Other"),
        "north",
        Identity::IdOnly,
        SagaPlacement::PerIdentity,
    )
    .unwrap();
    let route = SubscriptionName::try_new("orders").unwrap();
    let alias = SubscriptionName::try_new("alias").unwrap();
    let order = Envelope::encode(&Order(17)).unwrap();
    let now = Utc::now();
    let due = now + TimeDelta::hours(1);
    for tenant in [&legacy, &north] {
        let key = tenant
            .delivery_key(Lane::Incoming, &route, order.id())
            .unwrap();
        let mut batch = tenant.batch_for(&key).unwrap();
        tenant
            .admit(&mut batch, Lane::Incoming, &route, &order, due)
            .unwrap();
        batch.commit().await.unwrap();
    }
    let current_key = north
        .delivery_key(Lane::Incoming, &route, order.id())
        .unwrap();
    let old_key = legacy
        .delivery_key(Lane::Incoming, &route, order.id())
        .unwrap();
    assert_ne!(current_key.partition(), old_key.partition());
    let duplicate_key = north
        .delivery_key(Lane::Incoming, &alias, order.id())
        .unwrap();
    assert_eq!(current_key, duplicate_key);
    let mut duplicate = peer.batch_for(&duplicate_key).unwrap();
    peer.admit(&mut duplicate, Lane::Incoming, &alias, &order, now)
        .unwrap();
    assert_eq!(duplicate.commit().await, Err(Error::Conflict));
    assert!(
        other_container
            .load_delivery(Lane::Incoming, &route, order.id())
            .await
            .unwrap()
            .is_none()
    );
    let retained = north
        .load_legacy_incoming(&route, order.id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(retained.key(), &old_key);

    let none = north
        .due_deliveries(Lane::Incoming, &route, now, None, 1, None)
        .await
        .unwrap();
    assert!(none.items.is_empty());
    let mut top = north
        .due_deliveries(Lane::Incoming, &route, due, None, 1, None)
        .await
        .unwrap();
    assert_eq!(top.items.len(), 1);
    let next = top.continuation.as_deref().unwrap();
    let mut rest = north
        .due_deliveries(Lane::Incoming, &route, due, None, 1, Some(next))
        .await
        .unwrap();
    assert_eq!(rest.items.len(), 1);
    assert!(rest.continuation.is_none());
    let first = top.items.pop().unwrap();
    let second = rest.items.pop().unwrap();
    assert_ne!(first.key().partition(), second.key().partition());
    let point = north
        .due_deliveries(
            Lane::Incoming,
            &route,
            due,
            Some(old_key.partition()),
            2,
            None,
        )
        .await
        .unwrap();
    assert_eq!(point.items.len(), 1);
    assert_eq!(point.items[0].key(), &old_key);
    let current = if first.key() == &current_key {
        first
    } else {
        second
    };
    assert_eq!(current.key(), &current_key);
    let business = Key::new("projection", current_key.partition().clone()).unwrap();
    let mut settle = north.batch_for(&current_key).unwrap();
    assert_eq!(
        north.settle(&mut settle, &current, now, Settlement::Handled),
        Err(Error::Ineligible)
    );
    north
        .settle(&mut settle, &current, due, Settlement::Dead)
        .unwrap();
    settle.commit().await.unwrap();
    let dead = peer
        .load_delivery(Lane::Incoming, &route, order.id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(dead.value().state(), State::Dead);
    let mut replay = peer.batch_for(&current_key).unwrap();
    peer.settle(&mut replay, &dead, due, Settlement::Replay(due))
        .unwrap();
    replay.commit().await.unwrap();
    let pending = peer
        .load_delivery(Lane::Incoming, &route, order.id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        pending.value().envelope().unwrap().to_vec().unwrap(),
        order.to_vec().unwrap()
    );
    let mut settle = peer.batch_for(&current_key).unwrap();
    settle.upsert(&business, &17u32).unwrap();
    peer.settle(&mut settle, &pending, due, Settlement::Handled)
        .unwrap();
    settle.commit().await.unwrap();
    assert_eq!(
        *store.load::<u32>(&business).await.unwrap().unwrap().value(),
        17
    );
    let mut attempt = north.batch_for(&current_key).unwrap();
    attempt.upsert(&business, &99u32).unwrap();
    north
        .settle(&mut attempt, &pending, due, Settlement::Handled)
        .unwrap();
    assert_eq!(attempt.commit().await, Err(Error::Conflict));
    assert_eq!(
        *store.load::<u32>(&business).await.unwrap().unwrap().value(),
        17
    );
    let outbox = north
        .delivery_key(Lane::Outgoing, &alias, order.id())
        .unwrap();
    let writes = db.lock().unwrap().writes;
    let mut mixed = north.batch_for(&current_key).unwrap();
    mixed.upsert(&business, &99u32).unwrap();
    assert_eq!(
        north.admit(&mut mixed, Lane::Outgoing, &alias, &order, now),
        Err(Error::CrossPartition)
    );
    assert_eq!(mixed.commit().await, Err(Error::CrossPartition));
    assert_eq!(db.lock().unwrap().writes, writes);
    let mut outbox_batch = north.batch_for(&outbox).unwrap();
    north
        .admit(&mut outbox_batch, Lane::Outgoing, &alias, &order, now)
        .unwrap();
    db.lock().unwrap().throttle = true;
    assert_eq!(outbox_batch.commit().await, Err(Error::Throttled));
    assert!(
        north
            .load_delivery(Lane::Outgoing, &alias, order.id())
            .await
            .unwrap()
            .is_none()
    );
    let local = Key::new("business-in-outbox-partition", outbox.partition().clone()).unwrap();
    let mut together = north.batch_for(&outbox).unwrap();
    together.upsert(&local, &18u32).unwrap();
    north
        .admit(&mut together, Lane::Outgoing, &alias, &order, now)
        .unwrap();
    together.commit().await.unwrap();
    assert_eq!(
        *store.load::<u32>(&local).await.unwrap().unwrap().value(),
        18
    );
    assert!(
        peer.load_delivery(Lane::Outgoing, &alias, order.id())
            .await
            .unwrap()
            .is_some()
    );

    let outgoing = peer
        .due_deliveries(
            Lane::Outgoing,
            &alias,
            now,
            Some(outbox.partition()),
            2,
            None,
        )
        .await
        .unwrap();
    assert_eq!(outgoing.items.len(), 1);
    assert_eq!(outgoing.items[0].key(), &outbox);

    let saga_key = north.saga_key(&route, "Case/Saga").unwrap();
    let mut create = north.batch_for(&saga_key).unwrap();
    let mut competing = peer.batch_for(&saga_key).unwrap();
    north
        .start_saga(&mut create, &route, "Case/Saga", &1u32)
        .unwrap();
    peer.start_saga(&mut competing, &route, "Case/Saga", &1u32)
        .unwrap();
    let (one, two) = tokio::join!(create.commit(), competing.commit());
    assert!(matches!(
        (one, two),
        (Ok(()), Err(Error::Conflict)) | (Err(Error::Conflict), Ok(()))
    ));
    assert!(
        legacy
            .load_saga::<u32>(&route, "Case/Saga")
            .await
            .unwrap()
            .is_none()
    );
    let old = peer
        .load_saga::<u32>(&route, "Case/Saga")
        .await
        .unwrap()
        .unwrap();
    let mut update = north.batch_for(&saga_key).unwrap();
    north
        .update_saga(&mut update, &route, "Case/Saga", &old, &2)
        .unwrap();
    update.commit().await.unwrap();
    let mut stale = peer.batch_for(&saga_key).unwrap();
    peer.complete_saga(&mut stale, &route, "Case/Saga", &old)
        .unwrap();
    assert_eq!(stale.commit().await, Err(Error::Conflict));
    assert_eq!(
        *peer
            .load_saga::<u32>(&route, "Case/Saga")
            .await
            .unwrap()
            .unwrap()
            .value(),
        2
    );
    assert!(
        peer.load_saga::<u32>(&route, "case/saga")
            .await
            .unwrap()
            .is_none()
    );
    assert!(!matches!(saga_key.partition(), Partition::Undefined));

    let second_store = connect("Orders");
    let (a, b) = tokio::join!(
        store.try_lock("delivery-leader", now),
        second_store.try_lock("delivery-leader", now)
    );
    let mut original = match (a.unwrap(), b.unwrap()) {
        (Some(lease), None) | (None, Some(lease)) => lease,
        _ => panic!("expected one lock owner"),
    };
    let separate = connect("Other")
        .try_lock("delivery-leader", now)
        .await
        .unwrap()
        .unwrap();
    separate.release(now).await.unwrap();
    let renewed_at = now + TimeDelta::minutes(1);
    original.renew(renewed_at).await.unwrap();
    assert_eq!(original.expires_at(), renewed_at + TimeDelta::minutes(5));
    assert!(
        second_store
            .try_lock("delivery-leader", now + TimeDelta::minutes(5))
            .await
            .unwrap()
            .is_none()
    );
    let later = original.expires_at();
    let successor = second_store
        .try_lock("delivery-leader", later)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(successor.owner(), original.owner());
    assert_eq!(original.renew(later).await, Err(Error::Conflict));
    assert_eq!(original.release(later).await, Err(Error::Conflict));
    assert!(
        store
            .try_lock("delivery-leader", later)
            .await
            .unwrap()
            .is_none()
    );
    successor.release(later).await.unwrap();
    assert!(
        store
            .try_lock("delivery-leader", later)
            .await
            .unwrap()
            .is_some()
    );

    stop.send(()).unwrap();
    task.await.unwrap();
}
