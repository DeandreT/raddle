//! RavenDB session protocol checks against an independent loopback fixture.
#![allow(clippy::unwrap_used)]

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Json, Router,
    extract::{Query, State as AxumState},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use chrono::{TimeDelta, Utc};
use raddle::{
    SubscriptionName,
    wire::{Envelope, WireMessage},
};
use raddle_raven::{Error, Identity, Lane, Settlement, State, Store};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Default)]
struct Database {
    revision: u64,
    documents: HashMap<String, Value>,
    #[cfg(feature = "host")]
    leases: HashMap<String, Value>,
    #[cfg(feature = "host")]
    control_polls: HashMap<uuid::Uuid, usize>,
}

type Fixture = Arc<Mutex<Database>>;

#[cfg(feature = "host")]
#[path = "session_protocol/hosted.rs"]
mod hosted;

async fn read(
    AxumState(db): AxumState<Fixture>,
    Query(query): Query<HashMap<String, String>>,
) -> Json<Value> {
    let found = db.lock().unwrap().documents.get(&query["id"]).cloned();
    Json(json!({ "Results": [found] }))
}

async fn due(AxumState(db): AxumState<Fixture>, Json(body): Json<Value>) -> Json<Value> {
    let query = body["Query"].as_str().unwrap();
    #[cfg(feature = "host")]
    if query.starts_with("from RaddleControl ") {
        return hosted::control_page(&db, &body);
    }
    assert!(query.starts_with("from RaddleDeliveries"));
    assert!(query.contains("limit 0, $limit"));
    let args = &body["QueryParameters"];
    let cutoff = args["now"].as_i64().unwrap();
    let limit = usize::try_from(args["limit"].as_u64().unwrap()).unwrap();
    let db = db.lock().unwrap();
    let mut rows: Vec<_> = db
        .documents
        .values()
        .filter(|doc| {
            let value = &doc["value"];
            value["scope"] == args["scope"]
                && value["lane"] == args["lane"]
                && value["destination"] == args["route"]
                && value["state"] == "Pending"
                && value["due_ms"].as_i64().is_some_and(|due| due <= cutoff)
        })
        .collect();
    rows.sort_by_cached_key(|doc| {
        (
            doc["value"]["due_ms"].as_i64().unwrap(),
            doc["@metadata"]["@id"].as_str().unwrap().to_owned(),
        )
    });
    rows.truncate(limit);
    Json(json!({ "Results": rows }))
}

async fn commit(AxumState(db): AxumState<Fixture>, Json(body): Json<Value>) -> Response {
    let commands = body["Commands"].as_array().unwrap();
    let mut db = db.lock().unwrap();
    let mut new_documents = db.documents.clone();
    let mut revision = db.revision;
    let mut results = Vec::new();
    for command in commands {
        let id = command["Id"].as_str().unwrap();
        let current = new_documents.get(id);
        let vector = current.and_then(|document| document["@metadata"]["@change-vector"].as_str());
        if let Some(expected) = command["ChangeVector"].as_str() {
            let matches = if expected.is_empty() {
                current.is_none()
            } else {
                vector == Some(expected)
            };
            if !matches {
                return StatusCode::CONFLICT.into_response();
            }
        }
        let kind = command["Type"].as_str().unwrap();
        match kind {
            "PUT" => {
                revision += 1;
                let mut document = command["Document"].clone();
                assert!(document["@metadata"]["@collection"].is_string());
                document["@metadata"]["@id"] = json!(id);
                document["@metadata"]["@change-vector"] = json!(format!("A:{revision}-fixture"));
                new_documents.insert(id.into(), document);
            }
            "DELETE" => {
                new_documents.remove(id);
            }
            _ => panic!("unexpected command"),
        }
        results.push(json!({ "Type": kind, "@id": id }));
    }
    db.documents = new_documents;
    db.revision = revision;
    Json(json!({ "Results": results })).into_response()
}

#[derive(Serialize, Deserialize)]
struct Order(u32);

impl WireMessage for Order {
    const NAME: &'static str = "test.raven-order";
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
        .route("/databases/test/docs", get(read))
        .route("/databases/test/queries", post(due))
        .route("/databases/test/bulk_docs", post(commit));
    #[cfg(feature = "host")]
    let app = hosted::control_routes(app);
    let app = app.with_state(db.clone());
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
async fn independent_sessions_commit_business_and_custody_and_refuse_stale_sagas() {
    let (_, address, stop, task) = start_fixture().await;
    let connect = || {
        Store::new(
            &format!("http://{address}"),
            "test",
            "orders",
            Identity::IdOnly,
            Duration::from_secs(3),
            None,
        )
        .unwrap()
    };
    let first = connect();
    let second = connect();
    let order = Envelope::encode(&Order(12))
        .unwrap()
        .with_header("tenant".into(), "other".into())
        .unwrap();
    let route = SubscriptionName::try_new("orders").unwrap();
    let alias = SubscriptionName::try_new("alias").unwrap();
    let now = Utc::now();
    let future = now + TimeDelta::hours(1);
    let mut admission = first.session("north").unwrap();
    admission
        .admit(Lane::Incoming, &route, &order, future)
        .unwrap();
    admission.start_saga("flows", "Case/Saga", &1u32).unwrap();
    admission.commit().await.unwrap();
    let neighbor = Envelope::encode(&Order(99)).unwrap();
    let mut other = second.session("other").unwrap();
    other.admit(Lane::Incoming, &route, &neighbor, now).unwrap();
    other.commit().await.unwrap();
    let mut neighbor_route = second.session("north").unwrap();
    neighbor_route
        .admit(Lane::Incoming, &alias, &neighbor, now)
        .unwrap();
    neighbor_route.commit().await.unwrap();
    let mut duplicate = second.session("north").unwrap();
    duplicate
        .admit(Lane::Incoming, &alias, &order, now)
        .unwrap();
    assert_eq!(duplicate.commit().await, Err(Error::Conflict));
    let mut flow = first.session("north").unwrap();
    assert!(
        flow.due_deliveries(Lane::Incoming, &route, now, 1)
            .await
            .unwrap()
            .is_empty()
    );
    let discovered = flow
        .due_deliveries(Lane::Incoming, &route, future, 1)
        .await
        .unwrap();
    assert_eq!(discovered.len(), 1);
    assert_eq!(discovered[0].value().envelope().unwrap().id(), order.id());
    let due = flow
        .load_delivery(Lane::Incoming, &route, order.id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(due.value().due_at(), future);
    assert_eq!(
        flow.settle(&due, now, Settlement::Handled),
        Err(Error::Ineligible)
    );
    assert!(
        second
            .session("other")
            .unwrap()
            .load_delivery(Lane::Incoming, &route, order.id())
            .await
            .unwrap()
            .is_none()
    );
    flow.settle(&due, future, Settlement::Dead).unwrap();
    flow.commit().await.unwrap();
    let mut replay = second.session("north").unwrap();
    let dead = replay
        .load_delivery(Lane::Incoming, &route, order.id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(dead.value().state(), State::Dead);
    assert_eq!(dead.value().failures(), 1);
    replay
        .settle(&dead, future, Settlement::Replay(future))
        .unwrap();
    replay.commit().await.unwrap();

    let mut winner = first.session("north").unwrap();
    let mut stale = second.session("north").unwrap();
    let current = winner
        .load_saga::<u32>("flows", "Case/Saga")
        .await
        .unwrap()
        .unwrap();
    let old = stale
        .load_saga::<u32>("flows", "Case/Saga")
        .await
        .unwrap()
        .unwrap();
    let delivery = winner
        .load_delivery(Lane::Incoming, &route, order.id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        delivery.value().envelope().unwrap().to_vec().unwrap(),
        order.to_vec().unwrap()
    );
    winner.store_document("orders", "invoice", &12u32).unwrap();
    winner.update_saga(&current, &2).unwrap();
    winner
        .settle(&delivery, future, Settlement::Handled)
        .unwrap();
    winner
        .admit(Lane::Outgoing, &alias, &order, future)
        .unwrap();
    winner.commit().await.unwrap();
    assert!(
        first
            .session("north")
            .unwrap()
            .due_deliveries(Lane::Incoming, &route, future, 2)
            .await
            .unwrap()
            .is_empty()
    );
    let outbox = second
        .session("north")
        .unwrap()
        .due_deliveries(Lane::Outgoing, &alias, future, 2)
        .await
        .unwrap();
    assert_eq!(outbox.len(), 1);
    assert_eq!(outbox[0].value().envelope().unwrap().id(), order.id());

    let mut create_first = first.session("north").unwrap();
    let mut create_second = second.session("north").unwrap();
    create_first.start_saga("flows", "racing", &1u32).unwrap();
    create_second.start_saga("flows", "racing", &2u32).unwrap();
    let (one, two) = tokio::join!(create_first.commit(), create_second.commit());
    assert!(matches!(
        (one, two),
        (Ok(()), Err(Error::Conflict)) | (Err(Error::Conflict), Ok(()))
    ));

    stale
        .store_document("orders", "rolled-back", &99u32)
        .unwrap();
    stale.complete_saga(&old).unwrap();
    assert_eq!(stale.commit().await, Err(Error::Conflict));
    let mut observe = second.session("north").unwrap();
    assert!(
        observe
            .load_document::<u32>("orders", "rolled-back")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        *observe
            .load_document::<u32>("orders", "invoice")
            .await
            .unwrap()
            .unwrap()
            .value(),
        12
    );
    let latest = observe
        .load_saga::<u32>("flows", "Case/Saga")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(*latest.value(), 2);
    assert!(
        observe
            .load_saga::<u32>("flows", "case/saga")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        observe
            .load_delivery(Lane::Outgoing, &alias, order.id())
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(
        observe
            .load_delivery(Lane::Incoming, &route, order.id())
            .await
            .unwrap()
            .unwrap()
            .value()
            .state(),
        State::Handled
    );
    observe.complete_saga(&latest).unwrap();
    observe.commit().await.unwrap();
    let mut recreate = first.session("north").unwrap();
    recreate.start_saga("flows", "Case/Saga", &3u32).unwrap();
    recreate.commit().await.unwrap();
    let mut stale = second.session("north").unwrap();
    stale.complete_saga(&latest).unwrap();
    assert_eq!(stale.commit().await, Err(Error::Conflict));
    stop.send(()).unwrap();
    task.await.unwrap();
}
