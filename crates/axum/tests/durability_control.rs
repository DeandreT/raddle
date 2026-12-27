//! Native operational HTTP calls drive the same host pass as code callers.
#![cfg(feature = "durability-control")]
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::{Router, http::HeaderMap};
use chrono::Utc;
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_axum::{ApiError, durability::DurabilityControl};
use raddle_host::{Host, RuntimeMode};
use raddle_postgres::{Delivery, DeliveryKind, DurabilityPass, RetryPolicy, Store};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::PgPool;
use tokio::sync::Notify;

const BUDGET: Duration = Duration::from_secs(10);

#[derive(Deserialize, Serialize)]
struct Order(u32);

impl WireMessage for Order {
    const NAME: &'static str = "fixture.durability-order";
    const VERSION: u32 = 1;
}

#[derive(Clone, Default)]
struct FixtureTransport(Arc<AtomicBool>);

impl Transport for FixtureTransport {
    async fn publish(&self, destination: &str, _: &Envelope) -> Result<(), TransportError> {
        if destination == "blocked" {
            struct Guard(Arc<AtomicBool>);
            impl Drop for Guard {
                fn drop(&mut self) {
                    self.0.store(true, Ordering::Release);
                }
            }
            let _guard = Guard(self.0.clone());
            std::future::pending::<()>().await;
        }
        Ok(())
    }
}

fn auth(headers: &HeaderMap) -> Result<(), ApiError> {
    match headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
    {
        Some("Bearer scheduler") => Ok(()),
        Some(_) => Err(ApiError::forbidden()),
        None => Err(ApiError::unauthorized()),
    }
}

fn new_pass(store: Store, transport: FixtureTransport) -> DurabilityPass<FixtureTransport> {
    DurabilityPass::new(
        store,
        transport,
        RetryPolicy::try_new(Duration::from_secs(1), Duration::from_secs(5), BUDGET).unwrap(),
    )
}

async fn stage(store: &Store, id: u32, kind: DeliveryKind, alias: &str) {
    let now = Utc::now();
    let mut scope = store.begin().await.unwrap();
    scope
        .stage(
            "fixture",
            "tenant",
            &Envelope::encode(&Order(id)).unwrap(),
            &[Delivery::new(kind, alias, now)],
        )
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
}

#[sqlx::test(migrations = false)]
#[ignore = "requires a disposable PostgreSQL database"]
async fn socket_authorizes_and_bounds_real_passes_and_redacts_store_failures(pool: PgPool) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let transport = FixtureTransport::default();
    stage(&store, 1, DeliveryKind::Local, "orders").await;
    stage(&store, 2, DeliveryKind::Local, "orders").await;
    let host = Host::with_mode(RuntimeMode::ServerlessWithOutbox, BUDGET).unwrap();
    assert!(DurabilityControl::<FixtureTransport>::new(host.handle(), 0, BUDGET, auth).is_err());
    let mut active = DurabilityControl::new(host.handle(), 1, BUDGET, auth).unwrap();
    let mut pass = new_pass(store.clone(), transport.clone());
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    pass.inbox()
        .handle::<Order, _>("orders", Codecs::default(), {
            let (entered, release) = (entered.clone(), release.clone());
            move |order, _| {
                let (entered, release) = (entered.clone(), release.clone());
                Box::pin(async move {
                    if order.0 == 1 {
                        entered.notify_one();
                        release.notified().await;
                    }
                    Ok(())
                })
            }
        })
        .unwrap();
    let closed = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy_with(pool.connect_options().as_ref().clone());
    closed.close().await;
    active
        .store("offline", new_pass(Store::new(closed), transport.clone()))
        .unwrap();
    active.store("healthy", pass).unwrap();
    let ordinary = Host::new(BUDGET).unwrap();
    let mut unavailable = DurabilityControl::new(ordinary.handle(), 1, BUDGET, auth).unwrap();
    unavailable
        .store("wrong-mode", new_pass(store.clone(), transport.clone()))
        .unwrap();
    let mut timed = DurabilityControl::new(host.handle(), 1, Duration::from_secs(3), auth).unwrap();
    timed
        .store("time-bound", new_pass(store.clone(), transport.clone()))
        .unwrap();
    let app = Router::new()
        .nest("/active", active.router().unwrap())
        .nest("/unavailable", unavailable.router().unwrap())
        .nest("/timed", timed.router().unwrap());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, shutdown) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = shutdown.await;
            })
            .await
            .unwrap();
    });
    let client = reqwest::Client::builder().timeout(BUDGET).build().unwrap();
    let post = |path: &str| client.post(format!("http://{address}{path}"));
    assert_eq!(
        post("/active/pass?batchSize=invalid")
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    assert_eq!(
        post("/active/pass")
            .bearer_auth("ordinary")
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        post("/unavailable/pass")
            .bearer_auth("scheduler")
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    assert_eq!(store.statistics("tenant").await.unwrap().ready, 2);
    let request = post("/active/pass?batchSize=999&maxDuration=999")
        .bearer_auth("scheduler")
        .send();
    let observe_first_claim = async {
        tokio::time::timeout(Duration::from_secs(5), entered.notified())
            .await
            .unwrap();
        let counts = store.statistics("tenant").await.unwrap();
        release.notify_one();
        assert_eq!((counts.ready, counts.active, counts.completed), (1, 1, 0));
    };
    let (response, ()) = tokio::join!(request, observe_first_claim);
    let response = response.unwrap();
    assert_eq!(response.status(), 500);
    let view = response.json::<Value>().await.unwrap();
    assert_eq!(view["stores"][0]["name"], "offline");
    assert_eq!(view["stores"][0]["lock_failed"], true);
    assert_eq!(view["stores"][1]["name"], "healthy");
    let incoming = &view["stores"][1]["steps"][1];
    assert_eq!(incoming["name"], "incoming");
    assert_eq!(incoming["status"], "completed");
    assert_eq!(incoming["processed"], 2);
    assert_eq!(incoming["remaining"], false);
    assert_eq!(view["has_more_work"], true);
    assert!(!view.to_string().contains("pool"));
    let counts = store.statistics("tenant").await.unwrap();
    assert_eq!((counts.ready, counts.completed), (0, 2));

    stage(&store, 3, DeliveryKind::Remote, "blocked").await;
    let response = post("/timed/pass?maxDuration=300")
        .bearer_auth("scheduler")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let view = response.json::<Value>().await.unwrap();
    assert_eq!(view["timed_out"], true);
    assert_eq!(view["has_more_work"], true);
    assert!(
        transport.0.load(Ordering::Acquire),
        "budget must drop the pending transport"
    );
    assert_eq!(store.statistics("tenant").await.unwrap().completed, 2);
    stop.send(()).unwrap();
    tokio::time::timeout(BUDGET, task).await.unwrap().unwrap();
    pool.close().await;
}
