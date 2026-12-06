//! Hosted dormant inbox recovery across two disposable PostgreSQL databases.
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_host::{Host, PollSettings, RestartPolicy, postgres_inbox_recovery};
use raddle_postgres::{
    Delivery, DeliveryKind, HandlerFailure, JobStatus, RetryPolicy, Store, Worker,
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::sync::{Barrier, Notify, mpsc};
use uuid::Uuid;

const TENANT: &str = "shop";
const WAIT: Duration = Duration::from_secs(20);

#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}

#[derive(Serialize, Deserialize)]
struct Work(i32);

impl WireMessage for Work {
    const NAME: &'static str = "fixture.host-recovery";
    const VERSION: u32 = 1;
}

fn worker(store: &Store, label: &'static str, gate: Option<Arc<Gate>>) -> Worker {
    worker_in_order(store, label, gate, ["orders", "shipping"])
}

fn worker_in_order(
    store: &Store,
    label: &'static str,
    gate: Option<Arc<Gate>>,
    destinations: [&'static str; 2],
) -> Worker {
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    for destination in destinations {
        let gate = gate.clone();
        worker
            .handle::<Work, _>(destination, Codecs::default(), move |work, scope| {
                let gate = gate.clone();
                Box::pin(async move {
                    sqlx::query("INSERT INTO host_effect VALUES ($1,$2,$3)")
                        .bind(work.0)
                        .bind(destination)
                        .bind(label)
                        .execute(scope.connection())
                        .await
                        .map_err(|_| HandlerFailure::Retry)?;
                    if let Some(gate) = gate
                        && destination == "orders"
                    {
                        gate.entered.notify_one();
                        gate.release.notified().await;
                    }
                    Ok(())
                })
            })
            .unwrap();
    }
    worker
}

async fn seed(pool: &PgPool, base: i32, orders: i32, shipping: i32) -> (Store, Uuid, Uuid) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    sqlx::query(
        "CREATE TABLE host_effect(value integer PRIMARY KEY, destination text, service text)",
    )
    .execute(pool)
    .await
    .unwrap();
    let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(pool)
        .await
        .unwrap();
    let mut scope = store.begin().await.unwrap();
    let mut first_order = None;
    for (destination, start, count) in [("orders", base, orders), ("shipping", base + 10, shipping)]
    {
        for value in start..start + count {
            let id = scope
                .stage(
                    "fixture",
                    TENANT,
                    &Envelope::encode(&Work(value)).unwrap(),
                    &[Delivery::new(DeliveryKind::Local, destination, now)],
                )
                .await
                .unwrap()[0];
            if value == base {
                first_order = Some(id);
            }
        }
    }
    let exclusive = scope
        .stage(
            "fixture",
            TENANT,
            &Envelope::encode(&Work(base + 20)).unwrap(),
            &[Delivery::new(DeliveryKind::ExclusiveInbox, "orders", now)],
        )
        .await
        .unwrap()[0];
    scope.commit(now).await.unwrap();
    (store, first_order.unwrap(), exclusive)
}

async fn effects(pool: &PgPool) -> Vec<(i32, String, String)> {
    sqlx::query_as("SELECT value,destination,service FROM host_effect ORDER BY value")
        .fetch_all(pool)
        .await
        .unwrap()
}

async fn connect(variable: &str) -> PgPool {
    PgPoolOptions::new()
        .max_connections(4)
        .connect(&std::env::var(variable).unwrap())
        .await
        .unwrap()
}

#[sqlx::test]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn competing_hosts_recover_the_same_dormant_page_without_a_second_execution(pool: PgPool) {
    let independent = PgPoolOptions::new()
        .max_connections(4)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let (first, held_id, exclusive_id) = seed(&pool, 10, 1, 1).await;
    let second = Store::new(independent.clone());
    let gate = Arc::new(Gate::default());
    let observed = Arc::new(Barrier::new(2));
    let (send, mut receive) = mpsc::channel(2);
    let mut hosts = Vec::new();
    for (name, store, destinations) in [
        ("first", &first, ["orders", "shipping"]),
        ("second", &second, ["shipping", "orders"]),
    ] {
        let worker = Arc::new(worker_in_order(
            store,
            name,
            Some(gate.clone()),
            destinations,
        ));
        let send = send.clone();
        let observed = observed.clone();
        let mut host = Host::new(WAIT).unwrap();
        host.service("recovery", RestartPolicy::NEVER, move |context| {
            let (worker, observed, send) = (worker.clone(), observed.clone(), send.clone());
            async move {
                let plan = worker.plan_inbox_recovery().await.unwrap();
                let commands = plan
                    .commands()
                    .map(|entry| (entry.destination.as_str(), entry.count))
                    .collect::<Vec<_>>();
                assert_eq!(commands, [("orders", 1), ("shipping", 1)]);
                // Both snapshots show the same dormant work. Neither has claimed it.
                observed.wait().await;
                let claims = plan.dispatch(1).await.unwrap();
                context.set_ready(true);
                send.send((name, claims)).await.unwrap();
                Ok(())
            }
        })
        .unwrap();
        hosts.push(host);
    }
    let first_host = hosts.remove(0);
    let second_host = hosts.remove(0);
    let observe = async {
        gate.entered.notified().await;
        let (shipping_host, claims) = receive.recv().await.unwrap();
        assert_eq!(claims, 1);
        let order = second.inspect(TENANT, held_id).await.unwrap().unwrap();
        assert_eq!((order.status, order.attempts), (JobStatus::Active, 1));
        assert_eq!(
            effects(&pool).await,
            [(20, "shipping".into(), shipping_host.into())]
        );
        gate.release.notify_one();
        let (orders_host, claims) = receive.recv().await.unwrap();
        assert_eq!(claims, 1);
        assert_ne!(shipping_host, orders_host);
        assert_eq!(
            effects(&independent).await,
            [
                (10, "orders".into(), orders_host.into()),
                (20, "shipping".into(), shipping_host.into())
            ]
        );
    };
    let (one, two, ()) = tokio::time::timeout(WAIT, async {
        tokio::join!(first_host.run(), second_host.run(), observe)
    })
    .await
    .unwrap();
    one.unwrap();
    two.unwrap();
    let order = second.inspect(TENANT, held_id).await.unwrap().unwrap();
    let exclusive = first.inspect(TENANT, exclusive_id).await.unwrap().unwrap();
    assert_eq!((order.status, order.attempts), (JobStatus::Completed, 1));
    assert_eq!(
        (exclusive.status, exclusive.attempts),
        (JobStatus::Ready, 0)
    );
    let reader = worker(&second, "reader", None);
    assert_eq!(
        reader.plan_inbox_recovery().await.unwrap().commands().len(),
        0
    );
    independent.close().await;
    eprintln!(
        "opposite registration orders produced the same plan; independent hosts split the claims once while one handler held its transaction open"
    );
}

#[tokio::test]
#[ignore = "requires two empty disposable databases via DATABASE_URL and RADDLE_SECOND_DATABASE_URL"]
async fn one_host_dispatches_each_database_recovery_plan_in_its_own_store() {
    let primary = connect("DATABASE_URL").await;
    let ancillary = connect("RADDLE_SECOND_DATABASE_URL").await;
    let database_name = |pool: PgPool| async move {
        sqlx::query_scalar::<_, String>("SELECT current_database()")
            .fetch_one(&pool)
            .await
            .unwrap()
    };
    let (primary_name, ancillary_name) = tokio::join!(
        database_name(primary.clone()),
        database_name(ancillary.clone())
    );
    assert_ne!(primary_name, ancillary_name);

    let (first, first_order, first_exclusive) = seed(&primary, 10, 3, 2).await;
    let (second, second_order, second_exclusive) = seed(&ancillary, 110, 2, 4).await;
    let mut host = Host::new(Duration::from_secs(15)).unwrap();
    let settings = PollSettings::new(1, Duration::from_secs(60)).unwrap();
    let (send, mut receive) = mpsc::channel(2);
    let gate = Arc::new(Gate::default());
    for (name, store, hold) in [
        ("primary", &first, Some(gate.clone())),
        ("ancillary", &second, None),
    ] {
        let worker = Arc::new(worker(store, name, hold));
        let send = send.clone();
        host.service(name, RestartPolicy::NEVER, move |context| {
            let worker = Arc::clone(&worker);
            let send = send.clone();
            async move {
                postgres_inbox_recovery(&worker, settings, context, |plan| {
                    let counts = plan
                        .counts()
                        .iter()
                        .map(|row| (row.destination.clone(), row.kind, row.count))
                        .collect::<Vec<_>>();
                    let commands = plan
                        .commands()
                        .map(|row| (row.destination.clone(), row.count))
                        .collect::<Vec<_>>();
                    send.try_send((name, counts, commands)).unwrap();
                })
                .await
            }
        })
        .unwrap();
    }
    drop(send);
    let handle = host.handle();
    let observe = async {
        let reports = [receive.recv().await.unwrap(), receive.recv().await.unwrap()];
        gate.entered.notified().await;
        // A sibling with the same aliases must be able to complete while the
        // primary's actual handler holds its transaction open.
        loop {
            if handle.snapshot().services.iter().any(|service| {
                service.name == "ancillary" && service.state == raddle_host::ServiceState::Ready
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let held = first.inspect(TENANT, first_order).await.unwrap().unwrap();
        let finished = second.inspect(TENANT, second_order).await.unwrap().unwrap();
        assert_eq!((held.status, held.attempts), (JobStatus::Active, 1));
        assert_eq!(
            (finished.status, finished.attempts),
            (JobStatus::Completed, 1)
        );
        assert!(effects(&primary).await.is_empty());
        assert_eq!(effects(&ancillary).await.len(), 2);
        assert!(!handle.snapshot().ready);
        for (store, id) in [(&first, first_exclusive), (&second, second_exclusive)] {
            let exclusive = store.inspect(TENANT, id).await.unwrap().unwrap();
            assert_eq!(
                (exclusive.status, exclusive.attempts),
                (JobStatus::Ready, 0)
            );
        }
        println!("ancillary committed its page while primary was Active with no visible effect");

        // Shutdown must drain the primary's already-started pass.
        handle.shutdown();
        gate.release.notify_one();
        reports
    };
    let (run, mut reports) =
        tokio::time::timeout(WAIT, async { tokio::join!(host.run(), observe) })
            .await
            .unwrap();
    run.unwrap();
    reports.sort_by_key(|report| report.0);
    let ordinary = DeliveryKind::Local;
    let exclusive = DeliveryKind::ExclusiveInbox;
    for ((name, counts, commands), (expected, orders, shipping)) in reports
        .into_iter()
        .zip([("ancillary", 2, 4), ("primary", 3, 2)])
    {
        assert_eq!(name, expected);
        assert_eq!(
            counts,
            [
                ("orders".into(), exclusive, 1),
                ("orders".into(), ordinary, orders),
                ("shipping".into(), ordinary, shipping),
            ]
        );
        assert_eq!(
            commands,
            [("orders".into(), orders), ("shipping".into(), shipping)]
        );
        println!(
            "{name}: orders={orders}, shipping={shipping}, exclusive orders=1; ordinary commands only"
        );
    }

    for (name, pool, store, exclusive_id, base, remaining) in [
        ("primary", &primary, first, first_exclusive, 10, (2, 1)),
        (
            "ancillary",
            &ancillary,
            second,
            second_exclusive,
            110,
            (1, 3),
        ),
    ] {
        assert_eq!(
            effects(pool).await,
            [
                (base, "orders".into(), name.into()),
                (base + 10, "shipping".into(), name.into()),
            ]
        );
        let dormant: Vec<(String, i64)> = sqlx::query_as(
            "SELECT destination,count(*) FROM raddle_jobs
             WHERE kind='local' AND status='ready' AND attempts=0
             GROUP BY destination ORDER BY destination",
        )
        .fetch_all(pool)
        .await
        .unwrap();
        assert_eq!(
            dormant,
            [
                ("orders".into(), remaining.0),
                ("shipping".into(), remaining.1)
            ]
        );
        let job = store.inspect(TENANT, exclusive_id).await.unwrap().unwrap();
        assert_eq!((job.status, job.attempts), (JobStatus::Ready, 0));
        let mut listener = worker(&store, "listener", None)
            .into_exclusive_inbox(TENANT, "orders")
            .unwrap();
        assert!(listener.run_once().await.unwrap());
        assert_eq!(
            effects(pool).await.last().unwrap(),
            &(base + 20, "orders".into(), "listener".into())
        );
        println!(
            "{name}: one ordinary commit per destination in its own database; exclusive row recovered by its listener"
        );
    }
    primary.close().await;
    ancillary.close().await;
}
