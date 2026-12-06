//! Hosted dormant inbox recovery across two disposable PostgreSQL databases.
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_host::{
    Host, PollSettings, RestartPolicy, postgres_exclusive_store_sweep, postgres_inbox_recovery,
};
use raddle_postgres::{
    CoordinatedExclusiveRecoveryState as State, CoordinatedExclusiveRecoveryStore, Delivery,
    DeliveryKind, Error, ExclusiveRecoveryStore, HandlerFailure, JobStatus, RetryPolicy, Store,
    Worker,
    cluster::{AgentSpec, Cluster, ClusterError, ClusterOptions},
    recover_coordinated_exclusive_stores, recover_exclusive_stores,
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::sync::{Mutex, Notify, mpsc, watch};
use uuid::Uuid;

#[path = "postgres_inbox_recovery/discovered_stores.rs"]
mod discovered_stores;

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
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    for destination in ["orders", "shipping"] {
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

#[tokio::test]
#[ignore = "requires two empty disposable databases via DATABASE_URL and RADDLE_SECOND_DATABASE_URL"]
async fn hosted_store_sweep_joins_work_and_releases_all_store_assignments() {
    let primary = connect("DATABASE_URL").await;
    let ancillary = connect("RADDLE_SECOND_DATABASE_URL").await;
    let (first, _, _) = seed(&primary, 10, 1, 1).await;
    let (next, _, _) = seed(&ancillary, 110, 1, 1).await;
    let options = ClusterOptions::new(
        "hosted-listener",
        &["worker"],
        vec![AgentSpec::exclusive_inbox("orders", "worker").unwrap()],
    )
    .unwrap();
    let first_cluster = Cluster::connect(primary.clone(), options.clone())
        .await
        .unwrap();
    let next_cluster = Cluster::connect(ancillary.clone(), options).await.unwrap();
    let first_node = first_cluster
        .register("listener", &["worker"])
        .await
        .unwrap();
    let next_node = next_cluster
        .register("listener", &["worker"])
        .await
        .unwrap();
    let gate = Arc::new(Gate::default());
    let first_inbox = worker(&first, "managed", None)
        .into_exclusive_inbox(TENANT, "orders")
        .unwrap()
        .coordinated(first_cluster.clone(), first_node.clone())
        .unwrap();
    let next_inbox = worker(&next, "managed", Some(gate.clone()))
        .into_exclusive_inbox(TENANT, "orders")
        .unwrap()
        .coordinated(next_cluster.clone(), next_node.clone())
        .unwrap();
    let inboxes = Arc::new(Mutex::new(Some((first_inbox, next_inbox))));
    let (enable, accepting) = watch::channel(false);
    let (reports, mut observed) = mpsc::unbounded_channel();
    let mut host = Host::new(WAIT).unwrap();
    let settings = PollSettings::new(1, Duration::from_millis(15)).unwrap();
    host.service("listener", RestartPolicy::NEVER, move |context| {
        let (inboxes, accepting, reports) = (inboxes.clone(), accepting.clone(), reports.clone());
        async move {
            let (mut first, mut next) = inboxes.lock().await.take().unwrap();
            let mut bindings = [
                CoordinatedExclusiveRecoveryStore {
                    name: "primary",
                    inbox: &mut first,
                },
                CoordinatedExclusiveRecoveryStore {
                    name: "ancillary",
                    inbox: &mut next,
                },
            ];
            postgres_exclusive_store_sweep(&mut bindings, settings, context, accepting, |report| {
                let owned = report
                    .iter()
                    .all(|(_, state)| matches!(state, State::Owned));
                let latched = report
                    .iter()
                    .all(|(_, state)| matches!(state, State::Latched));
                reports.send((owned, latched)).unwrap();
            })
            .await
        }
    })
    .unwrap();
    let handle = host.handle();
    let run = tokio::spawn(host.run());
    let first_report = tokio::time::timeout(WAIT, observed.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first_report, (false, true));
    assert!(!handle.snapshot().ready);
    assert!(effects(&primary).await.is_empty() && effects(&ancillary).await.is_empty());
    enable.send_replace(true);
    tokio::time::timeout(WAIT, gate.entered.notified())
        .await
        .unwrap();
    assert!(!handle.snapshot().ready);
    gate.release.notify_one();
    tokio::time::timeout(WAIT, async {
        while let Some((owned, _)) = observed.recv().await {
            if owned {
                return;
            }
        }
        panic!("the service never acquired both bindings");
    })
    .await
    .unwrap();
    assert!(handle.snapshot().ready);

    let mut scope = next.begin().await.unwrap();
    let now = Utc::now();
    scope
        .stage(
            "fixture",
            TENANT,
            &Envelope::encode(&Work(131)).unwrap(),
            &[Delivery::new(DeliveryKind::ExclusiveInbox, "orders", now)],
        )
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
    tokio::time::timeout(WAIT, gate.entered.notified())
        .await
        .unwrap();
    handle.shutdown();
    assert!(!run.is_finished());
    assert_eq!(
        first_cluster.assignments(1).await.unwrap()[0].owner,
        Some(first_node.instance())
    );
    assert_eq!(
        next_cluster.assignments(1).await.unwrap()[0].owner,
        Some(next_node.instance())
    );
    gate.release.notify_one();
    tokio::time::timeout(WAIT, run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(first_cluster.assignments(1).await.unwrap()[0].owner, None);
    assert_eq!(next_cluster.assignments(1).await.unwrap()[0].owner, None);
    assert_eq!(
        effects(&primary).await,
        [(30, "orders".into(), "managed".into())]
    );
    assert_eq!(
        effects(&ancillary).await,
        [
            (130, "orders".into(), "managed".into()),
            (131, "orders".into(), "managed".into()),
        ]
    );
    first_cluster.leave(&first_node).await.unwrap();
    next_cluster.leave(&next_node).await.unwrap();
    primary.close().await;
    ancillary.close().await;
}

#[tokio::test]
#[ignore = "requires two empty disposable databases via DATABASE_URL and RADDLE_SECOND_DATABASE_URL"]
async fn coordinated_sweep_recovers_only_where_each_binding_owns_its_store() {
    let primary = connect("DATABASE_URL").await;
    let ancillary = connect("RADDLE_SECOND_DATABASE_URL").await;
    let broken = connect("DATABASE_URL").await;
    let (one, primary_neighbor, primary_job) = seed(&primary, 10, 1, 1).await;
    let (two, ancillary_neighbor, ancillary_job) = seed(&ancillary, 110, 1, 1).await;
    let options = ClusterOptions::new(
        "listener-sweep",
        &["worker"],
        vec![AgentSpec::exclusive_inbox("orders", "worker").unwrap()],
    )
    .unwrap();
    let first_cluster = Cluster::connect(primary.clone(), options.clone())
        .await
        .unwrap();
    let next_cluster = Cluster::connect(ancillary.clone(), options.clone())
        .await
        .unwrap();
    let failed_cluster = Cluster::connect(broken.clone(), options).await.unwrap();
    let first = first_cluster.register("owner", &["worker"]).await.unwrap();
    let next = next_cluster.register("owner", &["worker"]).await.unwrap();
    let peer = first_cluster.register("peer", &["worker"]).await.unwrap();
    let failed = failed_cluster
        .register("failed", &["worker"])
        .await
        .unwrap();
    let agent = first_cluster
        .assignments(1)
        .await
        .unwrap()
        .pop()
        .unwrap()
        .agent;
    let peer_lease = first_cluster.acquire(&peer, &agent).await.unwrap().unwrap();
    let mut first_listener = worker(&one, "primary", None)
        .into_exclusive_inbox(TENANT, "orders")
        .unwrap()
        .coordinated(first_cluster.clone(), first.clone())
        .unwrap();
    let mut next_listener = worker(&two, "ancillary", None)
        .into_exclusive_inbox(TENANT, "orders")
        .unwrap()
        .coordinated(next_cluster.clone(), next.clone())
        .unwrap();
    let mut failed_listener = worker(&Store::new(broken.clone()), "unavailable", None)
        .into_exclusive_inbox(TENANT, "orders")
        .unwrap()
        .coordinated(failed_cluster, failed.clone())
        .unwrap();
    broken.close().await;
    let next_heartbeat = next_cluster.members(1).await.unwrap()[0].heartbeat_at;
    let mut stores = [
        CoordinatedExclusiveRecoveryStore {
            name: "unavailable",
            inbox: &mut failed_listener,
        },
        CoordinatedExclusiveRecoveryStore {
            name: "primary",
            inbox: &mut first_listener,
        },
        CoordinatedExclusiveRecoveryStore {
            name: "ancillary",
            inbox: &mut next_listener,
        },
    ];
    let latched = recover_coordinated_exclusive_stores(&mut stores, 1, false)
        .await
        .unwrap();
    assert!(
        latched
            .iter()
            .all(|(_, state)| matches!(state, State::Latched))
    );
    assert_eq!(
        next_cluster.members(1).await.unwrap()[0].heartbeat_at,
        next_heartbeat
    );
    assert!(effects(&primary).await.is_empty() && effects(&ancillary).await.is_empty());

    let report = recover_coordinated_exclusive_stores(&mut stores, 1, true)
        .await
        .unwrap();
    assert!(matches!(
        &report[..],
        [
            (
                "unavailable",
                State::Failed(Error::Cluster(ClusterError::Database(
                    sqlx::Error::PoolClosed
                ))),
            ),
            ("primary", State::Standby),
            ("ancillary", State::Owned),
        ]
    ));
    assert!(effects(&primary).await.is_empty());
    assert_eq!(
        effects(&ancillary).await,
        [(130, "orders".into(), "ancillary".into())]
    );
    let ancillary_epoch = next_cluster.assignments(1).await.unwrap()[0].epoch;

    first_cluster.leave(&peer).await.unwrap();
    let report = recover_coordinated_exclusive_stores(&mut stores, 1, true)
        .await
        .unwrap();
    assert!(matches!(
        &report[1..],
        [("primary", State::Owned), ("ancillary", State::Owned)]
    ));
    let replacement = first_cluster.assignments(1).await.unwrap().pop().unwrap();
    assert_eq!(
        (replacement.owner, replacement.epoch),
        (Some(first.instance()), peer_lease.epoch() + 1)
    );
    assert_eq!(
        next_cluster.assignments(1).await.unwrap()[0].epoch,
        ancillary_epoch
    );
    assert_eq!(
        effects(&primary).await,
        [(30, "orders".into(), "primary".into())]
    );
    assert_eq!(
        effects(&ancillary).await,
        [(130, "orders".into(), "ancillary".into())]
    );
    for (store, job, neighbor) in [
        (&one, primary_job, primary_neighbor),
        (&two, ancillary_job, ancillary_neighbor),
    ] {
        let done = store.inspect(TENANT, job).await.unwrap().unwrap();
        let untouched = store.inspect(TENANT, neighbor).await.unwrap().unwrap();
        assert_eq!((done.status, done.attempts), (JobStatus::Completed, 1));
        assert_eq!(
            (untouched.status, untouched.attempts),
            (JobStatus::Ready, 0)
        );
    }
    first_listener.deactivate().await.unwrap();
    next_listener.deactivate().await.unwrap();
    first_cluster.leave(&failed).await.unwrap();
    first_cluster.leave(&first).await.unwrap();
    next_cluster.leave(&next).await.unwrap();
    primary.close().await;
    ancillary.close().await;
}

#[tokio::test]
#[ignore = "requires two empty disposable databases via DATABASE_URL and RADDLE_SECOND_DATABASE_URL"]
async fn solo_listener_sweeps_its_own_rows_in_each_store_despite_one_store_failure() {
    let primary = connect("DATABASE_URL").await;
    let ancillary = connect("RADDLE_SECOND_DATABASE_URL").await;
    let unavailable = connect("DATABASE_URL").await;
    let (first, first_ordinary, first_job) = seed(&primary, 10, 1, 1).await;
    let (second, second_ordinary, second_job) = seed(&ancillary, 110, 1, 1).await;
    let mut primary_inbox = worker(&first, "solo", None)
        .into_exclusive_inbox(TENANT, "orders")
        .unwrap();
    let mut ancillary_inbox = worker(&second, "solo", None)
        .into_exclusive_inbox(TENANT, "orders")
        .unwrap();
    let mut unavailable_inbox = worker(&Store::new(unavailable.clone()), "solo", None)
        .into_exclusive_inbox(TENANT, "orders")
        .unwrap();
    unavailable.close().await;

    let mut stores = [
        ExclusiveRecoveryStore {
            name: "unavailable",
            inbox: &mut unavailable_inbox,
        },
        ExclusiveRecoveryStore {
            name: "primary",
            inbox: &mut primary_inbox,
        },
        ExclusiveRecoveryStore {
            name: "ancillary",
            inbox: &mut ancillary_inbox,
        },
    ];
    let latched = recover_exclusive_stores(&mut stores, 1, false)
        .await
        .unwrap();
    assert!(
        latched
            .iter()
            .all(|store| store.processed == 0 && store.error.is_none())
    );
    assert!(effects(&primary).await.is_empty());
    assert!(effects(&ancillary).await.is_empty());

    let reports = recover_exclusive_stores(&mut stores, 1, true)
        .await
        .unwrap();
    assert_eq!((reports[0].name, reports[0].processed), ("unavailable", 0));
    assert!(matches!(
        reports[0].error,
        Some(raddle_postgres::Error::Database(sqlx::Error::PoolClosed))
    ));
    for (report, name) in reports[1..].iter().zip(["primary", "ancillary"]) {
        assert_eq!((report.name, report.processed), (name, 1));
        assert!(report.error.is_none());
    }
    let next = recover_exclusive_stores(&mut stores, 1, true)
        .await
        .unwrap();
    assert_eq!((next[1].processed, next[2].processed), (0, 0));
    assert_eq!(
        effects(&primary).await,
        [(30, "orders".into(), "solo".into())]
    );
    assert_eq!(
        effects(&ancillary).await,
        [(130, "orders".into(), "solo".into())]
    );
    for (store, own, ordinary) in [
        (&first, first_job, first_ordinary),
        (&second, second_job, second_ordinary),
    ] {
        let row = store.inspect(TENANT, own).await.unwrap().unwrap();
        let neighbor = store.inspect(TENANT, ordinary).await.unwrap().unwrap();
        assert_eq!((row.status, row.attempts), (JobStatus::Completed, 1));
        assert_eq!((neighbor.status, neighbor.attempts), (JobStatus::Ready, 0));
    }
    primary.close().await;
    ancillary.close().await;
    eprintln!(
        "latched sweep touched no database; an unavailable first store did not stop each healthy store from settling its own exclusive row"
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
