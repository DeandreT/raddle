//! Public hosted listener registration on separate PostgreSQL sessions.
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use chrono::{DateTime, Utc};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_host::{Host, HostError, HostHandle, PollSettings, RestartPolicy, ServiceFailure};
use raddle_postgres::{
    Delivery, DeliveryKind, HandlerFailure, Job, JobStatus, RetryPolicy, Store, Worker,
    cluster::{AgentSpec, Cluster, ClusterOptions, LEADER_AGENT, Lease, Node},
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::{
    sync::{Notify, watch},
    task::JoinHandle,
    time,
};
use uuid::Uuid;

#[path = "postgres_exclusive_inbox/shutdown_release.rs"]
mod shutdown_release;

const ENDPOINT: &str = "orders";
const TENANT: &str = "tenant-a";
const WAIT: Duration = Duration::from_secs(25);

#[derive(Deserialize, Serialize)]
struct Order(i32);

impl WireMessage for Order {
    const NAME: &'static str = "test.host-exclusive-order";
    const VERSION: u32 = 1;
}

#[derive(Default)]
struct Gate {
    entered: Notify,
    finish: Notify,
    reject: bool,
    expire_assignment: bool,
}

async fn start(
    pool: &PgPool,
    policy: &ClusterOptions,
    label: &'static str,
    gate: Option<Arc<Gate>>,
) -> (Cluster, Node, HostHandle, JoinHandle<Result<(), HostError>>) {
    let cluster = Cluster::connect(pool.clone(), policy.clone())
        .await
        .unwrap();
    let node = cluster.register(label, &["receiver"]).await.unwrap();
    let store = Store::new(pool.clone());
    let settings = PollSettings::new(8, Duration::from_millis(100)).unwrap();
    let mut host = Host::new(WAIT).unwrap();
    host.service("orders-listener", RestartPolicy::NEVER, {
        let cluster = cluster.clone();
        let node = node.clone();
        move |context| {
            let mut worker = Worker::new(store.clone(), RetryPolicy::default());
            let gate = gate.clone();
            worker
                .handle::<Order, _>(ENDPOINT, Codecs::default(), move |order, scope| {
                    let gate = gate.clone();
                    Box::pin(async move {
                        let envelope = scope.envelope().unwrap().unwrap();
                        sqlx::query("INSERT INTO handled_orders VALUES ($1, $2, $3, $4)")
                            .bind(order.0)
                            .bind(label)
                            .bind(envelope.id())
                            .bind(envelope.to_vec().unwrap())
                            .execute(scope.connection())
                            .await
                            .unwrap();
                        if let Some(gate) = gate {
                            gate.entered.notify_one();
                            gate.finish.notified().await;
                            if gate.reject {
                                return Err(HandlerFailure::Reject);
                            }
                            if gate.expire_assignment {
                                shutdown_release::expire_assignment(scope.connection()).await;
                            }
                        }
                        Ok(())
                    })
                })
                .unwrap();
            let mut listener = worker
                .into_exclusive_inbox(TENANT, ENDPOINT)
                .unwrap()
                .coordinated(cluster.clone(), node.clone())
                .unwrap();
            async move { raddle_host::postgres_exclusive_inbox(&mut listener, settings, context).await }
        }
    })
    .unwrap();
    let handle = host.handle();
    (cluster, node, handle, tokio::spawn(host.run()))
}

async fn stage(store: &Store, kind: DeliveryKind, order: i32) -> (Uuid, Envelope) {
    let envelope = Envelope::encode(&Order(order)).unwrap();
    let now = Utc::now();
    let mut scope = store.begin().await.unwrap();
    let job = scope
        .stage_received(
            "fixture",
            TENANT,
            &envelope,
            &[Delivery::new(kind, ENDPOINT, now)],
        )
        .await
        .unwrap()[0];
    scope.commit(now).await.unwrap();
    (job, envelope)
}

async fn wait_ready(handle: &HostHandle) {
    time::timeout(WAIT, async {
        while !handle.snapshot().ready {
            time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
}

async fn heartbeat(cluster: &Cluster, node: &Node) -> DateTime<Utc> {
    cluster
        .members(8)
        .await
        .unwrap()
        .into_iter()
        .find(|member| member.instance == node.instance())
        .unwrap()
        .heartbeat_at
}

async fn wait_completed(store: &Store, job: Uuid) {
    assert_eq!(
        wait_status(store, job, JobStatus::Completed).await.attempts,
        1
    );
}

async fn wait_status(store: &Store, job: Uuid, status: JobStatus) -> Job {
    time::timeout(WAIT, async {
        loop {
            let record = store.inspect(TENANT, job).await.unwrap().unwrap();
            if record.status == status {
                return record;
            }
            time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap()
}

async fn setup(pool: &PgPool) -> ClusterOptions {
    create_effects(pool).await;
    ClusterOptions::new(
        "orders-cluster",
        &["receiver"],
        vec![AgentSpec::exclusive_inbox(ENDPOINT, "receiver").unwrap()],
    )
    .unwrap()
    .with_timing(Duration::from_secs(90), Duration::from_secs(45), WAIT)
    .unwrap()
}

async fn create_effects(pool: &PgPool) {
    sqlx::query(
        "CREATE TABLE handled_orders (
            value integer PRIMARY KEY, host text, message_id uuid, envelope bytea
        )",
    )
    .execute(pool)
    .await
    .unwrap();
}

fn start_pinned(
    store: Store,
    cluster: Cluster,
    node: Node,
    label: &'static str,
    leadership: watch::Receiver<Option<Lease>>,
    standby_observed: Option<Arc<Notify>>,
) -> (HostHandle, JoinHandle<Result<(), HostError>>) {
    let settings = PollSettings::new(8, Duration::from_millis(100)).unwrap();
    let mut host = Host::new(WAIT).unwrap();
    host.service("leader-orders", RestartPolicy::NEVER, move |context| {
        let mut worker = Worker::new(store.clone(), RetryPolicy::default());
        worker
            .handle::<Order, _>(ENDPOINT, Codecs::default(), move |order, scope| {
                Box::pin(async move {
                    let envelope = scope.envelope().unwrap().unwrap();
                    sqlx::query("INSERT INTO handled_orders VALUES ($1, $2, $3, $4)")
                        .bind(order.0)
                        .bind(label)
                        .bind(envelope.id())
                        .bind(envelope.to_vec().unwrap())
                        .execute(scope.connection())
                        .await
                        .unwrap();
                    Ok(())
                })
            })
            .unwrap();
        let (cluster, node) = (cluster.clone(), node.clone());
        let leadership = leadership.clone();
        let standby_observed = standby_observed.clone();
        async move {
            let mut listener = worker
                .into_exclusive_inbox(TENANT, ENDPOINT)
                .unwrap()
                .coordinated_at_leader(cluster, node, leadership)
                .await
                .unwrap();
            if let Some(observed) = standby_observed {
                assert!(!listener.poll(8).await.unwrap());
                observed.notify_one();
            }
            raddle_host::postgres_exclusive_inbox(&mut listener, settings, context).await
        }
    })
    .unwrap();
    (host.handle(), tokio::spawn(host.run()))
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn registered_leader_pinned_listener_follows_the_supplied_elected_leader(pool: PgPool) {
    create_effects(&pool).await;
    let peer = PgPoolOptions::new()
        .max_connections(4)
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let options = ClusterOptions::new(
        "orders-cluster",
        &["receiver"],
        vec![AgentSpec::leader("receiver").unwrap()],
    )
    .unwrap()
    .with_timing(Duration::from_secs(120), Duration::from_secs(90), WAIT)
    .unwrap();
    let cluster = Cluster::connect(pool.clone(), options.clone())
        .await
        .unwrap();
    let successor = Cluster::connect(peer.clone(), options).await.unwrap();
    let first = cluster.register("first", &["receiver"]).await.unwrap();
    let next = successor.register("next", &["receiver"]).await.unwrap();
    let original_lease = cluster.acquire_leadership(&first).await.unwrap().unwrap();
    assert!(successor.acquire_leadership(&next).await.unwrap().is_none());

    let store = Store::new(pool.clone());
    let (first_job, first_envelope) = stage(&store, DeliveryKind::LeaderPinnedInbox, 10).await;
    let (next_authority, next_leadership) = watch::channel(None);
    let standby_observed = Arc::new(Notify::new());
    let (next_host, next_task) = start_pinned(
        Store::new(peer.clone()),
        successor.clone(),
        next.clone(),
        "next",
        next_leadership,
        Some(standby_observed.clone()),
    );
    time::timeout(WAIT, standby_observed.notified())
        .await
        .unwrap();
    assert!(next_host.snapshot().running);
    assert!(!next_host.snapshot().ready);
    successor.heartbeat(&next).await.unwrap();
    let pending = store.inspect(TENANT, first_job).await.unwrap().unwrap();
    assert_eq!((pending.status, pending.attempts), (JobStatus::Ready, 0));

    let mut ordinary = Worker::new(store.clone(), RetryPolicy::default());
    ordinary
        .handle::<Order, _>(ENDPOINT, Codecs::default(), |_, _| {
            Box::pin(async { panic!("ordinary worker must not claim pinned custody") })
        })
        .unwrap();
    assert_eq!(ordinary.run_once(8).await.unwrap(), 0);
    let (_first_authority, first_leadership) = watch::channel(Some(original_lease.clone()));
    let (first_host, first_task) = start_pinned(
        store.clone(),
        cluster.clone(),
        first.clone(),
        "first",
        first_leadership,
        None,
    );
    wait_ready(&first_host).await;
    wait_completed(&store, first_job).await;
    let held = cluster.assignments(8).await.unwrap();
    assert_eq!(held.len(), 1);
    assert_eq!(held[0].agent, LEADER_AGENT);
    assert_eq!(held[0].owner, Some(first.instance()));
    assert_eq!(held[0].epoch, original_lease.epoch());

    // The first host retains the obsolete token. The database fence must
    // demote it even before the application delivers the next owner's token.
    cluster.release(&original_lease).await.unwrap();
    let replacement = successor.acquire_leadership(&next).await.unwrap().unwrap();
    assert_eq!(replacement.epoch(), original_lease.epoch() + 1);
    let (dormant, envelope) = stage(&store, DeliveryKind::LeaderPinnedInbox, 20).await;
    time::timeout(WAIT, async {
        while first_host.snapshot().ready {
            time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert!(first_host.snapshot().running);
    assert!(!next_host.snapshot().ready);
    let pending = store.inspect(TENANT, dormant).await.unwrap().unwrap();
    assert_eq!((pending.status, pending.attempts), (JobStatus::Ready, 0));
    assert_eq!(pending.message_id, envelope.id());

    next_authority.send(Some(replacement.clone())).unwrap();
    wait_ready(&next_host).await;
    wait_completed(&store, dormant).await;
    assert!(!first_host.snapshot().ready);
    let effects: Vec<(i32, String, Uuid, Vec<u8>)> =
        sqlx::query_as("SELECT * FROM handled_orders ORDER BY value")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        effects,
        [
            (
                10,
                "first".into(),
                first_envelope.id(),
                first_envelope.to_vec().unwrap()
            ),
            (20, "next".into(), envelope.id(), envelope.to_vec().unwrap()),
        ],
    );
    first_host.shutdown();
    next_host.shutdown();
    for task in [first_task, next_task] {
        time::timeout(WAIT, task).await.unwrap().unwrap().unwrap();
    }
    let retained = successor.assignments(8).await.unwrap();
    assert_eq!(retained.len(), 1);
    assert_eq!(retained[0].owner, Some(next.instance()));
    assert_eq!(retained[0].epoch, replacement.epoch());
    assert!(retained[0].live);
    successor.release(&replacement).await.unwrap();
    cluster.leave(&first).await.unwrap();
    successor.leave(&next).await.unwrap();
    peer.close().await;
    println!(
        "healthy standby left {first_job} Ready at zero attempts; leader {} epoch {} handled it; elected successor {} epoch {} stayed standby until given authority, then completed original dormant job {dormant} message {} on attempt 1",
        first.instance(),
        original_lease.epoch(),
        next.instance(),
        replacement.epoch(),
        envelope.id()
    );
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn registered_exclusive_listener_holds_idle_ownership_and_hands_off_after_departure(
    pool: PgPool,
) {
    let peer = PgPoolOptions::new()
        .max_connections(4)
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let options = setup(&pool).await;
    let gate = Arc::new(Gate::default());
    let (cluster, first_node, first, first_task) =
        start(&pool, &options, "first", Some(gate.clone())).await;
    wait_ready(&first).await;
    let (_, next_node, next, next_task) = start(&peer, &options, "successor", None).await;
    let before = heartbeat(&cluster, &next_node).await;
    time::timeout(WAIT, async {
        while heartbeat(&cluster, &next_node).await <= before {
            time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert!(!next.snapshot().ready);
    let owned = cluster.assignments(1).await.unwrap().remove(0);
    assert_eq!(owned.agent, "listener.pg-inbox.orders");
    assert_eq!(owned.owner, Some(first_node.instance()));
    assert!(owned.live);

    let store = Store::new(pool.clone());
    let (ordinary, _) = stage(&store, DeliveryKind::Local, 0).await;
    let mut general = Worker::new(store.clone(), RetryPolicy::default());
    general
        .handle::<Order, _>(ENDPOINT, Codecs::default(), |order, _| {
            Box::pin(async move {
                assert_eq!(order.0, 0);
                Ok(())
            })
        })
        .unwrap();
    assert_eq!(general.run_once(1).await.unwrap(), 1);
    wait_completed(&store, ordinary).await;

    let (first_job, first_envelope) = stage(&store, DeliveryKind::ExclusiveInbox, 10).await;
    time::timeout(WAIT, gate.entered.notified()).await.unwrap();
    let (pending_job, pending_envelope) = stage(&store, DeliveryKind::ExclusiveInbox, 20).await;
    assert_eq!(general.run_once(1).await.unwrap(), 0);
    let pending = store.inspect(TENANT, pending_job).await.unwrap().unwrap();
    assert_eq!((pending.status, pending.attempts), (JobStatus::Ready, 0));
    assert_eq!(pending.message_id, pending_envelope.id());

    let (departed, old_node) = (cluster.clone(), first_node.clone());
    let mut leaving = tokio::spawn(async move { departed.leave(&old_node).await });
    assert!(
        time::timeout(Duration::from_millis(150), &mut leaving)
            .await
            .is_err()
    );
    assert!(!next.snapshot().ready);
    let uncommitted: i64 = sqlx::query_scalar("SELECT count(*) FROM handled_orders")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(uncommitted, 0);
    gate.finish.notify_one();
    time::timeout(WAIT, &mut leaving)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    wait_completed(&store, first_job).await;

    wait_ready(&next).await;
    wait_completed(&store, pending_job).await;
    assert!(matches!(
        time::timeout(WAIT, first_task).await.unwrap().unwrap(),
        Err(HostError::ServiceFailed {
            failure: ServiceFailure::Permanent,
            ..
        })
    ));
    let replacement = cluster.assignments(1).await.unwrap().remove(0);
    assert_eq!(replacement.owner, Some(next_node.instance()));
    assert_eq!(replacement.epoch, owned.epoch + 1);
    assert!(replacement.live);
    assert!(!first.snapshot().ready);
    let members = cluster.members(8).await.unwrap();
    assert_eq!(members.len(), 1);
    assert_eq!(members[0].instance, next_node.instance());

    let effects: Vec<(i32, String, Uuid, Vec<u8>)> =
        sqlx::query_as("SELECT * FROM handled_orders ORDER BY value")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        effects,
        [
            (
                10,
                "first".into(),
                first_envelope.id(),
                first_envelope.to_vec().unwrap(),
            ),
            (
                20,
                "successor".into(),
                pending_envelope.id(),
                pending_envelope.to_vec().unwrap(),
            ),
        ]
    );
    eprintln!(
        "owner={} epoch={} completed={first_job} message={}; successor={} epoch={} recovered dormant={pending_job} message={}; both committed once with original envelope bytes",
        first_node.instance(),
        owned.epoch,
        first_envelope.id(),
        next_node.instance(),
        replacement.epoch,
        pending_envelope.id(),
    );
    next.shutdown();
    time::timeout(WAIT, next_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let released = cluster.assignments(1).await.unwrap().remove(0);
    assert_eq!((released.owner, released.epoch), (None, replacement.epoch));
    peer.close().await;
    eprintln!(
        "two registered hosts: idle first owner, live standby; ordinary worker left the pending job Ready at zero attempts; departure waited for the fenced handler; departed service stopped; clean shutdown released ownership"
    );
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn registered_exclusive_listener_cannot_reject_after_departure(pool: PgPool) {
    let options = setup(&pool).await;
    let gate = Arc::new(Gate {
        reject: true,
        ..Gate::default()
    });
    let (_, node, handle, task) = start(&pool, &options, "first", Some(gate.clone())).await;
    wait_ready(&handle).await;
    let store = Store::new(pool.clone());

    let (live_job, _) = stage(&store, DeliveryKind::ExclusiveInbox, 10).await;
    time::timeout(WAIT, gate.entered.notified()).await.unwrap();
    gate.finish.notify_one();
    let rejected = wait_status(&store, live_job, JobStatus::Dead).await;
    assert_eq!(rejected.last_error.as_deref(), Some("rejected"));

    let peer = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(
            pool.connect_options()
                .as_ref()
                .clone()
                .application_name("exclusive-departure"),
        )
        .await
        .unwrap();
    let cluster = Cluster::connect(peer.clone(), options).await.unwrap();
    let (job, envelope) = stage(&store, DeliveryKind::ExclusiveInbox, 20).await;
    time::timeout(WAIT, gate.entered.notified()).await.unwrap();
    let leaving = tokio::spawn(async move { cluster.leave(&node).await });
    time::timeout(WAIT, async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity
                 WHERE datname=current_database() AND application_name='exclusive-departure'
                   AND wait_event_type='Lock')",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            if waiting {
                break;
            }
            time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    gate.finish.notify_one();
    time::timeout(WAIT, leaving)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(
        time::timeout(WAIT, task).await.unwrap().unwrap(),
        Err(HostError::ServiceFailed {
            failure: ServiceFailure::Permanent,
            ..
        })
    ));
    let abandoned = store.inspect(TENANT, job).await.unwrap().unwrap();
    assert_eq!(abandoned.message_id, envelope.id());
    assert_eq!(
        (abandoned.status, abandoned.attempts),
        (JobStatus::Active, 1)
    );
    assert!(abandoned.last_error.is_none());
    let effects: i64 = sqlx::query_scalar("SELECT count(*) FROM handled_orders")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(effects, 0);
    peer.close().await;
    eprintln!(
        "the live owner recorded rejection after rollback; waiting departure revoked ownership before the second rejection could be recorded, leaving the original claim for recovery"
    );
}
