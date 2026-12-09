//! Process-level qualification of the public hosted PostgreSQL inbox.
#![cfg(unix)]
#![allow(clippy::unwrap_used)]

use std::io::{BufRead, BufReader, Write};
use std::os::unix::process::ExitStatusExt;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::Duration;

use chrono::{DateTime, Utc};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_host::{Host, PollSettings, RestartPolicy, RuntimeMode, postgres_exclusive_inbox};
use raddle_postgres::cluster::{AgentSpec, Cluster, ClusterOptions};
use raddle_postgres::{Delivery, DeliveryKind, Job, JobStatus, RetryPolicy, Store, Worker};
use serde::{Deserialize, Serialize};
use sqlx::{ConnectOptions, PgPool};
use tokio::{sync::mpsc, time};
use uuid::Uuid;

const NAMESPACE: &str = "process-loss";
const ENDPOINT: &str = "orders";
const TENANT: &str = "qualified";
const WAIT: Duration = Duration::from_secs(45);
const SAMPLE: Duration = Duration::from_millis(35);
const MEMBER_TTL: Duration = Duration::from_secs(8);
const ASSIGNMENT_TTL: Duration = Duration::from_secs(55);
const OPERATION_BUDGET: Duration = Duration::from_secs(14);
const HANDLER_TIMEOUT: Duration = Duration::from_secs(20);
const POLL_INTERVAL: Duration = Duration::from_millis(150);

#[derive(Serialize, Deserialize)]
struct Order(i32);

impl WireMessage for Order {
    const NAME: &'static str = "test.host-exclusive-process-loss";
    const VERSION: u32 = 1;
}

fn options() -> ClusterOptions {
    ClusterOptions::new(
        NAMESPACE,
        &["receiver"],
        vec![AgentSpec::exclusive_inbox(ENDPOINT, "receiver").unwrap()],
    )
    .unwrap()
    .with_timing(MEMBER_TTL, ASSIGNMENT_TTL, OPERATION_BUDGET)
    .unwrap()
}

// The parent owns both handles. A failed assertion kills and reaps only its
// live children. PIDs in the receipt come from Command::spawn, not discovery.
struct HostProcess {
    child: Child,
    output: mpsc::UnboundedReceiver<String>,
}

impl HostProcess {
    fn start(pool: &PgPool, label: &'static str) -> Self {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--ignored",
                "--exact",
                "exclusive_listener_child",
                "--nocapture",
            ])
            .env(
                "RADDLE_EXCLUSIVE_LOSS_DATABASE",
                pool.connect_options().to_url_lossy().as_str(),
            )
            .env("RADDLE_EXCLUSIVE_LOSS_LABEL", label)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let pid = child.id();
        eprintln!("launched host={label} pid={pid}");
        let stdout = child.stdout.take().unwrap();
        let (send, output) = mpsc::unbounded_channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                if send.send(line).is_err() {
                    break;
                }
            }
        });
        Self { child, output }
    }

    async fn event(&mut self, event: &str) -> String {
        time::timeout(WAIT, async {
            while let Some(line) = self.output.recv().await {
                if let Some(value) = line.strip_prefix(event) {
                    eprintln!("pid={} {line}", self.child.id());
                    return value.to_owned();
                }
            }
            panic!("pid={} exited before {event}", self.child.id());
        })
        .await
        .unwrap()
    }

    async fn exit(&mut self) -> ExitStatus {
        time::timeout(WAIT, async {
            loop {
                if let Some(status) = self.child.try_wait().unwrap() {
                    return status;
                }
                time::sleep(SAMPLE).await;
            }
        })
        .await
        .unwrap()
    }
}

impl Drop for HostProcess {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

#[tokio::test]
#[ignore = "subprocess called only by registered_exclusive_listener_survives_owner_process_loss"]
async fn exclusive_listener_child() {
    let Ok(url) = std::env::var("RADDLE_EXCLUSIVE_LOSS_DATABASE") else {
        return;
    };
    let label = if std::env::var("RADDLE_EXCLUSIVE_LOSS_LABEL").unwrap() == "owner" {
        "owner"
    } else {
        "successor"
    };
    let pool = PgPool::connect(&url).await.unwrap();
    let coordinator = Cluster::connect(pool.clone(), options()).await.unwrap();
    let node = coordinator.register(label, &["receiver"]).await.unwrap();
    println!("registered {}", node.instance());
    let store = Store::new(pool);
    let settings = PollSettings::new(8, POLL_INTERVAL).unwrap();
    let mut host = Host::with_mode(RuntimeMode::Balanced, Duration::from_secs(5)).unwrap();
    host.service("orders-listener", RestartPolicy::NEVER, move |cx| {
        let policy = RetryPolicy::try_new(
            Duration::from_secs(1),
            Duration::from_secs(1),
            HANDLER_TIMEOUT,
        )
        .unwrap();
        let mut worker = Worker::new(store.clone(), policy);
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
                    if label == "owner" && order.0 == 10 {
                        let xid: String = sqlx::query_scalar("SELECT pg_current_xact_id()::text")
                            .fetch_one(scope.connection())
                            .await
                            .unwrap();
                        println!("uncommitted {} {xid}", envelope.id());
                        std::future::pending().await
                    } else {
                        Ok(())
                    }
                })
            })
            .unwrap();
        let mut listener = worker
            .into_exclusive_inbox(TENANT, ENDPOINT)
            .unwrap()
            .coordinated(coordinator.clone(), node.clone())
            .unwrap();
        async move { postgres_exclusive_inbox(&mut listener, settings, cx).await }
    })
    .unwrap();

    let handle = host.handle();
    let (stop, mut stopping) = mpsc::channel(1);
    std::thread::spawn(move || {
        // A request or EOF from the fixture is the only cooperative stop.
        let _ = std::io::stdin().lock().read_line(&mut String::new());
        let _ = stop.blocking_send(());
    });
    let diagnostics = async {
        let mut ready = None;
        loop {
            let snapshot = handle.snapshot();
            if snapshot.running && ready != Some(snapshot.ready) {
                ready = Some(snapshot.ready);
                println!("ready {}", snapshot.ready);
            }
            tokio::select! {
                _ = stopping.recv() => { handle.shutdown(); return; }
                _ = time::sleep(SAMPLE) => {}
            }
        }
    };
    let (result, ()) = time::timeout(Duration::from_secs(100), async {
        tokio::join!(host.run(), diagnostics)
    })
    .await
    .unwrap();
    result.unwrap();
}

async fn stage(store: &Store, tenant: &str, value: i32) -> (Uuid, Envelope) {
    let env = Envelope::encode(&Order(value)).unwrap();
    let now = Utc::now();
    let mut tx = store.begin().await.unwrap();
    let job = tx
        .stage_received(
            "fixture",
            tenant,
            &env,
            &[Delivery::new(DeliveryKind::ExclusiveInbox, ENDPOINT, now)],
        )
        .await
        .unwrap()[0];
    tx.commit(now).await.unwrap();
    (job, env)
}

async fn job(store: &Store, tenant: &str, id: Uuid) -> Job {
    store.inspect(tenant, id).await.unwrap().unwrap()
}

async fn completed(store: &Store, id: Uuid) -> Job {
    time::timeout(WAIT, async {
        loop {
            let record = job(store, TENANT, id).await;
            if record.status == JobStatus::Completed {
                return record;
            }
            time::sleep(SAMPLE).await;
        }
    })
    .await
    .unwrap()
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires a disposable PostgreSQL via DATABASE_URL and task-owned subprocesses"]
async fn registered_exclusive_listener_survives_owner_process_loss(pool: PgPool) {
    let database_started_at: DateTime<Utc> =
        sqlx::query_scalar("SELECT pg_postmaster_start_time()")
            .fetch_one(&pool)
            .await
            .unwrap();
    eprintln!(
        "server started at {database_started_at}; member_ttl={MEMBER_TTL:?} assignment_ttl={ASSIGNMENT_TTL:?} poll_interval={POLL_INTERVAL:?} operation_budget={OPERATION_BUDGET:?} handler_timeout={HANDLER_TIMEOUT:?}"
    );
    sqlx::query(
        "CREATE TABLE handled_orders (value int PRIMARY KEY, host text, id uuid, envelope bytea)",
    )
    .execute(&pool)
    .await
    .unwrap();
    let cluster = Cluster::connect(pool.clone(), options()).await.unwrap();
    let store = Store::new(pool.clone());
    let mut owner = HostProcess::start(&pool, "owner");
    let owner_id: Uuid = owner.event("registered ").await.parse().unwrap();
    while owner.event("ready ").await != "true" {}
    let mut successor = HostProcess::start(&pool, "successor");
    let successor_id: Uuid = successor.event("registered ").await.parse().unwrap();
    assert_ne!(owner.child.id(), successor.child.id());
    assert_ne!(owner_id, successor_id);
    assert_eq!(successor.event("ready ").await, "false");
    let standby = cluster
        .members(8)
        .await
        .unwrap()
        .into_iter()
        .find(|m| m.instance == successor_id)
        .unwrap();
    assert_eq!(standby.roles, ["receiver"]);
    time::timeout(WAIT, async {
        loop {
            if cluster
                .members(8)
                .await
                .unwrap()
                .iter()
                .any(|m| m.instance == successor_id && m.heartbeat_at > standby.heartbeat_at)
            {
                break;
            }
            time::sleep(SAMPLE).await;
        }
    })
    .await
    .unwrap();
    let idle = cluster.assignments(1).await.unwrap().remove(0);
    assert_eq!(idle.agent, "listener.pg-inbox.orders");
    assert_eq!(
        (idle.owner, idle.epoch, idle.live),
        (Some(owner_id), 1, true)
    );

    let (positive, positive_env) = stage(&store, TENANT, 5).await;
    let handled = completed(&store, positive).await;
    assert_eq!(
        (handled.attempts, handled.message_id),
        (1, positive_env.id())
    );
    let (inflight, inflight_env) = stage(&store, TENANT, 10).await;
    let entered = owner.event("uncommitted ").await;
    let (msg, xid) = entered.split_once(' ').unwrap();
    assert_eq!(msg, inflight_env.id().to_string());
    let (dormant, dormant_env) = stage(&store, TENANT, 20).await;
    let (foreign, _) = stage(&store, "other-tenant", 30).await;
    let old = cluster.assignments(1).await.unwrap().remove(0);
    assert_eq!((old.owner, old.epoch, old.live), (Some(owner_id), 1, true));
    let old_member = cluster
        .members(8)
        .await
        .unwrap()
        .into_iter()
        .find(|m| m.instance == owner_id)
        .unwrap();
    assert_eq!(old_member.roles, ["receiver"]);
    let queued = job(&store, TENANT, dormant).await;
    assert_eq!(
        (queued.status, queued.attempts, queued.message_id),
        (JobStatus::Ready, 0, dormant_env.id())
    );
    let active = job(&store, TENANT, inflight).await;
    assert_eq!(
        (active.status, active.attempts, active.message_id),
        (JobStatus::Active, 1, inflight_env.id())
    );
    let (claim_deadline, old_generation): (DateTime<Utc>, i64) =
        sqlx::query_as("SELECT lease_until,generation FROM raddle_jobs WHERE id=$1")
            .bind(inflight)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(old_generation, 1);
    eprintln!(
        "pre-loss owner={owner_id} epoch=1 member_expires={} assignment_expires={} dormant={dormant} Ready/0 inflight={inflight} Active/1 claim_expires={claim_deadline}",
        old_member.expires_at,
        old.lease_until.unwrap()
    );

    owner.child.kill().unwrap();
    let status = owner.exit().await;
    assert_eq!(status.signal(), Some(9));
    assert!(successor.child.try_wait().unwrap().is_none());
    eprintln!("owner pid={} exited via {status}", owner.child.id());

    // Observe the crash transaction through PostgreSQL; the job claim was
    // committed separately and survives the aborted application write.
    time::timeout(WAIT, async {
        loop {
            let outcome: String = sqlx::query_scalar("SELECT pg_xact_status($1::text::xid8)")
                .bind(xid)
                .fetch_one(&pool)
                .await
                .unwrap();
            if outcome == "aborted" {
                break;
            }
            assert_eq!(outcome, "in progress");
            time::sleep(SAMPLE).await;
        }
    })
    .await
    .unwrap();
    let write_visible: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM handled_orders WHERE value=10)")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(!write_visible);
    eprintln!("transaction {xid} aborted; owner's uncommitted effect is absent");

    assert_eq!(successor.event("ready ").await, "true");
    let replacement = cluster.assignments(1).await.unwrap().remove(0);
    assert_eq!(
        (replacement.owner, replacement.epoch, replacement.live),
        (Some(successor_id), 2, true)
    );
    let activated_at: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(activated_at >= old_member.expires_at);
    assert!(activated_at < old.lease_until.unwrap());
    assert!(activated_at < claim_deadline);
    assert!(
        !cluster
            .members(8)
            .await
            .unwrap()
            .iter()
            .any(|m| m.instance == owner_id)
    );
    // Read-only diagnosis distinguishes expiry from eviction. There is no
    // stale-node observer, explicit maintenance, or assignment API in the launcher.
    let row_retained: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM raddle_cluster_members WHERE namespace=$1 AND instance=$2)",
    )
    .bind(NAMESPACE)
    .bind(owner_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(row_retained);
    let claim = job(&store, TENANT, inflight).await;
    assert_eq!((claim.status, claim.attempts), (JobStatus::Active, 1));
    eprintln!(
        "successor={successor_id} epoch=2 ready at {activated_at}; prior membership expired but row retained and old assignment deadline had not elapsed; interrupted claim still Active/1"
    );
    let delivered = completed(&store, dormant).await;
    assert_eq!(
        (delivered.attempts, delivered.message_id),
        (1, dormant_env.id())
    );
    let recovered = completed(&store, inflight).await;
    assert_eq!(
        (recovered.attempts, recovered.message_id),
        (2, inflight_env.id())
    );
    let generation: i64 = sqlx::query_scalar("SELECT generation FROM raddle_jobs WHERE id=$1")
        .bind(inflight)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(generation, old_generation + 1);
    let outside = job(&store, "other-tenant", foreign).await;
    assert_eq!((outside.status, outside.attempts), (JobStatus::Ready, 0));
    let effects: Vec<(i32, String, Uuid, Vec<u8>)> =
        sqlx::query_as("SELECT * FROM handled_orders ORDER BY value")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        effects,
        [
            (
                5,
                "owner".into(),
                positive_env.id(),
                positive_env.to_vec().unwrap()
            ),
            (
                10,
                "successor".into(),
                inflight_env.id(),
                inflight_env.to_vec().unwrap()
            ),
            (
                20,
                "successor".into(),
                dormant_env.id(),
                dormant_env.to_vec().unwrap()
            ),
        ]
    );
    eprintln!(
        "dormant={dormant} message={} Completed/1, recovered={inflight} message={} Completed/2, owner_positive={positive} message={} Completed/1; original IDs/bytes and exactly these database effects; other tenant Ready/0",
        dormant_env.id(),
        inflight_env.id(),
        positive_env.id()
    );
    successor
        .child
        .stdin
        .take()
        .unwrap()
        .write_all(b"stop\n")
        .unwrap();
    assert!(successor.exit().await.success());
    let released = cluster.assignments(1).await.unwrap().remove(0);
    assert_eq!(
        (released.owner, released.epoch, released.live),
        (None, 2, false)
    );
    let current_started_at: DateTime<Utc> = sqlx::query_scalar("SELECT pg_postmaster_start_time()")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(current_started_at, database_started_at);
    eprintln!("same database server stayed up through handoff; successor shut down cooperatively");
}
