//! Independent Balanced hosts, each with only its own START route.
#![cfg(unix)]
#![allow(clippy::unwrap_used)]

use std::{process::Stdio, sync::Arc, time::Duration};

use chrono::Utc;
use raddle::{
    grouping::GroupId,
    transport::Transport,
    wire::{Codecs, Envelope, WireMessage},
};
use raddle_host::{Host, PostgresAgentListener, PostgresAgentPlacement, ServiceFailure};
use raddle_postgres::{
    RetryPolicy, Store, Worker,
    cluster::{AgentSpec, Cluster, ClusterOptions, Node},
    native_queue::{AssignedShard, QueueShards},
};
use serde::{Deserialize, Serialize};
use sqlx::{ConnectOptions, PgPool};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::Command,
    sync::{Notify, watch},
    time::{sleep, timeout},
};

const DB: &str = "RADDLE_HOST_SHARD_HANDOFF_DB";
const WAIT: Duration = Duration::from_secs(30);
const TENANT: &str = "tenant";

#[derive(Serialize, Deserialize)]
struct Update(i32);
impl WireMessage for Update {
    const NAME: &'static str = "test.host.shard-update";
    const VERSION: u32 = 1;
}

#[derive(Default)]
struct Gates {
    entered: Notify,
    withdrawing: Notify,
    close: Notify,
    processed: Notify,
}

struct Receiver {
    shard: AssignedShard,
    gates: Arc<Gates>,
    role: Role,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    Retiring,
    Standby,
    Recovery,
}

impl PostgresAgentListener for Receiver {
    async fn run(&mut self, mut stop: watch::Receiver<bool>) -> Result<(), ServiceFailure> {
        // Join an admitted poll even when shutdown arrives inside its handler.
        let count = if self.role == Role::Recovery { 2 } else { 1 };
        for _ in 0..count {
            if *stop.borrow() {
                return Ok(());
            }
            let poll = self.shard.poll(Utc::now(), 8).await.unwrap();
            assert!(poll.processed);
            assert_eq!(
                poll.admitted,
                if self.role == Role::Retiring { 3 } else { 0 }
            );
        }
        self.gates.processed.notify_one();
        stop.wait_for(|stop| *stop).await.unwrap();
        Ok(())
    }

    async fn withdraw(self) -> Result<(), ServiceFailure> {
        if self.role == Role::Retiring {
            self.gates.withdrawing.notify_one();
            self.gates.close.notified().await;
        }
        self.shard.close().await.unwrap();
        Ok(())
    }
}

fn topology() -> QueueShards {
    QueueShards::new("host_transport", "orders", 2).unwrap()
}

async fn member(
    pool: &PgPool,
    label: &str,
    role: Role,
    gates: Arc<Gates>,
) -> (Host, Cluster, Node, PostgresAgentPlacement) {
    let topology = topology();
    let slot = topology.slot_for(
        TENANT,
        Some(&GroupId::new("same")),
        &Envelope::encode(&Update(1)).unwrap(),
    );
    let shard = topology.shards()[slot].clone();
    let options = ClusterOptions::new(
        "host-handoff",
        &["receiver"],
        vec![
            AgentSpec::leader("receiver").unwrap(),
            shard.agent_spec("receiver").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(
        Duration::from_secs(60),
        Duration::from_secs(15),
        Duration::from_secs(5),
    )
    .unwrap();
    let cluster = Cluster::connect(pool.clone(), options).await.unwrap();
    let node = cluster.register(label, &["receiver"]).await.unwrap();
    let mut host = Host::new(WAIT).unwrap();
    let authority = cluster.clone();
    let store = Store::new(pool.clone());
    let agent = shard.agent().to_owned();
    let route = host
        .postgres_startable_listener(cluster.clone(), node.clone(), &agent, move |lease, stop| {
            let (store, shard, authority, gates) = (
                store.clone(),
                shard.clone(),
                authority.clone(),
                gates.clone(),
            );
            async move {
                let policy = RetryPolicy::try_new(
                    Duration::from_millis(50),
                    Duration::from_millis(100),
                    Duration::from_secs(10),
                )
                .unwrap();
                let mut worker = Worker::new(store, policy);
                let epoch = lease.epoch();
                let entered = gates.clone();
                worker
                    .handle::<Update, _>(shard.name(), Codecs::default(), move |update, scope| {
                        let mut stop = stop.clone();
                        let entered = entered.clone();
                        Box::pin(async move {
                            let exclusive: bool =
                                sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(976341)")
                                    .fetch_one(scope.connection())
                                    .await
                                    .unwrap();
                            assert!(exclusive, "same-key handlers overlapped");
                            sqlx::query("INSERT INTO effects VALUES ($1,$2)")
                                .bind(update.0)
                                .bind(epoch)
                                .execute(scope.connection())
                                .await
                                .unwrap();
                            match role {
                                Role::Retiring => {
                                    assert_eq!(update.0, 1);
                                    entered.entered.notify_one();
                                    stop.wait_for(|stop| *stop).await.unwrap();
                                }
                                Role::Standby => {
                                    assert_eq!(update.0, 2);
                                    println!("uncommitted {epoch}");
                                    std::future::pending::<()>().await;
                                }
                                Role::Recovery => {}
                            }
                            Ok(())
                        })
                    })
                    .unwrap();
                let shard = shard
                    .activate(worker, TENANT, authority, lease)
                    .await
                    .unwrap()
                    .unwrap();
                Ok(Receiver { shard, gates, role })
            }
        })
        .unwrap();
    let placement = PostgresAgentPlacement::new(cluster.clone(), node.clone(), vec![route]);
    (host, cluster, node, placement)
}

#[tokio::test]
#[ignore = "child of joined_departure_then_hard_loss"]
async fn standby_process() {
    let Ok(url) = std::env::var(DB) else { return };
    let pool = PgPool::connect(&url).await.unwrap();
    let (host, _, _, mut placement) = member(&pool, "standby", Role::Standby, Arc::default()).await;
    let running = tokio::spawn(host.run());
    let pass = placement.tick().await.unwrap();
    assert!(!pass.leader && pass.queued == 0);
    println!("standby blocked");
    let mut line = String::new();
    std::io::stdin().read_line(&mut line).unwrap();
    assert_eq!(line.trim(), "tick");
    assert_eq!(placement.tick().await.unwrap().queued, 1);
    panic!("standby returned before process loss: {:?}", running.await);
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL and an owned child process"]
async fn joined_departure_then_hard_loss(pool: PgPool) {
    timeout(WAIT + WAIT, async {
        let topology = topology();
        topology.provision(&pool).await.unwrap();
        sqlx::query("CREATE TABLE effects (number int PRIMARY KEY, epoch bigint, ordinal bigint GENERATED ALWAYS AS IDENTITY)")
            .execute(&pool)
            .await
            .unwrap();
        let publisher = topology
            .publisher(pool.clone(), TENANT, |_| Some(GroupId::new("same")))
            .unwrap();
        let mut ids = Vec::new();
        for i in 1..=3 {
            let original = Envelope::encode(&Update(i)).unwrap();
            ids.push(original.id());
            publisher
                .publish_scoped("orders", Some(TENANT), &original)
                .await
                .unwrap();
        }
        let gates = Arc::new(Gates::default());
        let (host, cluster, node, mut placement) =
            member(&pool, "source", Role::Retiring, gates.clone()).await;
        let handle = host.handle();
        let running = tokio::spawn(host.run());
        assert_eq!(placement.tick().await.unwrap().queued, 1);
        gates.entered.notified().await;
        handle.shutdown();
        gates.withdrawing.notified().await;
        assert!(!running.is_finished());
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "standby_process", "--ignored", "--nocapture"])
            .env(DB, pool.connect_options().to_url_lossy().as_str())
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        while !lines.next_line().await.unwrap().unwrap().ends_with("standby blocked") {}
        assert!(!running.is_finished());
        gates.close.notify_one();
        running.await.unwrap().unwrap();
        cluster.leave(&node).await.unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(b"tick\n")
            .await
            .unwrap();
        assert_eq!(lines.next_line().await.unwrap().unwrap(), "uncommitted 2");
        child.start_kill().unwrap();
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(child.wait().await.unwrap().signal(), Some(9));
        let effects = || {
            sqlx::query_as::<_, (i32, i64)>("SELECT number,epoch FROM effects ORDER BY ordinal")
                .fetch_all(&pool)
        };
        assert_eq!(effects().await.unwrap(), [(1, 1)]);
        let gates = Arc::new(Gates::default());
        let (host, cluster, node, mut placement) =
            member(&pool, "recovery", Role::Recovery, gates.clone()).await;
        let handle = host.handle();
        let running = tokio::spawn(host.run());
        assert!(!placement.tick().await.unwrap().leader);
        // Reap the killed process above. Wait for both independent lease
        // deadlines before recovering; expiry itself cannot confirm a join.
        let seconds: f64 = sqlx::query_scalar(
            "SELECT EXTRACT(EPOCH FROM
            GREATEST(max(a.lease_until),max(j.lease_until))-clock_timestamp())::float8
            FROM raddle_cluster_agents a CROSS JOIN raddle_jobs j WHERE a.namespace='host-handoff'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        sleep(Duration::from_secs_f64(seconds.max(0.0)) + Duration::from_millis(50)).await;
        assert_eq!(placement.tick().await.unwrap().queued, 1);
        gates.processed.notified().await;
        handle.shutdown();
        running.await.unwrap().unwrap();
        cluster.leave(&node).await.unwrap();
        assert_eq!(effects().await.unwrap(), [(1, 1), (2, 3), (3, 3)]);
        for (id, attempts) in ids.into_iter().zip([1, 2, 1]) {
            let state: (String, i32, i64) = sqlx::query_as(
                "SELECT status,attempts,generation FROM raddle_jobs WHERE message_id=$1",
            )
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(state, ("completed".into(), attempts, i64::from(attempts)));
        }
    })
    .await
    .unwrap();
}
