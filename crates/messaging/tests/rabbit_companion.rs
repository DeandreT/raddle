//! Assigned RabbitMQ delivery and PostgreSQL callback custody.
#![cfg(feature = "rabbitmq-durable-shards")]
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use raddle::{
    grouping::{Dispatch, DispatchOptions, GroupId},
    wire::{Codecs, Envelope, WireMessage},
};
use raddle_host::{Host, HostError, HostHandle, ServiceFailure};
use raddle_messaging::{RabbitCompanion, TrustedOrigin};
use raddle_postgres::{
    ExclusiveInbox, RetryPolicy, Store, Worker,
    cluster::{AgentSpec, Cluster, ClusterError, ClusterOptions, Lease, Node},
};
use raddle_rabbitmq::{Connection, NativeAckShards};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::{
    sync::{Notify, mpsc},
    time::{sleep, timeout},
};
use uuid::Uuid;

const TENANT: &str = "orders";
const WAIT: Duration = Duration::from_secs(30);

#[derive(Serialize, Deserialize)]
struct Work(i32);
impl WireMessage for Work {
    const NAME: &'static str = "test.rabbit.companion";
    const VERSION: u32 = 1;
}

fn binding(shards: &NativeAckShards, i: usize) -> RabbitCompanion {
    RabbitCompanion::new(
        shards.clone(),
        i,
        TrustedOrigin::authenticated(TENANT, "test-rabbit", None).unwrap(),
        |e| e.decode::<Work>().is_ok_and(|work| work.0 > 0),
    )
    .unwrap()
}

fn message(n: i32, group: &str) -> Envelope {
    Envelope::encode(&Work(n))
        .unwrap()
        .with_dispatch(Dispatch::resolved(
            Some(GroupId::new(group)),
            Some("preserved".into()),
        ))
        .unwrap()
}

#[test]
fn numbered_binding_requires_authorized_resolved_group() {
    let shards = NativeAckShards::new("orders", 2).unwrap();
    let a = binding(&shards, 0);
    let b = binding(&shards, 1);
    assert_eq!(a.destination(), "global-orders1");
    assert_eq!(b.destination(), "global-orders2");
    let original = message(1, "");
    assert_ne!(a.accepts(&original), b.accepts(&original));
    let bare = Envelope::encode(&Work(1)).unwrap();
    let unresolved = bare
        .clone()
        .with_dispatch(Dispatch::explicit(DispatchOptions {
            group: Some(GroupId::new("")),
            partition_key: None,
        }))
        .unwrap();
    for invalid in [bare, unresolved, message(0, "")] {
        assert!(!a.accepts(&invalid) && !b.accepts(&invalid));
    }
}

struct Fixture {
    store: Store,
    cluster: Cluster,
    leader: Lease,
    nodes: [Node; 2],
    shards: NativeAckShards,
    direct: Connection,
    gate: Arc<Notify>,
    entered: mpsc::UnboundedSender<(Uuid, i64)>,
}

async fn connection() -> Connection {
    Connection::connect(&std::env::var("RADDLE_RABBITMQ_TEST_URI").unwrap())
        .await
        .unwrap()
}

async fn fixture(pool: &PgPool) -> (Fixture, mpsc::UnboundedReceiver<(Uuid, i64)>) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    sqlx::query("CREATE TABLE effects (id uuid PRIMARY KEY, epoch bigint, n int UNIQUE)")
        .execute(pool)
        .await
        .unwrap();
    let shards = NativeAckShards::new(&format!("r{}-", Uuid::new_v4().simple()), 2).unwrap();
    let direct = connection().await;
    shards.declare(&direct).await.unwrap();
    let mut agents = vec![AgentSpec::leader("worker").unwrap()];
    for i in 0..2 {
        agents
            .push(AgentSpec::exclusive_inbox(binding(&shards, i).destination(), "worker").unwrap());
    }
    let options = ClusterOptions::new("orders", &["worker"], agents)
        .unwrap()
        .with_timing(WAIT * 8, WAIT * 6, WAIT)
        .unwrap();
    let cluster = Cluster::connect(pool.clone(), options).await.unwrap();
    let a = cluster.register("a", &["worker"]).await.unwrap();
    let b = cluster.register("b", &["worker"]).await.unwrap();
    let leader = cluster.acquire_leadership(&a).await.unwrap().unwrap();
    let (entered, events) = mpsc::unbounded_channel();
    (
        Fixture {
            store,
            cluster,
            leader,
            nodes: [a, b],
            shards,
            direct,
            gate: Arc::default(),
            entered,
        },
        events,
    )
}

struct Running {
    stop: HostHandle,
    task: tokio::task::JoinHandle<Result<(), raddle_host::HostError>>,
    lease: Lease,
    session: Connection,
}

impl Running {
    async fn finish(self) {
        self.stop.shutdown();
        timeout(WAIT, self.task).await.unwrap().unwrap().unwrap();
        self.session.close().await.unwrap();
    }
}

impl Fixture {
    async fn start(&self, slot: usize, node: usize, park: bool) -> Running {
        let binding = binding(&self.shards, slot);
        let agent = ExclusiveInbox::agent_name(binding.destination()).unwrap();
        let mut host = Host::new(WAIT * 2).unwrap();
        let session = connection().await;
        let broker = session.clone();
        let (issued, mut leases) = mpsc::unbounded_channel();
        let (store, cluster) = (self.store.clone(), self.cluster.clone());
        let (gate, entered) = (self.gate.clone(), self.entered.clone());
        let route = host
            .postgres_startable_listener(
                self.cluster.clone(),
                self.nodes[node].clone(),
                &agent,
                move |lease, _| {
                    let (binding, store, cluster, broker) = (
                        binding.clone(),
                        store.clone(),
                        cluster.clone(),
                        broker.clone(),
                    );
                    let (gate, entered, issued) = (gate.clone(), entered.clone(), issued.clone());
                    async move {
                        let epoch = lease.epoch();
                        let mut worker = Worker::new(
                            store.clone(),
                            RetryPolicy::try_new(
                                Duration::from_millis(10),
                                Duration::from_secs(1),
                                WAIT * 3,
                            )
                            .unwrap(),
                        );
                        worker
                            .handle::<Work, _>(
                                binding.destination(),
                                Codecs::default(),
                                move |Work(n), scope| {
                                    let (gate, entered) = (gate.clone(), entered.clone());
                                    Box::pin(async move {
                                        let envelope = scope.envelope().unwrap().unwrap();
                                        let id = envelope.id();
                                        assert_eq!(scope.tenant(), Some(TENANT));
                                        assert_eq!(
                                            envelope.dispatch().unwrap().partition_key(),
                                            Some("preserved")
                                        );
                                        entered.send((id, epoch)).unwrap();
                                        if park {
                                            gate.notified().await;
                                        }
                                        sqlx::query("INSERT INTO effects VALUES ($1,$2,$3)")
                                            .bind(id)
                                            .bind(epoch)
                                            .bind(n)
                                            .execute(scope.connection())
                                            .await
                                            .unwrap();
                                        Ok(())
                                    })
                                },
                            )
                            .unwrap();
                        let listener = binding
                            .listen(&broker, store, worker, cluster, lease.clone())
                            .await
                            .map_err(|_| ServiceFailure::Permanent)?;
                        issued.send(lease).unwrap();
                        Ok(listener)
                    }
                },
            )
            .unwrap();
        let stop = host.handle();
        let task = tokio::spawn(host.run());
        assert!(route.request(&self.leader).await.unwrap());
        let lease = timeout(WAIT, leases.recv()).await.unwrap().unwrap();
        timeout(WAIT, async {
            while !stop.snapshot().ready {
                assert!(!task.is_finished());
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        Running {
            stop,
            task,
            lease,
            session,
        }
    }

    async fn send(&self, e: &Envelope) {
        let publisher = self.shards.publisher(&self.direct).await.unwrap();
        publisher
            .publish(TENANT, e.dispatch().unwrap().group().unwrap(), e)
            .await
            .unwrap();
        publisher.close().await.unwrap();
    }

    async fn counts(&self, slot: usize, expected: [u32; 3]) {
        let id = std::env::var("RADDLE_RABBITMQ_FIXTURE_ID").unwrap();
        assert!(id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit()));
        let name = &self.shards.queue_names()[slot];
        timeout(WAIT, async {
            loop {
                let id = id.clone();
                let out = tokio::task::spawn_blocking(move || {
                    std::process::Command::new("docker")
                        .args([
                            "exec",
                            &id,
                            "rabbitmqctl",
                            "-q",
                            "list_queues",
                            "--timeout",
                            "8",
                            "name",
                            "messages_ready",
                            "messages_unacknowledged",
                            "consumers",
                        ])
                        .output()
                        .unwrap()
                })
                .await
                .unwrap();
                assert!(out.status.success());
                if String::from_utf8(out.stdout).unwrap().lines().any(|line| {
                    let mut fields = line.split_whitespace();
                    fields.next() == Some(name.as_str())
                        && fields.map(|n| n.parse::<u32>().unwrap()).eq(expected)
                }) {
                    break;
                }
                sleep(Duration::from_millis(250)).await;
            }
        })
        .await
        .unwrap();
    }
}

async fn completed(pool: &PgPool, expected: &[(Uuid, i64)]) {
    timeout(WAIT, async {
        loop {
            let effects: Vec<(Uuid, i64)> =
                sqlx::query_as("SELECT id,epoch FROM effects ORDER BY n")
                    .fetch_all(pool)
                    .await
                    .unwrap();
            if effects.len() >= expected.len() {
                assert_eq!(effects, expected);
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
}

async fn stall_commit(pool: &PgPool) -> sqlx::Transaction<'static, sqlx::Postgres> {
    // Stall COMMIT after the INSERT has returned, while custody is still invisible.
    sqlx::raw_sql(
        "CREATE FUNCTION stall() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN PERFORM pg_advisory_xact_lock(751604); RETURN NEW; END; $$;
        CREATE CONSTRAINT TRIGGER stall AFTER INSERT ON raddle_jobs
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION stall();",
    )
    .execute(pool)
    .await
    .unwrap();
    let mut block = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(751604)")
        .execute(&mut *block)
        .await
        .unwrap();
    block
}

async fn wait_for_commit(pool: &PgPool) {
    timeout(WAIT, async {
        while !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT FROM pg_locks WHERE locktype='advisory'
            AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
            AND classid=0 AND objid=751604 AND NOT granted)",
        )
        .fetch_one(pool)
        .await
        .unwrap()
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable RabbitMQ and PostgreSQL"]
async fn poll_waits_for_local_admission_then_completes_once(pool: PgPool) {
    let (f, mut events) = fixture(&pool).await;
    let first = message(1, "hot");
    let slot = usize::from(!binding(&f.shards, 0).accepts(&first));
    let shard = binding(&f.shards, slot);
    let block = stall_commit(&pool).await;
    let owner = f.start(slot, 0, false).await;
    let admit = async {
        loop {
            match shard
                .admit_local(&f.store, &f.cluster, &owner.lease, &first)
                .await
            {
                Err(raddle_postgres::Error::Cluster(ClusterError::Database(
                    sqlx::Error::Database(e),
                ))) if e.code().as_deref() == Some("55P03") => {
                    sleep(Duration::from_millis(10)).await
                }
                result => break result.unwrap(),
            }
        }
    };
    let observe = async {
        wait_for_commit(&pool).await;
        // Observe an actual failed fence while admission owns the assignment.
        // Only this listener holds the endpoint advisory lock in this database.
        while !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT FROM pg_stat_activity a JOIN pg_locks l USING(pid)
             WHERE a.datname=current_database() AND a.state='idle in transaction'
               AND a.query LIKE 'ROLLBACK TO SAVEPOINT %'
               AND l.locktype='advisory' AND l.granted AND l.objid<>751604)",
        )
        .fetch_one(&pool)
        .await
        .unwrap()
        {
            assert!(!owner.task.is_finished());
            sleep(Duration::from_millis(5)).await;
        }
        assert!(owner.stop.snapshot().ready && events.try_recv().is_err());
        block.commit().await.unwrap();
    };
    let (job, ()) = timeout(WAIT, async { tokio::join!(admit, observe) })
        .await
        .unwrap();
    let expected = (first.id(), owner.lease.epoch());
    assert_eq!(timeout(WAIT, events.recv()).await.unwrap(), Some(expected));
    completed(&pool, &[expected]).await;
    f.send(&first).await;
    f.counts(slot, [0, 0, 1]).await;
    owner.finish().await;
    f.counts(slot, [0, 0, 0]).await;
    let rows: Vec<(Uuid, Uuid, i32, String)> =
        sqlx::query_as("SELECT id,message_id,attempts,status FROM raddle_jobs")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(rows, [(job, first.id(), 1, "completed".into())]);
    assert!(events.try_recv().is_err());
    f.direct.close().await.unwrap();
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable RabbitMQ and PostgreSQL"]
async fn full_inbox_drains_before_accepting_held_delivery(pool: PgPool) {
    let (f, mut events) = fixture(&pool).await;
    f.store.set_capacity(TENANT, 1).await.unwrap();
    let first = message(1, "hot");
    let second = message(2, "hot");
    let slot = usize::from(!binding(&f.shards, 0).accepts(&first));
    // Sequence advances survive rollback. Observe repeated real INSERTs while
    // the first row occupies the only slot, without guessing a retry delay.
    sqlx::raw_sql(
        "CREATE SEQUENCE admissions;
         CREATE FUNCTION defer_first() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
           IF nextval('admissions') = 1 THEN
             NEW.available_at := clock_timestamp() + interval '1 hour';
           END IF;
           RETURN NEW;
         END; $$;
         CREATE TRIGGER defer_first BEFORE INSERT ON raddle_jobs
         FOR EACH ROW EXECUTE FUNCTION defer_first();",
    )
    .execute(&pool)
    .await
    .unwrap();
    let attempts = async || {
        sqlx::query_scalar::<_, i64>("SELECT last_value FROM admissions")
            .fetch_one(&pool)
            .await
            .unwrap()
    };
    let held = async |minimum: i64| {
        timeout(WAIT, async {
            while attempts().await < minimum {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        f.counts(slot, [0, 1, 1]).await;
        let rows: Vec<(Uuid, Uuid, i32, String)> =
            sqlx::query_as("SELECT id,message_id,attempts,status FROM raddle_jobs")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1, first.id());
        assert_eq!((rows[0].2, rows[0].3.as_str()), (0, "ready"));
        rows[0].0
    };
    let old = f.start(slot, 0, false).await;
    f.send(&first).await;
    f.send(&second).await;
    let job = held(3).await;
    let previous = old.lease.clone();
    old.finish().await;
    f.counts(slot, [1, 0, 0]).await;
    f.cluster.release(&previous).await.unwrap();
    let minimum = attempts().await + 2;
    let owner = f.start(slot, 1, false).await;
    assert!(owner.lease.epoch() > previous.epoch());
    assert_eq!(held(minimum).await, job);
    assert!(events.try_recv().is_err());
    sqlx::query("UPDATE raddle_jobs SET available_at=clock_timestamp() WHERE id=$1")
        .bind(job)
        .execute(&pool)
        .await
        .unwrap();
    let expected = [first.id(), second.id()].map(|id| (id, owner.lease.epoch()));
    for event in expected {
        assert_eq!(timeout(WAIT, events.recv()).await.unwrap(), Some(event));
    }
    completed(&pool, &expected).await;
    f.counts(slot, [0, 0, 1]).await;
    owner.finish().await;
    f.counts(slot, [0, 0, 0]).await;
    let rows: Vec<(Uuid, Uuid, i32, String)> = sqlx::query_as(
        "SELECT id,message_id,attempts,status FROM raddle_jobs ORDER BY message_id=$1 DESC",
    )
    .bind(first.id())
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0], (job, first.id(), 1, "completed".into()));
    assert_ne!(rows[1].0, job);
    assert_eq!(rows[1], (rows[1].0, second.id(), 1, "completed".into()));
    assert!(events.try_recv().is_err());
    f.direct.close().await.unwrap();
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable RabbitMQ and PostgreSQL"]
async fn lost_delivery_before_commit_recovers_one_local_and_broker_job(pool: PgPool) {
    let (f, mut events) = fixture(&pool).await;
    let first = message(1, "hot");
    let slot = usize::from(!binding(&f.shards, 0).accepts(&first));
    let shard = binding(&f.shards, slot);
    let block = stall_commit(&pool).await;
    let old = f.start(slot, 0, false).await;
    f.send(&first).await;
    wait_for_commit(&pool).await;
    f.counts(slot, [0, 1, 1]).await;
    old.session.close().await.unwrap();
    block.commit().await.unwrap();
    assert!(matches!(
        timeout(WAIT, old.task).await.unwrap().unwrap(),
        Err(HostError::ServiceFailed {
            failure: ServiceFailure::Permanent,
            ..
        })
    ));
    f.counts(slot, [1, 0, 0]).await;
    assert!(events.try_recv().is_err());
    let (job, original, status, attempts): (Uuid, Uuid, String, i32) =
        sqlx::query_as("SELECT id,message_id,status,attempts FROM raddle_jobs")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        (original, status.as_str(), attempts),
        (first.id(), "ready", 0)
    );
    assert_eq!(
        shard
            .admit_local(&f.store, &f.cluster, &old.lease, &first)
            .await
            .unwrap(),
        job
    );
    // The application has confirmed the physical session close and joined the failed task.
    f.cluster.release(&old.lease).await.unwrap();
    assert!(
        shard
            .admit_local(&f.store, &f.cluster, &old.lease, &first)
            .await
            .is_err()
    );
    let next = f.start(slot, 1, false).await;
    let expected = (first.id(), next.lease.epoch());
    assert_eq!(timeout(WAIT, events.recv()).await.unwrap(), Some(expected));
    f.counts(slot, [0, 0, 1]).await;
    completed(&pool, &[expected]).await;
    next.finish().await;
    let rows: Vec<(Uuid, Uuid, i32, String)> =
        sqlx::query_as("SELECT id,message_id,attempts,status FROM raddle_jobs")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(rows, [(job, first.id(), 1, "completed".into())]);
    assert!(events.try_recv().is_err());
    f.direct.close().await.unwrap();
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable RabbitMQ and PostgreSQL"]
async fn broker_loss_during_callback_keeps_slot_fenced_while_peer_commits(pool: PgPool) {
    let (f, mut events) = fixture(&pool).await;
    let first = message(1, "hot");
    let follower = message(2, "hot");
    let slot = usize::from(!binding(&f.shards, 0).accepts(&first));
    let hot = binding(&f.shards, slot);
    let peer = (0..128)
        .map(|n| message(3, &n.to_string()))
        .find(|e| !hot.accepts(e))
        .unwrap();
    let old = f.start(slot, 0, true).await;
    let other = f.start(1 - slot, 1, false).await;
    f.send(&first).await;
    let head = (first.id(), old.lease.epoch());
    assert_eq!(timeout(WAIT, events.recv()).await.unwrap(), Some(head));
    f.send(&follower).await;
    f.counts(slot, [0, 1, 1]).await;
    old.stop.shutdown();
    old.session.close().await.unwrap();
    f.counts(slot, [1, 0, 0]).await;
    // Attempt real competing custody while the SQL callback is still parked.
    let err = hot
        .admit_local(&f.store, &f.cluster, &old.lease, &follower)
        .await
        .unwrap_err();
    assert!(
        matches!(err,raddle_postgres::Error::Cluster(ClusterError::Database(sqlx::Error::Database(e)))
        if e.code().as_deref()==Some("55P03"))
    );
    f.send(&peer).await;
    let independent = (peer.id(), other.lease.epoch());
    assert_eq!(
        timeout(WAIT, events.recv()).await.unwrap(),
        Some(independent)
    );
    completed(&pool, &[independent]).await;
    assert!(!old.task.is_finished() && events.try_recv().is_err());
    other.finish().await;
    // Exercise an actual second owner's acquisition. Observe the database
    // wait rather than inferring exclusion from a quiet interval.
    let contender = f.cluster.acquire(&f.nodes[1], old.lease.agent());
    let release = async {
        timeout(WAIT, async {
            while !sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS(SELECT FROM pg_stat_activity WHERE datname=current_database()
                 AND pid<>pg_backend_pid() AND wait_event_type='Lock'
                 AND cardinality(pg_blocking_pids(pid))>0)",
            )
            .fetch_one(&pool)
            .await
            .unwrap()
            {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(!old.task.is_finished() && events.try_recv().is_err());
        f.gate.notify_one();
    };
    let (claim, ()) = tokio::join!(contender, release);
    assert!(claim.unwrap().is_none());
    assert!(matches!(
        timeout(WAIT, old.task).await.unwrap().unwrap(),
        Err(HostError::ServiceFailed {
            failure: ServiceFailure::Permanent,
            ..
        })
    ));
    completed(&pool, &[head, independent]).await;
    f.cluster.release(&old.lease).await.unwrap();
    let next = f.start(slot, 1, false).await;
    assert!(next.lease.epoch() > old.lease.epoch());
    let tail = (follower.id(), next.lease.epoch());
    assert_eq!(timeout(WAIT, events.recv()).await.unwrap(), Some(tail));
    completed(&pool, &[head, tail, independent]).await;
    next.finish().await;
    f.counts(slot, [0, 0, 0]).await;
    f.counts(1 - slot, [0, 0, 0]).await;
    let jobs: Vec<Uuid> = sqlx::query_scalar(
        "SELECT message_id FROM raddle_jobs WHERE status='completed' AND attempts=1 ORDER BY sequence"
    ).fetch_all(&pool).await.unwrap();
    assert_eq!(jobs, [first.id(), peer.id(), follower.id()]);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        3
    );
    assert!(events.try_recv().is_err());
    f.direct.close().await.unwrap();
}
