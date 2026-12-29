//! Redis Streams shard custody under supplied PostgreSQL assignments.
#![cfg(feature = "postgres-shards")]
#![allow(clippy::unwrap_used)]
use raddle::{
    grouping::{Dispatch, GroupId},
    transport::{Transport, TransportError},
    wire::{Codecs, Envelope, WireMessage},
};
use raddle_postgres::{
    ExclusiveInbox, RetryPolicy, Store, Worker,
    cluster::{AgentSpec, Cluster, ClusterOptions, Lease},
};
use raddle_redis::{
    Broker, Config, Durability, Error, GroupStart, Ownership, Source,
    shards::{Assignment, GROUP, Listener, Publisher, Settlement, ShardError, Streams},
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::{sync::Arc, time::Duration};
use tokio::{sync::Notify, time::timeout};

const TENANT: &str = "north";
const WAIT: Duration = Duration::from_secs(5);

#[derive(Serialize, Deserialize)]
struct Order(i32, String);
impl WireMessage for Order {
    const NAME: &'static str = "test.redis.shard.order";
    const VERSION: u32 = 1;
}

fn order(number: i32, group: &str) -> Envelope {
    Envelope::encode(&Order(number, group.into())).unwrap()
}

fn source(base: &str) -> Source {
    Source {
        client: "local".into(),
        tenant: TENANT.into(),
        endpoint: base.into(),
    }
}

fn topology(base: &str, count: usize) -> Streams {
    Streams::new::<Order>(source(base), count).unwrap()
}
fn resolved(n: i32, group: &str, key: &str) -> Envelope {
    order(n, "payload")
        .with_dispatch(Dispatch::resolved(
            Some(GroupId::new(group)),
            Some(key.into()),
        ))
        .unwrap()
}

#[test]
fn resolved_slots_use_the_original_group_and_preserve_transport_keys() {
    let slots = Streams::new::<Order>(source("resolved"), 4).unwrap();
    let expected = raddle::sequencing::SlotSet::new("resolved", 4).unwrap();
    for group in ["", "east", "west", "水"] {
        for key in ["not-the-group", "another-key"] {
            let original = resolved(1, group, key);
            assert_eq!(
                slots.slot(&original).unwrap(),
                expected.slot(TENANT, Some(&GroupId::new(group)), original.id())
            );
            assert_eq!(original.dispatch().unwrap().partition_key(), Some(key));
        }
    }
    for invalid in [
        order(1, "no-dispatch"),
        order(1, "absent")
            .with_dispatch(Dispatch::resolved(None, Some("key".into())))
            .unwrap(),
        order(1, "unresolved")
            .with_dispatch(Dispatch::explicit(raddle::grouping::DispatchOptions {
                group: Some(GroupId::new("explicit")),
                partition_key: None,
            }))
            .unwrap(),
    ] {
        assert!(matches!(slots.slot(&invalid), Err(Error::Unsupported)));
    }
}

#[tokio::test]
#[ignore = "requires disposable Redis"]
async fn configured_envelope_limit_refuses_fanout_before_either_xadd() {
    use raddle::grouping::DispatchOptions;
    use raddle_messaging::{BusBuilder, TrustedOrigin};

    let url = std::env::var("RADDLE_REDIS_TEST_URL").unwrap();
    let mut observer = redis::Client::open(url.as_str())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let mut builder = BusBuilder::new(raddle::RuntimeBuilder::default().build());
    for base in ["capable", "limited"] {
        let slots = topology(base, 1);
        let mut config = Config {
            durability: Durability::FsyncAlways,
            ..Default::default()
        };
        if base == "limited" {
            config.envelope.max_bytes = 1024;
        }
        let client = Broker::connect(&url, config, slots.routes()).await.unwrap();
        let publisher = slots.publisher(client).unwrap();
        let large = order(1, &"x".repeat(2048))
            .with_dispatch(Dispatch::resolved(Some(GroupId::new("same")), None))
            .unwrap();
        assert_eq!(
            publisher.preflight_dispatch(base, &large).is_ok(),
            base == "capable"
        );
        builder.remote(base, publisher).unwrap();
        builder.route::<Order>(base).unwrap();
    }
    let bus = builder.build();
    for (size, expected) in [(2048, 0_i64), (8, 1)] {
        let result = bus
            .publish_with_options(
                &Order(1, "x".repeat(size)),
                TrustedOrigin::authenticated(TENANT, "source", None).unwrap(),
                DispatchOptions {
                    group: Some(GroupId::new("same")),
                    partition_key: None,
                },
            )
            .await;
        assert_eq!(result.is_ok(), expected == 1);
        for key in ["capable1", "limited1"] {
            let count: i64 = redis::cmd("XLEN")
                .arg(key)
                .query_async(&mut observer)
                .await
                .unwrap();
            assert_eq!(count, expected);
        }
    }
}

async fn broker(slots: &Streams) -> Broker {
    Broker::connect(
        &std::env::var("RADDLE_REDIS_TEST_URL").unwrap(),
        Config {
            durability: Durability::FsyncAlways,
            prefetch: 1,
            ..Default::default()
        },
        slots.routes(),
    )
    .await
    .unwrap()
}
async fn admit(listener: &mut Listener) -> Settlement {
    listener
        .intake(WAIT, Duration::from_secs(1))
        .await
        .unwrap()
        .unwrap()
}
async fn cluster(pool: &PgPool, slots: &Streams) -> Cluster {
    let agents = slots
        .bindings()
        .iter()
        .map(|s| AgentSpec::exclusive_inbox(s.destination(), "worker").unwrap())
        .collect();
    let options = ClusterOptions::new("shards", &["worker"], agents)
        .unwrap()
        .with_timing(
            Duration::from_secs(120),
            Duration::from_secs(15),
            Duration::from_secs(10),
        )
        .unwrap();
    Cluster::connect(pool.clone(), options).await.unwrap()
}

fn agent(slots: &Streams, i: usize) -> String {
    ExclusiveInbox::agent_name(slots.bindings()[i].destination()).unwrap()
}

async fn setup(pool: &PgPool) {
    Store::new(pool.clone()).migrate().await.unwrap();
    sqlx::query("CREATE TABLE effects(seq bigint GENERATED ALWAYS AS IDENTITY, number int PRIMARY KEY, epoch bigint)")
        .execute(pool).await.unwrap();
}

#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}

#[derive(Clone)]
enum Action {
    Run,
    Hold(Arc<Gate>),
    #[cfg(unix)]
    Die,
}

fn assignment(
    pool: &PgPool,
    destination: &str,
    cluster: &Cluster,
    lease: &Lease,
    action: Action,
) -> Assignment {
    let store = Store::new(pool.clone());
    let mut worker = Worker::new(
        store.clone(),
        RetryPolicy::try_new(
            Duration::from_millis(50),
            Duration::from_secs(1),
            Duration::from_secs(8),
        )
        .unwrap(),
    );
    let epoch = lease.epoch();
    worker
        .handle::<Order, _>(destination, Codecs::default(), move |Order(n, _), scope| {
            let action = action.clone();
            Box::pin(async move {
                assert_eq!(scope.tenant(), Some(TENANT));
                let original = scope.envelope().unwrap().unwrap();
                assert_eq!(
                    original.dispatch().unwrap().partition_key(),
                    Some(n.to_string().as_str())
                );
                sqlx::query("INSERT INTO effects(number,epoch) VALUES($1,$2)")
                    .bind(n)
                    .bind(epoch)
                    .execute(scope.connection())
                    .await
                    .unwrap();
                match action {
                    Action::Run => (),
                    Action::Hold(gate) => {
                        gate.entered.notify_one();
                        gate.release.notified().await;
                    }
                    #[cfg(unix)]
                    Action::Die => {
                        println!("uncommitted-order-{n}");
                        std::future::pending::<()>().await;
                    }
                }
                Ok(())
            })
        })
        .unwrap();
    Assignment {
        store,
        worker,
        cluster: cluster.clone(),
        lease: lease.clone(),
    }
}

async fn send(sender: &Publisher, base: &str, envelope: &Envelope) {
    sender
        .publish_scoped(base, Some(TENANT), envelope)
        .await
        .unwrap();
}

async fn effects(pool: &PgPool) -> Vec<(i32, i64)> {
    sqlx::query_as("SELECT number,epoch FROM effects ORDER BY seq")
        .fetch_all(pool)
        .await
        .unwrap()
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable Redis and PostgreSQL"]
async fn joined_transfer_preserves_custody_and_sibling_progress(pool: PgPool) {
    setup(&pool).await;
    let base = "orders";
    let slots = topology(base, 2);
    let sender = slots.publisher(broker(&slots).await).unwrap();
    let first = resolved(1, "same", "1");
    assert!(matches!(
        sender.publish_scoped(base, Some("south"), &first).await,
        Err(TransportError::Rejected)
    ));
    assert!(topology(base, 3).publisher(broker(&slots).await).is_err());
    let i = slots.slot(&first).unwrap();
    let j = 1 - i;
    let peer = (0..64)
        .map(|n| resolved(3, &n.to_string(), "3"))
        .find(|e| slots.slot(e).unwrap() == j)
        .unwrap();
    let shard = &slots.bindings()[i];
    send(&sender, base, &first).await;
    let cluster = cluster(&pool, &slots).await;
    let a = cluster.register("a", &["worker"]).await.unwrap();
    let b = cluster.register("b", &["worker"]).await.unwrap();
    let old = cluster
        .acquire(&a, &agent(&slots, i))
        .await
        .unwrap()
        .unwrap();
    let sibling = cluster
        .acquire(&b, &agent(&slots, j))
        .await
        .unwrap()
        .unwrap();
    let bind = |lease, action| assignment(&pool, shard.destination(), &cluster, lease, action);
    assert!(matches!(
        slots
            .listen(
                &broker(&slots).await,
                i,
                Ownership::Owned,
                GroupStart::Beginning,
                bind(&sibling, Action::Run)
            )
            .await,
        Err(ShardError::Broker(Error::Invalid(_)))
    ));
    let gate = Arc::new(Gate::default());
    let mut owner = slots
        .listen(
            &broker(&slots).await,
            i,
            Ownership::Owned,
            GroupStart::Beginning,
            bind(&old, Action::Hold(gate.clone())),
        )
        .await
        .unwrap();
    let mut neighbor = slots
        .listen(
            &broker(&slots).await,
            j,
            Ownership::Owned,
            GroupStart::Beginning,
            assignment(
                &pool,
                slots.bindings()[j].destination(),
                &cluster,
                &sibling,
                Action::Run,
            ),
        )
        .await
        .unwrap();
    let position = admit(&mut owner).await;
    assert_eq!(owner.admit_local(&first).await.unwrap(), position.job);
    assert!(owner.admit_local(&peer).await.is_err());
    let original: Vec<u8> = sqlx::query_scalar(
        "SELECT envelope FROM raddle_jobs WHERE id=$1 AND partition_key=destination",
    )
    .bind(position.job)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(original, first.to_vec().unwrap());
    let mut concurrent = slots
        .listen(
            &broker(&slots).await,
            i,
            Ownership::External,
            GroupStart::New,
            bind(&old, Action::Run),
        )
        .await
        .unwrap();
    let second = resolved(2, "same", "2");
    let job = owner.admit_local(&second).await.unwrap();
    send(&sender, base, &second).await;
    assert_eq!(admit(&mut concurrent).await.job, job);
    let joined = tokio::spawn(async move {
        assert!(owner.dispatch(8).await.unwrap());
        owner
    });
    timeout(WAIT, gate.entered.notified()).await.unwrap();
    send(&sender, base, &peer).await;
    timeout(WAIT,async {
        assert!(!concurrent.dispatch(8).await.unwrap());
        admit(&mut neighbor).await;
        assert!(neighbor.dispatch(8).await.unwrap());
        assert_eq!(effects(&pool).await,[(3,sibling.epoch())]);
        let error = sqlx::query("SELECT 1 FROM raddle_cluster_agents WHERE namespace=$1 AND name=$2 FOR NO KEY UPDATE NOWAIT")
            .bind(old.namespace()).bind(old.agent()).fetch_one(&pool).await.unwrap_err();
        assert_eq!(error.as_database_error().unwrap().code().as_deref(),Some("55P03"));
    }).await.unwrap();
    gate.release.notify_one();
    let mut retired = joined.await.unwrap();
    cluster.release(&old).await.unwrap();
    send(&sender, base, &resolved(4, "same", "4")).await;
    let next = cluster.acquire(&b, old.agent()).await.unwrap().unwrap();
    assert!(next.epoch() > old.epoch());
    assert!(retired.intake(WAIT, Duration::from_secs(1)).await.is_err());
    assert!(retired.dispatch(8).await.is_err());
    let mut replacement = slots
        .listen(
            &broker(&slots).await,
            i,
            Ownership::External,
            GroupStart::New,
            bind(&next, Action::Run),
        )
        .await
        .unwrap();
    assert_eq!(admit(&mut replacement).await.attempt, 1);
    assert!(replacement.dispatch(8).await.unwrap());
    assert!(replacement.dispatch(8).await.unwrap());
    assert_eq!(
        effects(&pool).await,
        [
            (1, old.epoch()),
            (3, sibling.epoch()),
            (2, next.epoch()),
            (4, next.epoch())
        ]
    );
}

#[cfg(unix)]
mod loss {
    use super::*;
    use std::{
        io::{BufRead, BufReader},
        os::unix::process::ExitStatusExt,
        process::{Child, Command, Stdio},
    };

    const BASE: &str = "loss";
    const DATABASE: &str = "RADDLE_REDIS_SHARD_CHILD_DATABASE";

    struct Owner(Child);
    impl Drop for Owner {
        fn drop(&mut self) {
            if self.0.try_wait().ok().flatten().is_none() {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
    }

    #[tokio::test]
    #[ignore = "child of hard_loss_recovers_committed_and_unsettled_work"]
    async fn owner() {
        let Ok(database) = std::env::var(DATABASE) else {
            return;
        };
        let options: sqlx::postgres::PgConnectOptions =
            std::env::var("DATABASE_URL").unwrap().parse().unwrap();
        let pool = PgPool::connect_with(options.database(&database))
            .await
            .unwrap();
        let slots = topology(BASE, 1);
        let cluster = cluster(&pool, &slots).await;
        let node = cluster.register("owner", &["worker"]).await.unwrap();
        let lease = cluster
            .acquire(&node, &agent(&slots, 0))
            .await
            .unwrap()
            .unwrap();
        let mut listener = slots
            .listen(
                &broker(&slots).await,
                0,
                Ownership::Owned,
                GroupStart::Beginning,
                assignment(
                    &pool,
                    slots.bindings()[0].destination(),
                    &cluster,
                    &lease,
                    Action::Die,
                ),
            )
            .await
            .unwrap();
        assert_eq!(admit(&mut listener).await.attempt, 1);
        // A deferred trigger refuses the second admission at COMMIT.
        let Err(ShardError::Store(raddle_postgres::Error::Database(error))) =
            listener.intake(WAIT, Duration::from_secs(1)).await
        else {
            panic!("expected deferred custody refusal")
        };
        assert_eq!(
            error.as_database_error().unwrap().message(),
            "refuse follower"
        );
        listener.dispatch(8).await.unwrap();
        panic!("owner should have died during the handler");
    }

    #[sqlx::test(migrations = false)]
    #[ignore = "requires disposable Redis, PostgreSQL and a child process"]
    async fn hard_loss_recovers_committed_and_unsettled_work(pool: PgPool) {
        setup(&pool).await;
        let slots = topology(BASE, 1);
        let shard = &slots.bindings()[0];
        let sender = slots.publisher(broker(&slots).await).unwrap();
        let monitor = broker(&slots).await;
        let first = resolved(1, "same", "1");
        let follower = resolved(2, "same", "2");
        sqlx::raw_sql(&format!(
            "CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
             RAISE EXCEPTION 'refuse follower'; END $$;
             CREATE CONSTRAINT TRIGGER refusal AFTER INSERT ON raddle_jobs
             DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.message_id='{}')
             EXECUTE FUNCTION refuse()",
            follower.id()
        ))
        .execute(&pool)
        .await
        .unwrap();
        send(&sender, BASE, &first).await;
        send(&sender, BASE, &follower).await;
        let db: String = sqlx::query_scalar("SELECT current_database()")
            .fetch_one(&pool)
            .await
            .unwrap();
        let mut child = Owner(
            Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "loss::owner", "--ignored", "--nocapture"])
                .env(DATABASE, db)
                .stdout(Stdio::piped())
                .spawn()
                .unwrap(),
        );
        let stdout = child.0.stdout.take().unwrap();
        timeout(
            Duration::from_secs(20),
            tokio::task::spawn_blocking(move || {
                assert!(
                    BufReader::new(stdout)
                        .lines()
                        .map_while(Result::ok)
                        .any(|line| line == "uncommitted-order-1")
                );
            }),
        )
        .await
        .unwrap()
        .unwrap();
        let observer = monitor
            .receiver(
                shard.stream(),
                GROUP,
                source(BASE),
                Ownership::External,
                GroupStart::New,
            )
            .await
            .unwrap();
        let pending = observer.pending(1).await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].deliveries, 1);
        assert!(effects(&pool).await.is_empty());
        let rows: Vec<(uuid::Uuid, String)> =
            sqlx::query_as("SELECT message_id,status FROM raddle_jobs")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(rows, [(first.id(), "active".into())]);
        child.0.kill().unwrap();
        assert_eq!(child.0.wait().unwrap().signal(), Some(9));
        sqlx::query("DROP TRIGGER refusal ON raddle_jobs")
            .execute(&pool)
            .await
            .unwrap();
        let cluster = cluster(&pool, &slots).await;
        let node = cluster.register("successor", &["worker"]).await.unwrap();
        let name = agent(&slots, 0);
        assert!(cluster.acquire(&node, &name).await.unwrap().is_none());
        // Allow the original assignment (15 s), job (13 s) and pending
        // idle threshold (1 s) to expire without altering any ownership records.
        tokio::time::sleep(Duration::from_secs(16)).await;
        let next = cluster.acquire(&node, &name).await.unwrap().unwrap();
        assert!(next.epoch() > 1);
        let mut listener = slots
            .listen(
                &broker(&slots).await,
                0,
                Ownership::External,
                GroupStart::New,
                assignment(&pool, shard.destination(), &cluster, &next, Action::Run),
            )
            .await
            .unwrap();
        let retry = admit(&mut listener).await;
        assert_eq!(retry.entry, pending[0].id);
        assert!(retry.attempt > 1);
        assert!(observer.pending(1).await.unwrap().is_empty());
        for _ in 0..2 {
            assert!(listener.dispatch(8).await.unwrap());
        }
        assert_eq!(effects(&pool).await, [(1, next.epoch()), (2, next.epoch())]);
        let attempts: Vec<(uuid::Uuid,i32)> = sqlx::query_as("SELECT message_id,attempts FROM raddle_jobs WHERE status='completed' ORDER BY sequence").fetch_all(&pool).await.unwrap();
        assert_eq!(attempts, [(first.id(), 2), (follower.id(), 1)]);
    }
}
