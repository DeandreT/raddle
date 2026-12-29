//! Native durable JetStream slots, independent of process-local NativeAck.
#![cfg(feature = "postgres")]
#![allow(clippy::unwrap_used)]

use raddle::{
    grouping::{Dispatch, GroupId},
    transport::{Transport, TransportError},
    wire::{Codecs, Envelope, WireMessage},
};
use raddle_nats::{
    Bounds, ConnectOptions, Core, Error, JetStream, Provision, Route, Source,
    shards::{Assignment, Listener, Publisher, ShardError, Shards},
};
use raddle_postgres::{
    ExclusiveInbox, RetryPolicy, Store, Worker,
    cluster::{AgentSpec, Cluster, ClusterOptions, Lease},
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
    const NAME: &'static str = "test.shard.order";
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

fn topology(base: &str, count: usize) -> Shards {
    Shards::new(source(base), count, |m: &Order| GroupId::new(&m.1)).unwrap()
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
    let slots = Shards::resolved::<Order>(source("resolved"), 4).unwrap();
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

#[test]
fn numbered_work_queues_are_stable_and_reject_unsupported_dispatch() {
    let a = topology("shop.orders", 4);
    let b = topology("shop.orders", 4);
    let mut seen = [false; 4];
    for n in 0..128 {
        let key = n.to_string();
        let i = a.slot(&order(1, &key)).unwrap();
        assert_eq!(b.slot(&order(2, &key)).unwrap(), i);
        seen[i] = true;
        let slot = &a.bindings()[i];
        assert_eq!(slot.subject(), format!("shop.orders{}", i + 1));
        assert_eq!(slot.stream(), format!("SHOP_ORDERS{}", i + 1));
        assert_eq!(slot.destination(), format!("global-shop.orders{}", i + 1));
    }
    assert_eq!(seen, [true; 4]);
    let dispatched = order(1, "a")
        .with_dispatch(Dispatch::resolved(
            Some(GroupId::new("b")),
            Some("x".into()),
        ))
        .unwrap();
    assert!(matches!(a.slot(&dispatched), Err(Error::Unsupported)));
    for (base, n) in [
        ("UPPER", 1),
        ("shop.*", 1),
        ("orders", 0),
        ("orders", 257),
        ("a123456789012345678901234567890123456789", 1),
    ] {
        assert!(Shards::new(source(base), n, |m: &Order| GroupId::new(&m.1)).is_err());
    }
}

async fn broker(base: &str) -> JetStream {
    bounded_broker(base, Bounds::default()).await
}

async fn bounded_broker(base: &str, bounds: Bounds) -> JetStream {
    let core = Core::connect(
        &std::env::var("RADDLE_NATS_URL").unwrap(),
        ConnectOptions::new(),
        vec![Route {
            alias: base.into(),
            subject: format!("{base}1"),
        }],
        bounds,
    )
    .await
    .unwrap();
    JetStream::new(core, None).unwrap()
}

async fn cluster(pool: &PgPool, slots: &Shards) -> Cluster {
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

fn agent(slots: &Shards, i: usize) -> String {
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
    Original(Arc<Vec<Vec<u8>>>),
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
                sqlx::query("INSERT INTO effects(number,epoch) VALUES($1,$2)")
                    .bind(n)
                    .bind(epoch)
                    .execute(scope.connection())
                    .await
                    .unwrap();
                match action {
                    Action::Run => (),
                    Action::Original(originals) => {
                        assert_eq!(scope.tenant(), Some(TENANT));
                        assert_eq!(
                            scope.envelope().unwrap().unwrap().to_vec().unwrap(),
                            originals[(n - 1) as usize]
                        );
                    }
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

async fn messages(stream: &str) -> u64 {
    let client = async_nats::connect(std::env::var("RADDLE_NATS_URL").unwrap())
        .await
        .unwrap();
    let js = async_nats::jetstream::new(client);
    js.get_stream(stream)
        .await
        .unwrap()
        .cached_info()
        .state
        .messages
}

#[tokio::test]
#[ignore = "requires disposable JetStream"]
async fn prepared_shards_refuse_fanout_before_any_sibling_publish() {
    use raddle::grouping::DispatchOptions;
    use raddle_messaging::{BusBuilder, TrustedOrigin};

    // Expected stream costs one native header. Scoped dedup adds another.
    for (name, bytes, headers, dedup, accepted) in [
        ("body", 1024, 2, false, false),
        ("zero", 4096, 0, false, false),
        ("short", 4096, 1, true, false),
        ("plain", 4096, 1, false, true),
        ("scoped", 4096, 2, true, true),
    ] {
        let mut bounds = Bounds::default();
        bounds.envelope.max_bytes = bytes;
        bounds.envelope.max_headers = headers;
        let payload = "x".repeat(2048);
        let typed = format!("typed{name}");
        let mut js = bounded_broker(&typed, bounds).await;
        if dedup {
            js = js.with_dedup_scope(source(&typed)).unwrap();
        }
        let typed_slots = topology(&typed, 1);
        let publisher = typed_slots.publisher(js, Provision::Create).await.unwrap();
        let original = order(1, &payload);
        assert_eq!(
            publisher.preflight_dispatch(&typed, &original).is_ok(),
            accepted
        );
        let result = publisher
            .publish_scoped(&typed, Some(TENANT), &original)
            .await;
        if accepted {
            result.unwrap();
        } else {
            assert!(matches!(result, Err(TransportError::Rejected)));
        }
        assert_eq!(
            messages(typed_slots.bindings()[0].stream()).await,
            u64::from(accepted)
        );

        let mut builder = BusBuilder::new(raddle::RuntimeBuilder::default().build());
        let mut streams = Vec::new();
        for (base, limited) in [
            (format!("peer{name}"), false),
            (format!("target{name}"), true),
        ] {
            let slots = Shards::resolved::<Order>(source(&base), 1).unwrap();
            let mut js =
                bounded_broker(&base, if limited { bounds } else { Bounds::default() }).await;
            if limited && dedup {
                js = js.with_dedup_scope(source(&base)).unwrap();
            }
            let publisher = slots.publisher(js, Provision::Create).await.unwrap();
            streams.push(slots.bindings()[0].stream().to_owned());
            builder.remote(&base, publisher).unwrap();
            builder.route::<Order>(&base).unwrap();
        }
        let result = builder
            .build()
            .publish_with_options(
                &Order(1, payload),
                TrustedOrigin::authenticated(TENANT, "source", None).unwrap(),
                DispatchOptions {
                    group: Some(GroupId::new("same")),
                    partition_key: Some("native-key".into()),
                },
            )
            .await;
        if accepted {
            result.unwrap();
        } else {
            assert!(matches!(
                result,
                Err(raddle_messaging::BusError::Invalid(
                    "native dispatch unsupported by destination"
                ))
            ));
        }
        for stream in streams {
            assert_eq!(messages(&stream).await, u64::from(accepted));
        }
    }
}

async fn admit(listener: &mut Listener) -> raddle_nats::Position {
    listener.intake(WAIT).await.unwrap().unwrap()
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable JetStream and PostgreSQL"]
async fn joined_transfer_drains_one_group_while_another_slot_commits(pool: PgPool) {
    setup(&pool).await;
    let base = "handoff";
    let js = broker(base).await;
    let slots = topology(base, 2);
    let sender = slots
        .publisher(js.clone(), Provision::Create)
        .await
        .unwrap();
    let first = order(1, "same");
    assert!(matches!(
        sender.publish_scoped(base, Some("south"), &first).await,
        Err(TransportError::Rejected)
    ));
    assert!(matches!(
        topology(base, 3)
            .publisher(js.clone(), Provision::Verify)
            .await,
        Err(Error::Drift)
    ));
    let i = slots.slot(&first).unwrap();
    let j = 1 - i;
    let peer = (0..64)
        .map(|n| order(3, &n.to_string()))
        .find(|e| slots.slot(e).unwrap() == j)
        .unwrap();
    let shard = &slots.bindings()[i];
    send(&sender, base, &first).await;
    assert_eq!(messages(shard.stream()).await, 1);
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
            .listen(&js, i, Provision::Create, bind(&sibling, Action::Run))
            .await,
        Err(ShardError::Broker(Error::Invalid(_)))
    ));
    let gate = Arc::new(Gate::default());
    let mut owner = slots
        .listen(
            &js,
            i,
            Provision::Create,
            bind(&old, Action::Hold(gate.clone())),
        )
        .await
        .unwrap();
    let mut neighbor = slots
        .listen(
            &js,
            j,
            Provision::Create,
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
    assert_eq!(position.stream, shard.stream());
    assert_eq!(position.consumer, shard.stream());
    assert_eq!(messages(shard.stream()).await, 0);
    let mut concurrent = slots
        .listen(&js, i, Provision::Verify, bind(&old, Action::Run))
        .await
        .unwrap();
    send(&sender, base, &order(2, "same")).await;
    admit(&mut concurrent).await;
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
    send(&sender, base, &order(4, "same")).await;
    let next = cluster.acquire(&b, old.agent()).await.unwrap().unwrap();
    assert!(next.epoch() > old.epoch());
    assert!(retired.intake(WAIT).await.is_err());
    assert!(retired.dispatch(8).await.is_err());
    assert_eq!(messages(shard.stream()).await, 1);
    let mut replacement = slots
        .listen(&js, i, Provision::Verify, bind(&next, Action::Run))
        .await
        .unwrap();
    admit(&mut replacement).await;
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
    assert_eq!(messages(shard.stream()).await, 0);
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable JetStream and PostgreSQL"]
async fn owner_and_broker_share_one_canonical_job_in_either_order(pool: PgPool) {
    setup(&pool).await;
    let base = "resolved";
    let js = broker(base).await;
    let slots = Shards::resolved::<Order>(source(base), 2).unwrap();
    let sender = slots
        .publisher(js.clone(), Provision::Create)
        .await
        .unwrap();
    assert!(matches!(
        topology(base, 2)
            .publisher(js.clone(), Provision::Verify)
            .await,
        Err(Error::Drift)
    ));
    let first = resolved(1, "", "key-one");
    let second = resolved(2, "", "key-two");
    let i = slots.slot(&first).unwrap();
    let shard = &slots.bindings()[i];
    let wrong = (0..64)
        .map(|n| resolved(3, &n.to_string(), "key-one"))
        .find(|m| slots.slot(m).unwrap() != i)
        .unwrap();
    let cluster = cluster(&pool, &slots).await;
    let node = cluster.register("owner", &["worker"]).await.unwrap();
    let lease = cluster
        .acquire(&node, &agent(&slots, i))
        .await
        .unwrap()
        .unwrap();
    let originals = Arc::new(vec![first.to_vec().unwrap(), second.to_vec().unwrap()]);
    let mut listener = slots
        .listen(
            &js,
            i,
            Provision::Create,
            assignment(
                &pool,
                shard.destination(),
                &cluster,
                &lease,
                Action::Original(originals),
            ),
        )
        .await
        .unwrap();
    assert!(matches!(
        listener.admit_local(&wrong).await,
        Err(ShardError::Broker(Error::Invalid(_)))
    ));
    let job = listener.admit_local(&first).await.unwrap();
    assert_eq!(messages(shard.stream()).await, 0);
    let snapshot = || async {
        sqlx::query_as::<_, (uuid::Uuid, String, chrono::DateTime<chrono::Utc>, Vec<u8>)>(
            "SELECT id,source,available_at,envelope FROM raddle_jobs WHERE tenant=$1 AND destination=$2
             AND partition_key=destination AND kind='exclusive-inbox' AND kafka_topic IS NULL ORDER BY sequence"
        ).bind(TENANT).bind(shard.destination()).fetch_all(&pool).await.unwrap()
    };
    let local = snapshot().await;
    assert_eq!(local.len(), 1);
    assert_eq!(local[0].0, job);
    assert_eq!(local[0].3, first.to_vec().unwrap());
    send(&sender, base, &first).await;
    assert_eq!(messages(shard.stream()).await, 1);
    assert_eq!(admit(&mut listener).await.sequence, 1);
    assert_eq!(snapshot().await, local);
    send(&sender, base, &second).await;
    assert_eq!(admit(&mut listener).await.sequence, 2);
    let both = snapshot().await;
    assert_eq!(both.len(), 2);
    assert_eq!(both[1].1, local[0].1);
    assert_eq!(both[1].3, second.to_vec().unwrap());
    assert_eq!(listener.admit_local(&second).await.unwrap(), both[1].0);
    let changed = first
        .clone()
        .with_dispatch(Dispatch::resolved(
            Some(GroupId::new("")),
            Some("changed".into()),
        ))
        .unwrap();
    assert!(matches!(
        listener.admit_local(&changed).await,
        Err(ShardError::Store(raddle_postgres::Error::IdentityConflict))
    ));
    assert_eq!(snapshot().await, both);
    assert_eq!(messages(shard.stream()).await, 0);
    for _ in 0..2 {
        assert!(listener.dispatch(8).await.unwrap());
    }
    assert_eq!(
        effects(&pool).await,
        [(1, lease.epoch()), (2, lease.epoch())]
    );
    cluster.release(&lease).await.unwrap();
    assert!(matches!(
        listener.admit_local(&resolved(3, "", "third")).await,
        Err(ShardError::Store(raddle_postgres::Error::Cluster(
            raddle_postgres::cluster::ClusterError::StaleLease
        )))
    ));
    assert_eq!(messages(shard.stream()).await, 0);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        2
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
    const DATABASE: &str = "RADDLE_SHARD_CHILD_DATABASE";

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
                &broker(BASE).await,
                0,
                Provision::Create,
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
        assert_eq!(admit(&mut listener).await.sequence, 1);
        // A deferred trigger refuses the second admission at COMMIT.
        let Err(ShardError::Store(raddle_postgres::Error::Database(error))) =
            listener.intake(WAIT).await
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
    #[ignore = "requires disposable JetStream, PostgreSQL and a child process"]
    async fn hard_loss_recovers_committed_and_unsettled_work(pool: PgPool) {
        setup(&pool).await;
        let slots = topology(BASE, 1);
        let shard = &slots.bindings()[0];
        let js = broker(BASE).await;
        let sender = slots
            .publisher(js.clone(), Provision::Create)
            .await
            .unwrap();
        let first = order(1, "same");
        let follower = order(2, "same");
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
        assert_eq!(messages(shard.stream()).await, 1);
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
        // Allow the original assignment (15 s), job (13 s) and broker
        // AckWait (30 s) to expire without altering any ownership records.
        tokio::time::sleep(Duration::from_secs(31)).await;
        let next = cluster.acquire(&node, &name).await.unwrap().unwrap();
        assert!(next.epoch() > 1);
        let mut listener = slots
            .listen(
                &js,
                0,
                Provision::Verify,
                assignment(&pool, shard.destination(), &cluster, &next, Action::Run),
            )
            .await
            .unwrap();
        let retry = admit(&mut listener).await;
        assert_eq!(retry.sequence, 2);
        assert!(retry.attempt > 1);
        assert_eq!(messages(shard.stream()).await, 0);
        for _ in 0..2 {
            assert!(listener.dispatch(8).await.unwrap());
        }
        assert_eq!(effects(&pool).await, [(1, next.epoch()), (2, next.epoch())]);
        let attempts: Vec<(uuid::Uuid,i32)> = sqlx::query_as("SELECT message_id,attempts FROM raddle_jobs WHERE status='completed' ORDER BY sequence").fetch_all(&pool).await.unwrap();
        assert_eq!(attempts, [(first.id(), 2), (follower.id(), 1)]);
    }
}
