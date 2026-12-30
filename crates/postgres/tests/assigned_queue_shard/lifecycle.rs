use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use chrono::Utc;
use raddle::grouping::GroupId;
use raddle::transport::Transport;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::{
    Delivery, DeliveryKind, HandlerFailure, RetryPolicy, Store, Worker,
    cluster::{AgentSpec, Cluster, ClusterOptions, Lease, Node},
    native_queue::{AssignedShard, QueueShard, QueueShards, ShardPoll, ShardPublisher},
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::sync::Notify;
use tokio::time::{sleep, timeout};
use uuid::Uuid;

#[cfg(unix)]
#[path = "hard_loss.rs"]
mod hard_loss;

const TENANT: &str = "shard-tenant";
const BASE: &str = "orders";
const WAIT: Duration = Duration::from_secs(25);

#[derive(Serialize, Deserialize)]
struct Order {
    number: i32,
    group: String,
}

impl WireMessage for Order {
    const NAME: &'static str = "test.pg-queue-shards.order";
    const VERSION: u32 = 1;
}

fn order(number: i32, group: &str) -> Envelope {
    Envelope::encode(&Order {
        number,
        group: group.into(),
    })
    .unwrap()
}

fn shards() -> QueueShards {
    QueueShards::new("shard_transport", BASE, 2).unwrap()
}

fn order_group(envelope: &Envelope) -> Option<GroupId> {
    envelope
        .decode::<Order>()
        .ok()
        .map(|order| GroupId::new(order.group))
}

#[tokio::test]
async fn shard_publication_refuses_untrusted_scope_before_selecting_a_slot() {
    use raddle::transport::TransportError;
    let pool = PgPoolOptions::new()
        .connect_lazy_with(sqlx::postgres::PgConnectOptions::new_without_pgpass());
    for count in [0, 257] {
        assert!(matches!(
            QueueShards::new("shard_transport", BASE, count),
            Err(raddle_postgres::Error::Invalid("invalid slot count"))
        ));
    }
    let topology = shards();
    for invalid in ["", "bad\0tenant", &"x".repeat(129)] {
        assert!(matches!(
            topology.publisher(pool.clone(), invalid, order_group),
            Err(raddle_postgres::Error::Invalid(_))
        ));
    }
    let sender = topology
        .publisher(pool.clone(), TENANT, |_| panic!("unexpected routing"))
        .unwrap();
    let message = order(1, "same")
        .with_header("tenant".into(), TENANT.into())
        .unwrap();
    assert!(sender.preflight_publish(BASE, Some(TENANT)).is_ok());
    assert!(sender.preflight_dispatch(BASE, &message).is_ok());
    assert!(matches!(
        sender.publish(BASE, &message).await,
        Err(TransportError::Rejected)
    ));
    for (alias, tenant) in [
        (BASE, None),
        (BASE, Some("other")),
        ("orders1", Some(TENANT)),
    ] {
        assert!(matches!(
            sender.publish_scoped(alias, tenant, &message).await,
            Err(TransportError::Rejected)
        ));
    }
    let resolved = message
        .with_dispatch(raddle::grouping::Dispatch::resolved(
            Some(GroupId::new("same")),
            None,
        ))
        .unwrap();
    assert!(matches!(
        sender.publish_scoped(BASE, Some(TENANT), &resolved).await,
        Err(TransportError::Rejected)
    ));
    assert_eq!(pool.size(), 0);
}

fn options(topology: &QueueShards, member_ttl: u64) -> ClusterOptions {
    let mut agents: Vec<_> = topology
        .shards()
        .iter()
        .map(|shard| shard.agent_spec("receiver").unwrap())
        .collect();
    agents.push(AgentSpec::leader("receiver").unwrap());
    ClusterOptions::new("provider-queue-shards", &["receiver"], agents)
        .unwrap()
        .with_timing(
            Duration::from_secs(member_ttl),
            Duration::from_secs(55),
            Duration::from_secs(8),
        )
        .unwrap()
}

async fn connect(pool: &PgPool) -> PgPool {
    // The example caller's pool defaults to a fixed snapshot. The provider
    // must explicitly open READ COMMITTED transactions for its shard work.
    PgPoolOptions::new()
        .max_connections(6)
        .after_connect(|connection, _| {
            Box::pin(async move {
                sqlx::query("SET default_transaction_isolation = 'repeatable read'")
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap()
}

async fn member(pool: &PgPool, options: &ClusterOptions, name: &str) -> (Cluster, Node) {
    let cluster = Cluster::connect(pool.clone(), options.clone())
        .await
        .unwrap();
    let node = cluster.register(name, &["receiver"]).await.unwrap();
    (cluster, node)
}

async fn initialize(pool: &PgPool, topology: &QueueShards) {
    topology.provision(pool).await.unwrap();
    sqlx::query(
        "CREATE TABLE effects (
         ordinal bigint GENERATED ALWAYS AS IDENTITY,
         number int PRIMARY KEY, owner uuid, epoch bigint, envelope bytea
        )",
    )
    .execute(pool)
    .await
    .unwrap();
}

async fn publish(pool: &PgPool, topology: &QueueShards, messages: &[&Envelope]) {
    let publisher = topology
        .publisher(pool.clone(), TENANT, order_group)
        .unwrap();
    for envelope in messages {
        publisher
            .publish_scoped(BASE, Some(TENANT), envelope)
            .await
            .unwrap();
    }
}

async fn transport(pool: &PgPool, shard: &QueueShard) -> Vec<Vec<u8>> {
    sqlx::query_scalar(
        "SELECT envelope FROM shard_transport.raddle_native_ready WHERE queue=$1 ORDER BY queue_order",
    )
    .bind(shard.name()).fetch_all(pool).await.unwrap()
}

async fn custody(pool: &PgPool, id: Uuid) -> (String, i32, i64) {
    sqlx::query_as(
        "SELECT status,attempts,generation FROM raddle_jobs WHERE tenant=$1 AND message_id=$2",
    )
    .bind(TENANT)
    .bind(id)
    .fetch_one(pool)
    .await
    .unwrap()
}

type Effect = (i32, Uuid, i64, Vec<u8>);

async fn effects(pool: &PgPool) -> Vec<Effect> {
    sqlx::query_as("SELECT number,owner,epoch,envelope FROM effects ORDER BY ordinal")
        .fetch_all(pool)
        .await
        .unwrap()
}

fn effect(number: i32, lease: &Lease, envelope: &Envelope) -> Effect {
    (
        number,
        lease.owner(),
        lease.epoch(),
        envelope.to_vec().unwrap(),
    )
}

#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}

type Sender = ShardPublisher<fn(&Envelope) -> Option<GroupId>>;

#[derive(Clone)]
enum Handler {
    Normal,
    Hold(Arc<Gate>),
    RetryOnce(Arc<AtomicBool>),
    StageThenSend(Arc<OnceLock<Sender>>, Arc<Envelope>, Arc<Envelope>),
    #[cfg(unix)]
    ProcessLoss,
}

async fn attach(
    pool: &PgPool,
    cluster: &Cluster,
    shard: &QueueShard,
    lease: &Lease,
    handler: Handler,
) -> AssignedShard {
    let policy = RetryPolicy::try_new(
        Duration::from_millis(50),
        Duration::from_millis(100),
        Duration::from_secs(10),
    )
    .unwrap();
    let mut worker = Worker::new(Store::new(pool.clone()), policy);
    let (owner, epoch) = (lease.owner(), lease.epoch());
    worker
        .handle::<Order, _>(shard.name(), Codecs::default(), move |order, scope| {
            let handler = handler.clone();
            Box::pin(async move {
                let isolation: String = sqlx::query_scalar("SHOW transaction_isolation")
                    .fetch_one(scope.connection())
                    .await
                    .unwrap();
                assert_eq!(isolation, "read committed");
                let envelope = scope.envelope().unwrap().unwrap();
                sqlx::query(
                    "INSERT INTO effects (number,owner,epoch,envelope) VALUES ($1,$2,$3,$4)",
                )
                .bind(order.number)
                .bind(owner)
                .bind(epoch)
                .bind(envelope.to_vec().unwrap())
                .execute(scope.connection())
                .await
                .unwrap();
                match handler {
                    Handler::StageThenSend(sender, staged, child) if order.number == 1 => {
                        scope
                            .stage(
                                "handler",
                                TENANT,
                                &staged,
                                &[Delivery::new(DeliveryKind::Local, "side", Utc::now())],
                            )
                            .await
                            .unwrap();
                        timeout(
                            Duration::from_secs(3),
                            sender
                                .get()
                                .unwrap()
                                .publish_scoped(BASE, Some(TENANT), &child),
                        )
                        .await
                        .unwrap()
                        .unwrap();
                    }
                    Handler::Hold(gate) => {
                        gate.entered.notify_one();
                        gate.release.notified().await;
                    }
                    Handler::RetryOnce(retry)
                        if order.number == 4 && retry.swap(false, Ordering::AcqRel) =>
                    {
                        return Err(HandlerFailure::Retry);
                    }
                    #[cfg(unix)]
                    Handler::ProcessLoss => {
                        println!("uncommitted-shard-effect {}", envelope.id());
                        std::future::pending::<()>().await;
                    }
                    Handler::Normal | Handler::RetryOnce(_) | Handler::StageThenSend(..) => {}
                }
                Ok(())
            })
        })
        .unwrap();
    shard
        .activate(worker, TENANT, cluster.clone(), lease.clone())
        .await
        .unwrap()
        .unwrap()
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn full_shard_retries_before_admitting_queued_followers(pool: PgPool) {
    let topology = shards();
    initialize(&pool, &topology).await;
    Store::new(pool.clone())
        .set_capacity(TENANT, 1)
        .await
        .unwrap();
    let first = order(4, "same");
    let second = order(5, "same");
    let third = order(6, "same");
    let slot = topology.slot_for(TENANT, order_group(&first).as_ref(), &first);
    let shard = &topology.shards()[slot];
    let (cluster, node) = member(&pool, &options(&topology, 90), "owner").await;
    let lease = cluster
        .acquire(&node, shard.agent())
        .await
        .unwrap()
        .unwrap();
    let mut receiver = attach(
        &pool,
        &cluster,
        shard,
        &lease,
        Handler::RetryOnce(Arc::new(AtomicBool::new(true))),
    )
    .await;
    publish(&pool, &topology, &[&first]).await;
    let one = ShardPoll {
        admitted: 1,
        processed: true,
    };
    assert_eq!(receiver.poll(Utc::now(), 8).await.unwrap(), one);

    // Control eligibility independently of the handler's short retry delay.
    sqlx::query("UPDATE raddle_jobs SET available_at=now()+interval '1 day' WHERE message_id=$1")
        .bind(first.id())
        .execute(&pool)
        .await
        .unwrap();
    publish(&pool, &topology, &[&second, &third]).await;
    let queued = [second.to_vec().unwrap(), third.to_vec().unwrap()];
    let idle = ShardPoll {
        admitted: 0,
        processed: false,
    };
    assert_eq!(receiver.poll(Utc::now(), 8).await.unwrap(), idle);
    assert_eq!(custody(&pool, first.id()).await, ("ready".into(), 1, 1));
    assert_eq!(transport(&pool, shard).await, queued);
    assert!(effects(&pool).await.is_empty());

    sqlx::query("UPDATE raddle_jobs SET available_at=now() WHERE message_id=$1")
        .bind(first.id())
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        receiver.poll(Utc::now(), 8).await.unwrap(),
        ShardPoll {
            admitted: 0,
            processed: true
        }
    );
    assert_eq!(transport(&pool, shard).await, queued);
    assert_eq!(custody(&pool, first.id()).await, ("completed".into(), 2, 2));

    // Even the empty inbox cannot hold both followers in a single transaction.
    assert_eq!(receiver.poll(Utc::now(), 8).await.unwrap(), one);
    assert_eq!(transport(&pool, shard).await, queued[1..]);
    assert_eq!(receiver.poll(Utc::now(), 8).await.unwrap(), one);
    assert_eq!(receiver.poll(Utc::now(), 8).await.unwrap(), idle);
    assert!(transport(&pool, shard).await.is_empty());
    for follower in [&second, &third] {
        assert_eq!(
            custody(&pool, follower.id()).await,
            ("completed".into(), 1, 1)
        );
    }
    assert_eq!(
        effects(&pool).await,
        [
            effect(4, &lease, &first),
            effect(5, &lease, &second),
            effect(6, &lease, &third)
        ]
    );
    receiver.close().await.unwrap();
    cluster.leave(&node).await.unwrap();
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn held_quota_before_first_insert_and_inside_handler_uses_transport(observer: PgPool) {
    let topology = shards();
    initialize(&observer, &topology).await;
    let pool = two_connections(&observer).await;
    let first = order(1, "same");
    let slot = topology.slot_for(TENANT, order_group(&first).as_ref(), &first);
    let shard = &topology.shards()[slot];
    let (cluster, node) = member(&pool, &options(&topology, 90), "owner").await;
    let lease = cluster
        .acquire(&node, shard.agent())
        .await
        .unwrap()
        .unwrap();
    let sender = Arc::new(OnceLock::new());
    let staged = Arc::new(order(10, "side"));
    let child = Arc::new(order(2, "same"));
    let handler = Handler::StageThenSend(sender.clone(), staged.clone(), child.clone());
    let mut receiver = attach(&pool, &cluster, shard, &lease, handler).await;
    let sender = sender.get_or_init(|| {
        topology
            .assigned_publisher(&receiver, order_group as fn(&Envelope) -> Option<GroupId>)
            .unwrap()
    });
    let mut pending = Store::new(pool.clone()).begin().await.unwrap();
    pending
        .stage(
            "pending",
            TENANT,
            &order(11, "side"),
            &[Delivery::new(DeliveryKind::Local, "side", Utc::now())],
        )
        .await
        .unwrap();
    timeout(
        Duration::from_secs(3),
        sender.publish_scoped(BASE, Some(TENANT), &first),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(transport(&observer, shard).await, [first.to_vec().unwrap()]);
    pending.rollback().await.unwrap();
    assert_eq!(
        receiver.poll(Utc::now(), 8).await.unwrap(),
        ShardPoll {
            admitted: 1,
            processed: true
        }
    );
    assert_eq!(custody(&pool, staged.id()).await, ("ready".into(), 0, 0));
    assert_eq!(transport(&pool, shard).await, [child.to_vec().unwrap()]);
    assert_eq!(
        receiver.poll(Utc::now(), 8).await.unwrap(),
        ShardPoll {
            admitted: 1,
            processed: true
        }
    );
    let last = order(3, "same");
    sender
        .publish_scoped(BASE, Some(TENANT), &last)
        .await
        .unwrap();
    assert!(transport(&pool, shard).await.is_empty());
    assert_eq!(
        receiver.poll(Utc::now(), 8).await.unwrap(),
        ShardPoll {
            admitted: 0,
            processed: true
        }
    );
    assert_eq!(
        effects(&pool).await,
        [
            effect(1, &lease, &first),
            effect(2, &lease, &child),
            effect(3, &lease, &last)
        ]
    );
    receiver.close().await.unwrap();
    cluster.leave(&node).await.unwrap();
    pool.close().await;
}

async fn two_connections(observer: &PgPool) -> PgPool {
    PgPoolOptions::new()
        .max_connections(2)
        .acquire_timeout(Duration::from_secs(2))
        .connect_with(observer.connect_options().as_ref().clone())
        .await
        .unwrap()
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn bound_remote_pending_and_stale_sends_need_no_third_connection(observer: PgPool) {
    let topology = shards();
    initialize(&observer, &topology).await;
    let pool = two_connections(&observer).await;
    let first = order(1, "same");
    let slot = topology.slot_for(TENANT, order_group(&first).as_ref(), &first);
    let shard = &topology.shards()[slot];
    let other = &topology.shards()[1 - slot];
    let remote = (0..64)
        .map(|n| order(4, &format!("other-{n}")))
        .find(|m| topology.slot_for(TENANT, order_group(m).as_ref(), m) != slot)
        .unwrap();
    let options = options(&topology, 90);
    let (cluster, node) = member(&pool, &options, "owner").await;
    let lease = cluster
        .acquire(&node, shard.agent())
        .await
        .unwrap()
        .unwrap();
    let receiver = attach(&pool, &cluster, shard, &lease, Handler::Normal).await;
    let sender = topology.assigned_publisher(&receiver, order_group).unwrap();
    publish(&observer, &topology, &[&first]).await;
    let second = order(2, "same");
    let third = order(3, "same");
    let held = pool.acquire().await.unwrap();
    for message in [&remote, &second] {
        sender
            .publish_scoped(BASE, Some(TENANT), message)
            .await
            .unwrap();
    }
    assert_eq!(
        transport(&observer, other).await,
        [remote.to_vec().unwrap()]
    );
    assert_eq!(
        transport(&observer, shard).await,
        [first.to_vec().unwrap(), second.to_vec().unwrap()]
    );
    drop(held);
    cluster.release(&lease).await.unwrap();
    let held = pool.acquire().await.unwrap();
    sender
        .publish_scoped(BASE, Some(TENANT), &third)
        .await
        .unwrap();
    assert_eq!(
        transport(&observer, shard).await,
        [
            first.to_vec().unwrap(),
            second.to_vec().unwrap(),
            third.to_vec().unwrap()
        ]
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs")
            .fetch_one(&observer)
            .await
            .unwrap(),
        0
    );
    drop(held);
    receiver.close().await.unwrap();
    cluster.leave(&node).await.unwrap();
    pool.close().await;
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn queued_publishers_cannot_extend_a_dropped_provider_session(pool: PgPool) {
    let topology = shards();
    initialize(&pool, &topology).await;
    let first = order(1, "same");
    let slot = topology.slot_for(TENANT, order_group(&first).as_ref(), &first);
    let shard = &topology.shards()[slot];
    let options = options(&topology, 90);
    let (a, owner) = member(&pool, &options, "owner").await;
    let b_pool = connect(&pool).await;
    let (b, peer) = member(&b_pool, &options, "peer").await;
    let lease = a.acquire(&owner, shard.agent()).await.unwrap().unwrap();
    let receiver = attach(&pool, &a, shard, &lease, Handler::Normal).await;
    let sender = topology.assigned_publisher(&receiver, order_group).unwrap();
    let other = topology.assigned_publisher(&receiver, order_group).unwrap();
    let second = order(2, "same");
    let third = order(3, "same");
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE shard_transport.raddle_native_ready IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *blocker)
        .await
        .unwrap();
    let mut active = std::pin::pin!(sender.publish_scoped(BASE, Some(TENANT), &first));
    let mut queued = std::pin::pin!(other.publish_scoped(BASE, Some(TENANT), &second));
    // Start the provider transaction, then park another publisher without
    // driving the first future. No sleeps or scheduling races.
    assert!(futures_util::poll!(&mut active).is_pending());
    assert!(futures_util::poll!(&mut queued).is_pending());
    drop(receiver);
    blocker.rollback().await.unwrap();
    active.await.unwrap();
    assert_eq!(custody(&pool, first.id()).await, ("ready".into(), 0, 0));
    // Even a suspended waiter must not retain the backend. Synchronize with
    // the close-on-drop session before resuming that waiter.
    timeout(
        Duration::from_secs(3),
        sqlx::query(
            "SELECT pg_advisory_xact_lock(hashtextextended(jsonb_build_array(
         'raddle.pg-native-shard.v1', 'shard_transport.raddle_native_ready'::regclass::oid,
         $1::text)::text, 0))",
        )
        .bind(shard.name())
        .execute(&pool),
    )
    .await
    .unwrap()
    .unwrap();
    queued.await.unwrap();
    assert_eq!(transport(&pool, shard).await, [second.to_vec().unwrap()]);
    a.release(&lease).await.unwrap();
    let next = b.acquire(&peer, shard.agent()).await.unwrap().unwrap();
    let mut replacement = attach(&b_pool, &b, shard, &next, Handler::Normal).await;
    sender
        .publish_scoped(BASE, Some(TENANT), &third)
        .await
        .unwrap();
    assert_eq!(
        transport(&pool, shard).await,
        [second.to_vec().unwrap(), third.to_vec().unwrap()]
    );
    for admitted in [2, 0, 0] {
        assert_eq!(
            replacement.poll(Utc::now(), 8).await.unwrap(),
            ShardPoll {
                admitted,
                processed: true
            }
        );
    }
    assert_eq!(
        effects(&pool).await,
        [
            effect(1, &next, &first),
            effect(2, &next, &second),
            effect(3, &next, &third)
        ]
    );
    replacement.close().await.unwrap();
    a.leave(&owner).await.unwrap();
    b.leave(&peer).await.unwrap();
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn assigned_publication_preserves_local_and_remote_custody(pool: PgPool) {
    let topology = shards();
    initialize(&pool, &topology).await;
    let first = order(1, "same");
    let slot = topology.slot_for(TENANT, order_group(&first).as_ref(), &first);
    let shard = &topology.shards()[slot];
    let other = &topology.shards()[1 - slot];
    let remote = (0..64)
        .map(|n| order(5, &format!("other-{n}")))
        .find(|m| topology.slot_for(TENANT, order_group(m).as_ref(), m) != slot)
        .unwrap();
    let options = options(&topology, 90);
    let (a, owner) = member(&pool, &options, "owner").await;
    let b_pool = connect(&pool).await;
    let (b, peer) = member(&b_pool, &options, "peer").await;
    let lease = a.acquire(&owner, shard.agent()).await.unwrap().unwrap();
    let adjacent = b.acquire(&peer, other.agent()).await.unwrap().unwrap();
    let mut receiver = attach(&pool, &a, shard, &lease, Handler::Normal).await;
    let mut neighbor = attach(&b_pool, &b, other, &adjacent, Handler::Normal).await;
    let sender = topology.assigned_publisher(&receiver, order_group).unwrap();
    for (schema, base, count) in [
        ("shard_transport", BASE, 3),
        ("shard_transport", "returns", 2),
        ("other_transport", BASE, 2),
    ] {
        assert!(matches!(
            QueueShards::new(schema, base, count)
                .unwrap()
                .assigned_publisher(&receiver, order_group),
            Err(raddle_postgres::Error::Invalid(
                "different native shard topology"
            ))
        ));
    }
    let second = order(2, "same");
    for msg in [&first, &first, &second, &remote] {
        sender
            .publish_scoped(BASE, Some(TENANT), msg)
            .await
            .unwrap();
    }
    assert!(transport(&pool, shard).await.is_empty());
    assert_eq!(transport(&pool, other).await, [remote.to_vec().unwrap()]);
    for msg in [&first, &second] {
        assert_eq!(custody(&pool, msg.id()).await, ("ready".into(), 0, 0));
    }
    assert!(effects(&pool).await.is_empty());
    let third = order(3, "same");
    let fourth = order(4, "same");
    publish(&pool, &topology, &[&third]).await;
    sender
        .publish_scoped(BASE, Some(TENANT), &fourth)
        .await
        .unwrap();
    assert_eq!(
        transport(&pool, shard).await,
        [third.to_vec().unwrap(), fourth.to_vec().unwrap()]
    );
    for admitted in [2, 0, 0, 0] {
        assert_eq!(
            receiver.poll(Utc::now(), 8).await.unwrap(),
            ShardPoll {
                admitted,
                processed: true
            }
        );
    }
    assert_eq!(
        neighbor.poll(Utc::now(), 8).await.unwrap(),
        ShardPoll {
            admitted: 1,
            processed: true
        }
    );
    assert_eq!(
        effects(&pool).await,
        [
            effect(1, &lease, &first),
            effect(2, &lease, &second),
            effect(3, &lease, &third),
            effect(4, &lease, &fourth),
            effect(5, &adjacent, &remote)
        ]
    );
    receiver.close().await.unwrap();
    neighbor.close().await.unwrap();
    a.leave(&owner).await.unwrap();
    b.leave(&peer).await.unwrap();
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn local_commit_error_does_not_publish_a_second_copy(pool: PgPool) {
    let topology = shards();
    initialize(&pool, &topology).await;
    let message = order(1, "same");
    let slot = topology.slot_for(TENANT, order_group(&message).as_ref(), &message);
    let shard = &topology.shards()[slot];
    let (cluster, node) = member(&pool, &options(&topology, 90), "owner").await;
    let lease = cluster
        .acquire(&node, shard.agent())
        .await
        .unwrap()
        .unwrap();
    let receiver = attach(&pool, &cluster, shard, &lease, Handler::Normal).await;
    let sender = topology.assigned_publisher(&receiver, order_group).unwrap();
    sqlx::raw_sql(
        "CREATE FUNCTION refuse_commit() RETURNS trigger AS $$
         BEGIN RAISE EXCEPTION 'local commit refused'; END $$ LANGUAGE plpgsql;
         CREATE CONSTRAINT TRIGGER refuse_commit AFTER INSERT ON raddle_jobs
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION refuse_commit();",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert!(matches!(
        sender.publish_scoped(BASE, Some(TENANT), &message).await,
        Err(raddle::transport::TransportError::Transient)
    ));
    assert!(transport(&pool, shard).await.is_empty());
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    receiver.close().await.unwrap();
    cluster.leave(&node).await.unwrap();
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn joined_provider_drain_transfers_the_native_shard(pool: PgPool) {
    let topology = shards();
    initialize(&pool, &topology).await;
    let first = order(1, "same");
    let follower = order(2, "same");
    let slot = topology.slot_for(TENANT, Some(&GroupId::new("same")), &first);
    let shard = &topology.shards()[slot];
    let options = options(&topology, 90);
    let a_pool = connect(&pool).await;
    let b_pool = connect(&pool).await;
    let (a, owner) = member(&a_pool, &options, "source").await;
    let (b, successor) = member(&b_pool, &options, "successor").await;
    let leadership = a.acquire_leadership(&owner).await.unwrap().unwrap();
    let first_lease = a
        .acquire_for_start(&leadership, &owner, shard.agent())
        .await
        .unwrap()
        .unwrap();
    let gate = Arc::new(Gate::default());
    let mut receiver = attach(
        &a_pool,
        &a,
        shard,
        &first_lease,
        Handler::Hold(gate.clone()),
    )
    .await;
    let sender = topology.assigned_publisher(&receiver, order_group).unwrap();
    publish(&pool, &topology, &[&first]).await;
    let drain = tokio::spawn(async move {
        let report = receiver.poll(Utc::now(), 8).await.unwrap();
        receiver.close().await.unwrap();
        report
    });
    timeout(WAIT, gate.entered.notified()).await.unwrap();
    assert!(!drain.is_finished());
    sender
        .publish_scoped(BASE, Some(TENANT), &follower)
        .await
        .unwrap();
    assert!(transport(&pool, shard).await.is_empty());
    assert_eq!(custody(&pool, first.id()).await, ("active".into(), 1, 1));
    assert_eq!(custody(&pool, follower.id()).await, ("ready".into(), 0, 0));
    assert!(effects(&pool).await.is_empty());
    gate.release.notify_one();
    assert_eq!(
        timeout(WAIT, drain).await.unwrap().unwrap(),
        ShardPoll {
            admitted: 1,
            processed: true
        }
    );

    // The provider session has joined and withdrawn, so now the ordinary
    // control path may move the assignment to a different member.
    let replacement = a
        .transfer_joined_agent(&leadership, &first_lease, &successor)
        .await
        .unwrap();
    assert_eq!(replacement.owner(), successor.instance());
    assert_eq!(replacement.epoch(), first_lease.epoch() + 1);
    let mut receiver = attach(&b_pool, &b, shard, &replacement, Handler::Normal).await;
    let last = order(3, "same");
    sender
        .publish_scoped(BASE, Some(TENANT), &last)
        .await
        .unwrap();
    assert_eq!(transport(&pool, shard).await, [last.to_vec().unwrap()]);
    assert_eq!(
        receiver.poll(Utc::now(), 8).await.unwrap(),
        ShardPoll {
            admitted: 1,
            processed: true
        }
    );
    assert_eq!(
        effects(&pool).await,
        [
            effect(1, &first_lease, &first),
            effect(2, &replacement, &follower)
        ]
    );
    assert_eq!(
        custody(&pool, follower.id()).await,
        ("completed".into(), 1, 1)
    );
    assert!(receiver.poll(Utc::now(), 8).await.unwrap().processed);
    assert_eq!(
        effects(&pool).await.last(),
        Some(&effect(3, &replacement, &last))
    );
    receiver.close().await.unwrap();
    a.leave(&owner).await.unwrap();
    b.leave(&successor).await.unwrap();
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn neighbor_retries_and_commits_under_its_existing_lease_while_held(pool: PgPool) {
    let topology = shards();
    initialize(&pool, &topology).await;
    let held = order(1, "held");
    let slot = topology.slot_for(TENANT, Some(&GroupId::new("held")), &held);
    let group = (0..64)
        .map(|n| format!("neighbor-{n}"))
        .find(|group| topology.slot_for(TENANT, Some(&GroupId::new(group)), &held) != slot)
        .unwrap();
    let warm = order(3, &group);
    let original = order(4, &group);
    let shard_a = &topology.shards()[slot];
    let shard_b = &topology.shards()[1 - slot];
    let options = options(&topology, 90);
    let a_pool = connect(&pool).await;
    let b_pool = connect(&pool).await;
    let (cluster_a, a) = member(&a_pool, &options, "holder").await;
    let (cluster_b, b) = member(&b_pool, &options, "neighbor").await;
    let leadership = cluster_a.acquire_leadership(&a).await.unwrap().unwrap();
    let lease_b = cluster_b
        .acquire_for_start(&leadership, &b, shard_b.agent())
        .await
        .unwrap()
        .unwrap();
    let mut neighbor = attach(
        &b_pool,
        &cluster_b,
        shard_b,
        &lease_b,
        Handler::RetryOnce(Arc::new(AtomicBool::new(true))),
    )
    .await;
    publish(&pool, &topology, &[&warm]).await;
    assert_eq!(
        neighbor.poll(Utc::now(), 8).await.unwrap(),
        ShardPoll {
            admitted: 1,
            processed: true
        }
    );
    let warm_effect = effect(3, &lease_b, &warm);
    assert_eq!(effects(&pool).await, std::slice::from_ref(&warm_effect));

    let lease_a = cluster_a
        .acquire_for_start(&leadership, &a, shard_a.agent())
        .await
        .unwrap()
        .unwrap();
    let gate = Arc::new(Gate::default());
    let mut holder = attach(
        &a_pool,
        &cluster_a,
        shard_a,
        &lease_a,
        Handler::Hold(gate.clone()),
    )
    .await;
    publish(&pool, &topology, &[&held]).await;
    let drained = tokio::spawn(async move {
        let report = holder.poll(Utc::now(), 8).await.unwrap();
        holder.close().await.unwrap();
        report
    });
    timeout(WAIT, gate.entered.notified()).await.unwrap();
    let original_effect = effect(4, &lease_b, &original);
    let while_held = timeout(Duration::from_secs(6), async {
        cluster_a.heartbeat(&a).await.unwrap();
        publish(&pool, &topology, &[&original]).await;
        assert_eq!(
            transport(&pool, shard_b).await,
            [original.to_vec().unwrap()]
        );
        assert_eq!(
            neighbor.poll(Utc::now(), 8).await.unwrap(),
            ShardPoll {
                admitted: 1,
                processed: true
            }
        );
        assert_eq!(custody(&pool, original.id()).await, ("ready".into(), 1, 1));
        assert_eq!(effects(&pool).await, std::slice::from_ref(&warm_effect));
        sleep(Duration::from_millis(125)).await;
        assert_eq!(
            neighbor.poll(Utc::now(), 8).await.unwrap(),
            ShardPoll {
                admitted: 0,
                processed: true
            }
        );
        assert_eq!(
            custody(&pool, original.id()).await,
            ("completed".into(), 2, 2)
        );
        assert!(transport(&pool, shard_b).await.is_empty());
        assert_eq!(
            effects(&pool).await,
            [warm_effect.clone(), original_effect.clone()]
        );
        assert_eq!(custody(&pool, held.id()).await, ("active".into(), 1, 1));
        assert_conflicting_locks(&pool, &lease_a).await;
        let assignments = cluster_a.assignments(8).await.unwrap();
        for lease in [&lease_a, &lease_b] {
            let row = assignments
                .iter()
                .find(|row| row.agent == lease.agent())
                .unwrap();
            assert_eq!((row.owner, row.epoch), (Some(lease.owner()), lease.epoch()));
            assert!(row.live);
        }
    })
    .await;
    gate.release.notify_one();
    assert!(
        while_held.is_ok(),
        "neighbor did not settle and commit while the holder was active"
    );
    assert_eq!(
        timeout(WAIT, drained).await.unwrap().unwrap(),
        ShardPoll {
            admitted: 1,
            processed: true
        }
    );

    // After opening the gate, read back final effects separately.
    assert_eq!(
        effects(&pool).await,
        [warm_effect, effect(1, &lease_a, &held), original_effect]
    );
    assert_eq!(custody(&pool, held.id()).await, ("completed".into(), 1, 1));
    neighbor.close().await.unwrap();
    cluster_a.leave(&a).await.unwrap();
    cluster_b.leave(&b).await.unwrap();
}

async fn assert_conflicting_locks(pool: &PgPool, lease: &Lease) {
    // Probe the row modes required by the assignment writer and member DELETE
    // without issuing a transfer or deleting a live member.
    let assignment = sqlx::query(
        "SELECT 1 FROM raddle_cluster_agents
         WHERE namespace=$1 AND name=$2 FOR NO KEY UPDATE NOWAIT",
    )
    .bind(lease.namespace())
    .bind(lease.agent())
    .fetch_one(pool)
    .await
    .unwrap_err();
    let member = sqlx::query(
        "SELECT 1 FROM raddle_cluster_members
         WHERE namespace=$1 AND instance=$2 FOR UPDATE NOWAIT",
    )
    .bind(lease.namespace())
    .bind(lease.owner())
    .fetch_one(pool)
    .await
    .unwrap_err();
    for error in [assignment, member] {
        assert_eq!(
            error.as_database_error().unwrap().code().as_deref(),
            Some("55P03")
        );
    }
}
