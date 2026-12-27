use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::grouping::{Dispatch, GroupId};
use raddle::sequencing::SlotSet;
use raddle::wire::Envelope;
use raddle_batching::postgres::{BatchStore, Isolation};
use raddle_batching::{Options, Resolution};
use raddle_host::Host;
use raddle_messaging::effects::HandlerOutput;
use raddle_messaging::scoped::{HandleFuture, LocalOnlyFlush, ScopedHandler};
use raddle_messaging::{BoxFuture, BusBuilder, DurableEndpoint, EndpointPolicies, MessageContext};
use raddle_policies::{PolicySet, ReplaySafety};
use raddle_postgres::grouping::{Grouping, Mode};
use raddle_postgres::{RetryPolicy, Scope};
use raddle_pubsub::Custody;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use tokio::time::{sleep, timeout};
use uuid::Uuid;

use super::{A, Order, PubsubMessage, Store, Subscriber, assert_report, database, serve};

const DESTINATION: &str = "grouped-orders";
const DOMAIN: &str = "pubsub-orders";
const TENANT: &str = "tenant-a";
const WAIT: Duration = Duration::from_secs(10);

fn order(name: &str, group: &GroupId) -> Envelope {
    Envelope::encode(&Order { name: name.into() })
        .unwrap()
        .with_dispatch(Dispatch::resolved(Some(group.clone()), None))
        .unwrap()
}

async fn admit(pool: &PgPool, store: &Store, grouping: &Grouping) -> i16 {
    let hot = GroupId::new("held");
    let slots = SlotSet::new(DOMAIN, 2).unwrap();
    let slot = |group: &GroupId| slots.slot(TENANT, Some(group), Uuid::nil());
    let cold = (0..32)
        .map(|n| GroupId::new(format!("independent-{n}")))
        .find(|group| slot(group) != slot(&hot))
        .unwrap();
    let (fixture, channel, stop, task) = serve(pool).await;
    fixture.state.lock().unwrap().grouped_destination = Some(DESTINATION);
    let auth: raddle_pubsub::AsciiMetadataValue = "Bearer local-a".parse().unwrap();
    let mut subscriber = Subscriber::<Order>::new(channel, A, TENANT, DESTINATION, store.clone())
        .unwrap()
        .with_grouped_custody(grouping.clone());
    let head = order("head", &hot);
    let follower = order("follower", &hot);
    let neighbor = order("neighbor", &cold);
    let conflict = head
        .clone()
        .with_dispatch(Dispatch::resolved(Some(cold), None))
        .unwrap();
    let unresolved = Envelope::encode(&Order {
        name: "unresolved".into(),
    })
    .unwrap();
    for (offset, original) in [&head, &follower, &neighbor, &head, &conflict, &unresolved]
        .into_iter()
        .enumerate()
    {
        fixture.enqueue_message(
            A,
            PubsubMessage {
                message_id: format!("native-{}", offset + 1),
                data: original.to_vec().unwrap(),
                publish_time: Some(prost_types::Timestamp {
                    seconds: 1_800_000_000,
                    nanos: 0,
                }),
                attributes: [
                    (
                        "content-type".into(),
                        "application/vnd.raddle.envelope+json".into(),
                    ),
                    ("id".into(), original.id().to_string()),
                    ("message-type".into(), original.contract().into()),
                    ("tenant".into(), "untrusted-tenant".into()),
                ]
                .into(),
                ordering_key: "untrusted-provider-order".into(),
            },
        );
    }
    let reports = timeout(WAIT, subscriber.receive_once(Some(&auth)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reports.len(), 6);
    for (report, id) in reports[..4]
        .iter()
        .zip(["native-1", "native-2", "native-3", "native-4"])
    {
        assert_report(report, id, Custody::Committed, Ok(()));
    }
    assert_report(&reports[4], "native-5", Custody::Conflict, Ok(()));
    assert_report(&reports[5], "native-6", Custody::Invalid, Ok(()));
    {
        let state = fixture.state.lock().unwrap();
        let mut acknowledged = state.acknowledged.clone();
        acknowledged.sort_unstable();
        assert_eq!(
            acknowledged,
            ["native-1", "native-2", "native-3", "native-4"].map(|id| (
                A.to_owned(),
                id.to_owned(),
                1
            ))
        );
        let mut retry_requested = state.retry_requested.clone();
        retry_requested.sort_unstable();
        assert_eq!(
            retry_requested,
            [
                (A.into(), "native-5".into(), 1),
                (A.into(), "native-6".into(), 1)
            ]
        );
        assert!(state.in_flight.is_empty());
    }
    let rows: (i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM raddle_jobs WHERE tenant='tenant-a' AND status='ready'),
                (SELECT count(*) FROM raddle_grouping_receipts),
                (SELECT count(*) FROM raddle_idempotency)",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(rows, (3, 3, 0));
    drop(subscriber);
    stop.send(()).unwrap();
    timeout(WAIT, task).await.unwrap().unwrap().unwrap();
    i16::try_from(slot(&hot)).unwrap()
}

async fn independent(pool: &PgPool) -> PgPool {
    sqlx::query(
        "CREATE TABLE mode_effects (sequence bigserial PRIMARY KEY, tenant text, name text UNIQUE)",
    )
    .execute(pool)
    .await
    .unwrap();
    PgPoolOptions::new()
        .max_connections(6)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap()
}

async fn write_effect(order: &Order, scope: &mut Scope<'static>) -> Result<(), sqlx::Error> {
    assert_eq!(scope.tenant(), Some(TENANT));
    sqlx::query("INSERT INTO mode_effects(tenant,name) VALUES($1,$2)")
        .bind(TENANT)
        .bind(&order.name)
        .execute(scope.connection())
        .await?;
    Ok(())
}

async fn effects(pool: &PgPool) -> Vec<String> {
    sqlx::query_scalar("SELECT name FROM mode_effects WHERE tenant=$1 ORDER BY sequence")
        .bind(TENANT)
        .fetch_all(pool)
        .await
        .unwrap()
}

async fn run_batch(batches: &BatchStore, grouping: &Grouping) -> bool {
    batches
        .run_grouped_once::<sqlx::Error, _, _>(
            DESTINATION,
            grouping,
            Utc::now(),
            WAIT * 2,
            WAIT,
            Utc::now(),
            Isolation::Disabled,
            |view, scope| {
                Box::pin(async move {
                    assert_eq!(view.key().tenant(), TENANT);
                    let grouped = view.originals().len();
                    assert_eq!(
                        grouped,
                        if view.key().group() == Some("held") {
                            2
                        } else {
                            1
                        }
                    );
                    for original in view.input() {
                        let order = original.value.decode::<Order>().unwrap();
                        sqlx::query("INSERT INTO mode_effects(tenant,name) VALUES($1,$2)")
                            .bind(view.key().tenant())
                            .bind(order.name)
                            .execute(scope.connection())
                            .await?;
                    }
                    Ok(Resolution::committed(view.originals()))
                })
            },
            |_| false,
        )
        .await
        .unwrap()
        .claimed
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database via RADDLE_PUBSUB_TEST_PG_SOCKET"]
async fn grouped_batch_claims_admitted_pubsub_originals_only_when_their_slot_is_free() {
    let (pool, store) = database("grouped_batch").await;
    let execution = independent(&pool).await;
    let batches = BatchStore::new(execution.clone());
    let grouping = Grouping::new(DOMAIN, 2, Mode::Batch).unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder
        .partitioned_batch::<Order>(DESTINATION, store.clone(), grouping.clone())
        .unwrap();
    builder.route::<Order>(DESTINATION).unwrap();
    let _bus = builder.build();
    let slot = admit(&pool, &store, &grouping).await;
    let hold = store
        .try_grouping_slot(&grouping, slot)
        .await
        .unwrap()
        .unwrap();
    let options = Options::new(2, Duration::from_millis(1), 8).unwrap();
    for _ in 0..2 {
        assert!(
            batches
                .assemble_grouped(DESTINATION, &grouping, options, Utc::now(), |_| Ok(None))
                .await
                .unwrap()
                .is_some()
        );
    }
    assert!(run_batch(&batches, &grouping).await);
    assert_eq!(effects(&pool).await, ["neighbor"]);
    assert!(!run_batch(&batches, &grouping).await);
    let busy: Vec<i32> = sqlx::query_scalar(
        "SELECT attempts FROM raddle_jobs WHERE grouping_slot=$1 ORDER BY sequence",
    )
    .bind(slot)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(busy, [0, 0]);
    drop(hold);
    timeout(WAIT, async {
        while !run_batch(&batches, &grouping).await {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(effects(&pool).await, ["neighbor", "head", "follower"]);
    assert!(!run_batch(&batches, &grouping).await);
    println!(
        "mode=batch commit_before_ack=4 rejected_requeued=2 independent_slot=true held_attempts=0 original_effects=3"
    );
    execution.close().await;
    pool.close().await;
}

struct PolicyHandler;

impl ScopedHandler<Order> for PolicyHandler {
    type Resources = ();
    type Reply = ();
    type Error = sqlx::Error;

    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async { Ok(()) })
    }

    fn handle<'a>(
        &'a self,
        order: &'a Order,
        _: &'a mut (),
        scope: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> HandleFuture<'a, (), (), Self::Error> {
        Box::pin(async move {
            write_effect(order, scope).await?;
            Ok(HandlerOutput {
                reply: (),
                effects: Default::default(),
            })
        })
    }
}

#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database via RADDLE_PUBSUB_TEST_PG_SOCKET"]
async fn grouped_policy_host_joins_admitted_pubsub_work_without_claiming_a_held_slot() {
    let (pool, store) = database("grouped_policy").await;
    let execution = independent(&pool).await;
    let grouping = Grouping::new(DOMAIN, 2, Mode::Policy).unwrap();
    let mut endpoint = DurableEndpoint::new(
        raddle_postgres::Store::new(execution.clone()),
        DESTINATION,
        2,
        RetryPolicy::default(),
    )
    .unwrap();
    endpoint
        .policies(EndpointPolicies::new(PolicySet::default()))
        .unwrap();
    endpoint.partitioned(DOMAIN, 2).unwrap();
    endpoint
        .handle_policy::<Order, _>(
            Arc::new(PolicyHandler),
            Arc::new(LocalOnlyFlush),
            ReplaySafety::Transactional,
        )
        .unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.partitioned_durable(&endpoint).unwrap();
    builder.route::<Order>(DESTINATION).unwrap();
    let _bus = builder.build();
    let slot = admit(&pool, &store, &grouping).await;
    let hold = store
        .try_grouping_slot(&grouping, slot)
        .await
        .unwrap()
        .unwrap();
    let mut host = Host::new(WAIT).unwrap();
    endpoint
        .attach(&mut host, Duration::from_millis(10))
        .unwrap();
    let handle = host.handle();
    let task = tokio::spawn(host.run());
    timeout(WAIT, async {
        while effects(&pool).await.is_empty() {
            sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(effects(&pool).await, ["neighbor"]);
    let busy: (i64, i64) = sqlx::query_as(
        "SELECT count(*) FILTER (WHERE j.attempts<>0), count(p.job_id)
         FROM raddle_jobs j LEFT JOIN raddle_policy_attempts p ON p.job_id=j.id
         WHERE j.grouping_slot=$1",
    )
    .bind(slot)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(busy, (0, 0));
    drop(hold);
    timeout(WAIT, async {
        while effects(&pool).await.len() != 3 {
            sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();
    handle.shutdown();
    timeout(WAIT, task).await.unwrap().unwrap().unwrap();
    assert_eq!(effects(&pool).await, ["neighbor", "head", "follower"]);
    let attempts: Vec<(String, i32, i64)> = sqlx::query_as(
        "SELECT j.status,j.attempts,p.handling FROM raddle_jobs j JOIN raddle_policy_attempts p ON p.job_id=j.id",
    ).fetch_all(&pool).await.unwrap();
    assert_eq!(attempts, vec![("completed".into(), 1, 1); 3]);
    println!(
        "mode=policy commit_before_ack=4 rejected_requeued=2 independent_slot=true held_policy_attempts=0 original_effects=3 host_joined=true"
    );
    execution.close().await;
    pool.close().await;
}
