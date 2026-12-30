//! Public actor admission, activation, transaction, and joined restart witnesses.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use raddle::grouping::{Dispatch, DispatchOptions, GroupId};
use raddle::transport::ReceiveSettlement;
use raddle::wire::{Envelope, WireMessage};
use raddle::{KafkaRecordCoordinates, RuntimeBuilder};
use raddle_host::{Host, HostHandle, ServiceState};
use raddle_messaging::actors::{ActorDefinition, ActorId, Mailbox, placement};
use raddle_messaging::{
    BusBuilder, BusError, Cancellation, LocalQueue, MessageBus, MessageContext, QueueMode,
    QueueSettings, ReceiveIdempotency, TrustedOrigin,
};
use raddle_postgres::{Delivery, DeliveryKind, Error, HandlerFailure, Store};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::sync::{Semaphore, mpsc};
use tokio::time::{sleep, timeout};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(25);

#[derive(Serialize, Deserialize)]
struct Add {
    id: Uuid,
    amount: i32,
    hold: bool,
    reject: bool,
}
impl WireMessage for Add {
    const NAME: &'static str = "counter.add";
    const VERSION: u32 = 1;
}
fn add(id: Uuid, amount: i32) -> Add {
    Add {
        id,
        amount,
        hold: false,
        reject: false,
    }
}

#[derive(Serialize, Deserialize)]
struct Changed(i32);
impl WireMessage for Changed {
    const NAME: &'static str = "counter.changed";
    const VERSION: u32 = 1;
}

#[derive(Default, Serialize, Deserialize)]
struct Counter {
    value: i32,
    // A reload cannot reconstruct the in-memory instance marker.
    #[serde(skip)]
    instance: Option<Uuid>,
}

#[derive(Debug)]
struct Seen {
    tenant: String,
    actor: Uuid,
    instance: Uuid,
    value: i32,
}

fn origin(tenant: &str) -> TrustedOrigin {
    TrustedOrigin::authenticated(tenant, "device", None).unwrap()
}
fn builder() -> BusBuilder {
    BusBuilder::new(RuntimeBuilder::default().build())
}

struct Fixture {
    bus: MessageBus,
    mailbox: Mailbox,
    host: Host,
    entered: mpsc::UnboundedReceiver<Seen>,
    release: Arc<Semaphore>,
}

fn fixture(store: Store) -> Fixture {
    configured_fixture(store, builder())
}

fn configured_fixture(store: Store, routes: BusBuilder) -> Fixture {
    let (tx, entered) = mpsc::unbounded_channel();
    let release = Arc::new(Semaphore::new(0));
    let gate = release.clone();
    let mut actors = ActorDefinition::<Counter>::new(store, "counter", 2).unwrap();
    actors
        .handle::<Add>(
            |m| m.id,
            move |key, message, state, scope| {
                let tx = tx.clone();
                let gate = gate.clone();
                Box::pin(async move {
                    state.value += message.amount;
                    let instance = *state.instance.get_or_insert_with(Uuid::new_v4);
                    tx.send(Seen {
                        tenant: key.tenant().into(),
                        actor: key.id(),
                        instance,
                        value: state.value,
                    })
                    .unwrap();
                    if message.hold {
                        gate.acquire().await.unwrap().forget();
                    }
                    let effect = Envelope::encode(&Changed(state.value)).unwrap();
                    scope
                        .stage(
                            "counter",
                            key.tenant(),
                            &effect,
                            &[Delivery::new(
                                DeliveryKind::Remote,
                                "observations",
                                Utc::now(),
                            )],
                        )
                        .await
                        .unwrap();
                    if message.reject {
                        return Err(HandlerFailure::Reject);
                    }
                    Ok(())
                })
            },
        )
        .unwrap();
    let mailbox = actors.mailbox();
    let (bus, runner) = routes.build_with_actor(actors).unwrap();
    let mut host = Host::new(Duration::from_secs(5)).unwrap();
    runner.attach(&mut host, "counter").unwrap();
    Fixture {
        bus,
        mailbox,
        host,
        entered,
        release,
    }
}

async fn drive(host: Host, scenario: impl Future<Output = ()>) {
    let handle = host.handle();
    let mut run = std::pin::pin!(host.run());
    tokio::select! {
        result = &mut run => panic!("owner exited during scenario: {result:?}"),
        () = scenario => {}
    }
    handle.shutdown();
    run.await.unwrap();
}

async fn committed(mailbox: &Mailbox, key: &ActorId, value: i32) {
    loop {
        if mailbox
            .find::<Counter>(key)
            .await
            .unwrap()
            .is_some_and(|s| s.value == value)
        {
            return;
        }
        sleep(Duration::from_millis(10)).await;
    }
}
async fn effects(pool: &PgPool) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM raddle_jobs WHERE destination='observations' AND kind='remote'",
    )
    .fetch_one(pool)
    .await
    .unwrap()
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn same_slot_siblings_progress_while_followers_wait(pool: PgPool) {
    timeout(WAIT, async {
        let store = Store::new(pool.clone());
        store.migrate().await.unwrap();
        let Fixture {
            bus,
            mailbox,
            host,
            mut entered,
            release,
        } = fixture(store);
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        drive(host, async {
            bus.send(
                &Add {
                    hold: true,
                    ..add(a, 1)
                },
                origin("red"),
            )
            .await
            .unwrap();
            let first = entered.recv().await.unwrap();
            assert_eq!((first.actor, first.value), (a, 1));
            assert!(mailbox.acquire().await.unwrap().is_none());
            bus.send(&add(a, 2), origin("red")).await.unwrap();
            bus.send(&add(b, 4), origin("red")).await.unwrap();
            let sibling = entered.recv().await.unwrap();
            assert_eq!((sibling.actor, sibling.value), (b, 4));
            committed(&mailbox, &ActorId::new("red", b).unwrap(), 4).await;
            bus.send(&add(a, 8), origin("blue")).await.unwrap();
            let tenant = entered.recv().await.unwrap();
            assert_eq!(
                (tenant.tenant.as_str(), tenant.actor, tenant.value),
                ("blue", a, 8)
            );
            assert_ne!(tenant.instance, first.instance);
            committed(&mailbox, &ActorId::new("blue", a).unwrap(), 8).await;
            assert!(
                mailbox
                    .find::<Counter>(&ActorId::new("red", a).unwrap())
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(entered.try_recv().is_err());
            release.add_permits(1);
            let follower = entered.recv().await.unwrap();
            assert_eq!(
                (follower.actor, follower.value, follower.instance),
                (a, 3, first.instance)
            );
        })
        .await;
        assert_eq!(effects(&pool).await, 4);
    })
    .await
    .unwrap();
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn rollback_stale_revision_and_passivation_reload_committed_state(pool: PgPool) {
    timeout(WAIT, async {
        let store = Store::new(pool.clone());
        store.migrate().await.unwrap();
        let Fixture {
            bus,
            mailbox,
            host,
            mut entered,
            ..
        } = fixture(store);
        let id = Uuid::new_v4();
        let key = ActorId::new("red", id).unwrap();
        drive(host, async {
            bus.send(&add(id, 1), origin("red")).await.unwrap();
            let first = entered.recv().await.unwrap();
            bus.send(
                &Add {
                    reject: true,
                    ..add(id, 100)
                },
                origin("red"),
            )
            .await
            .unwrap();
            bus.send(&add(id, 2), origin("red")).await.unwrap();
            let rejected = entered.recv().await.unwrap();
            assert_eq!((rejected.value, rejected.instance), (101, first.instance));
            let clean = entered.recv().await.unwrap();
            assert_eq!(clean.value, 3);
            assert_ne!(clean.instance, first.instance);
            committed(&mailbox, &key, 3).await;
            assert_eq!(effects(&pool).await, 2);
            // An independent versioned update leaves the cached activation stale.
            let changed = sqlx::query(
                "UPDATE raddle_actor_states
                 SET revision=revision+1,state=jsonb_build_object('value',40)
                 WHERE alias='counter' AND tenant='red' AND actor_id=$1 AND revision=2",
            )
            .bind(id)
            .execute(&pool)
            .await
            .unwrap();
            assert_eq!(changed.rows_affected(), 1);
            bus.send(&add(id, 4), origin("red")).await.unwrap();
            let stale = entered.recv().await.unwrap();
            let fresh = entered.recv().await.unwrap();
            assert_eq!((stale.value, stale.instance), (7, clean.instance));
            assert_eq!(fresh.value, 44);
            assert_ne!(fresh.instance, stale.instance);
            committed(&mailbox, &key, 44).await;
            assert_eq!(effects(&pool).await, 3);
            mailbox.passivate(&key).await.unwrap();
            bus.send(&add(id, 5), origin("red")).await.unwrap();
            let reloaded = entered.recv().await.unwrap();
            assert_eq!(reloaded.value, 49);
            assert_ne!(reloaded.instance, fresh.instance);
        })
        .await;
        assert_eq!(effects(&pool).await, 4);
        let dead: i64 =
            sqlx::query_scalar("SELECT count(*) FROM raddle_actor_mailbox WHERE status='dead'")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(dead, 1);
    })
    .await
    .unwrap();
}

// Read the actual session lock independently of the runner's generation check.
async fn owner(pool: &PgPool) -> Option<(i32, Uuid)> {
    sqlx::query_as(
        "SELECT s.backend, s.generation FROM raddle_actor_slots s
        JOIN pg_locks l ON l.pid=s.backend AND l.locktype='advisory' AND l.granted
        AND l.classid='raddle_actor_slots'::regclass::oid AND l.objid=hashtext(s.alias)::oid
        AND l.objsubid=2 AND l.mode='ExclusiveLock' WHERE s.alias='counter'",
    )
    .fetch_optional(pool)
    .await
    .unwrap()
}

async fn stopping(handle: &HostHandle) {
    handle.shutdown();
    while handle.snapshot().services[0].state != ServiceState::Stopping {
        tokio::task::yield_now().await;
    }
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn joined_restart_recovers_the_original_once_before_its_follower(pool: PgPool) {
    timeout(WAIT, async {
        let store = Store::new(pool.clone());
        store.migrate().await.unwrap();
        let Fixture {
            bus,
            mailbox,
            host,
            mut entered,
            release,
        } = fixture(store.clone());
        let id = Uuid::new_v4();
        let original = Envelope::encode(&add(id, 2)).unwrap();
        let replay = || MessageContext::new(origin("red"), original.clone(), Utc::now());
        let handle = host.handle();
        let mut run = std::pin::pin!(host.run());
        let (first, previous) = tokio::select! {
            result = &mut run => panic!("premature exit: {result:?}"),
            first = async {
                bus.send(&Add { hold: true, ..add(id, 1) }, origin("red")).await.unwrap();
                let first = entered.recv().await.unwrap();
                bus.dispatch(replay(), true).await.unwrap();
                bus.dispatch(replay(), true).await.unwrap();
                bus.send(&add(id, 4), origin("red")).await.unwrap();
                stopping(&handle).await;
                assert!(mailbox.acquire().await.unwrap().is_none());
                (first, owner(&pool).await.unwrap())
            } => first
        };
        release.add_permits(1);
        run.await.unwrap();
        while owner(&pool).await.is_some() {
            sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(effects(&pool).await, 1);
        assert!(entered.try_recv().is_err());
        let Fixture {
            bus,
            host,
            mut entered,
            ..
        } = fixture(store);
        drive(host, async {
            let resumed = entered.recv().await.unwrap();
            let current = owner(&pool).await.unwrap();
            assert_ne!(current.0, previous.0);
            assert_ne!(current.1, previous.1);
            assert!(mailbox.acquire().await.unwrap().is_none());
            assert_eq!(resumed.value, 3);
            assert_ne!(resumed.instance, first.instance);
            let follower = entered.recv().await.unwrap();
            assert_eq!((follower.instance, follower.value), (resumed.instance, 7));
            committed(&mailbox, &ActorId::new("red", id).unwrap(), 7).await;
            bus.dispatch(replay(), true).await.unwrap();
            let conflict =
                Envelope::with_identity(original.id(), original.created_at(), &add(id, 8)).unwrap();
            assert!(matches!(
                bus.dispatch(
                    MessageContext::new(origin("red"), conflict, Utc::now()),
                    true
                )
                .await,
                Err(BusError::Storage(Error::IdentityConflict))
            ));
        })
        .await;
        let rows: Vec<(Uuid, String)> =
            sqlx::query_as("SELECT message_id,status FROM raddle_actor_mailbox ORDER BY sequence")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[1].0, original.id());
        assert!(rows.iter().all(|(_, status)| status == "completed"));
        assert_eq!(effects(&pool).await, 3);
    })
    .await
    .unwrap();
}

async fn reject_ordinary_ingress(bus: &MessageBus, envelope: &Envelope) {
    let endpoint = bus.receiving_endpoint("other", origin("red")).unwrap();
    fn rejected<T>(result: Result<T, BusError>) {
        assert!(matches!(
            result,
            Err(BusError::Invalid("actor messages require their mailbox"))
        ));
    }
    rejected(endpoint.dispatch(envelope.clone()).await);
    rejected(endpoint.dispatch_delivery(envelope.clone()).await);
    rejected(
        endpoint
            .dispatch_json_bytes(&envelope.to_vec().unwrap())
            .await,
    );
    let record = KafkaRecordCoordinates::try_new("input", 0, 1).unwrap();
    rejected(endpoint.dispatch_kafka(envelope.clone(), record).await);
    let inline = bus.bind_inline_ingress("inline", origin("red")).unwrap();
    rejected(
        inline
            .dispatch(envelope.clone(), &Cancellation::new())
            .await,
    );
    let guarded = bus
        .receiving_endpoint_with_idempotency(
            "inline",
            origin("red"),
            Some(ReceiveIdempotency::default()),
        )
        .unwrap();
    guarded.settled(envelope.id(), ReceiveSettlement::ConfirmedCompletion);
    rejected(guarded.dispatch_delivery(envelope.clone()).await);
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn registration_and_stamped_placement_are_exclusive(pool: PgPool) {
    timeout(WAIT, async {
        let store = Store::new(pool.clone());
        store.migrate().await.unwrap();
        let mut definition = ActorDefinition::<Counter>::new(store.clone(), "counter", 2).unwrap();
        definition
            .handle::<Add>(|m| m.id, |_, _, _, _| Box::pin(async { Ok(()) }))
            .unwrap();
        assert!(
            definition
                .handle::<Add>(|m| m.id, |_, _, _, _| Box::pin(async { Ok(()) }))
                .is_err()
        );
        let mut other = builder();
        other.durable("other", store.clone()).unwrap();
        other.route::<Add>("other").unwrap();
        assert!(other.build_with_actor(definition).is_err());
        let mut routes = builder();
        routes.durable("other", store.clone()).unwrap();
        let (queue, _runner) = LocalQueue::new(QueueSettings {
            mode: QueueMode::Inline,
            capacity: 1,
            parallelism: 1,
        })
        .unwrap();
        routes.local("inline", queue).unwrap();
        let Fixture {
            bus,
            mailbox,
            host,
            mut entered,
            ..
        } = configured_fixture(store, routes);
        let id = Uuid::new_v4();
        let message = add(id, 1);
        let key = ActorId::new("red", id).unwrap();
        let expected = placement("counter", &key);
        let raw = Envelope::encode(&message).unwrap();
        reject_ordinary_ingress(&bus, &raw).await;
        let stamped = raw
            .clone()
            .with_dispatch(Dispatch::resolved(Some(expected.clone()), None))
            .unwrap();
        let wrong_key = ActorId::new("red", Uuid::new_v4()).unwrap();
        let wrong_tenant = ActorId::new("blue", id).unwrap();
        assert!(mailbox.send(&wrong_key, "device", &raw).await.is_err());
        assert!(
            mailbox
                .send(&wrong_tenant, "device", &stamped)
                .await
                .is_err()
        );
        assert!(
            mailbox
                .send(&key, "device", &Envelope::encode(&Changed(1)).unwrap())
                .await
                .is_err()
        );
        for group in [
            GroupId::new("wrong"),
            placement("counter", &ActorId::new("blue", id).unwrap()),
        ] {
            assert!(
                bus.send_with_options(
                    &message,
                    origin("red"),
                    DispatchOptions {
                        group: Some(group),
                        partition_key: None
                    }
                )
                .await
                .is_err()
            );
        }
        assert!(bus.send(&add(Uuid::nil(), 1), origin("red")).await.is_err());
        let counts: (i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM raddle_jobs),
            (SELECT count(*) FROM raddle_actor_mailbox)",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(counts, (0, 0));
        mailbox.send(&key, "device", &raw).await.unwrap();
        mailbox.send(&key, "device", &stamped).await.unwrap();
        bus.dispatch(MessageContext::new(origin("red"), raw, Utc::now()), true)
            .await
            .unwrap();
        bus.send_with_options(
            &message,
            origin("red"),
            DispatchOptions {
                group: Some(expected.clone()),
                partition_key: None,
            },
        )
        .await
        .unwrap();
        let rows: Vec<Vec<u8>> = sqlx::query_scalar("SELECT envelope FROM raddle_actor_mailbox")
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(rows.len(), 2);
        for row in rows {
            let admitted = Envelope::from_slice(&row, Default::default()).unwrap();
            assert_eq!(admitted.dispatch().unwrap().group(), Some(&expected));
        }
        drive(host, async {
            let first = entered.recv().await.unwrap();
            assert_eq!((first.actor, first.value), (id, 1));
            assert_eq!(entered.recv().await.unwrap().value, 2);
            committed(&mailbox, &key, 2).await;
        })
        .await;
        assert_eq!(effects(&pool).await, 2);
    })
    .await
    .unwrap();
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn stale_slot_cannot_commit_or_consume_the_head(pool: PgPool) {
    timeout(WAIT, async {
        let store = Store::new(pool.clone());
        store.migrate().await.unwrap();
        let Fixture {
            bus,
            mailbox,
            host,
            mut entered,
            release,
        } = fixture(store.clone());
        let id = Uuid::new_v4();
        let mut run = std::pin::pin!(host.run());
        tokio::select! {
            result = &mut run => panic!("premature exit: {result:?}"),
            () = async {
                bus.send(&Add { hold: true, ..add(id, 1) }, origin("red")).await.unwrap();
                entered.recv().await.unwrap();
                let changed = sqlx::query(
                    "UPDATE raddle_actor_slots SET generation=$1 WHERE alias='counter'"
                ).bind(Uuid::new_v4()).execute(&pool).await.unwrap();
                assert_eq!(changed.rows_affected(), 1);
            } => {}
        }
        release.add_permits(1);
        assert!(run.await.is_err());
        assert_eq!(effects(&pool).await, 0);
        assert!(
            mailbox
                .find::<Counter>(&ActorId::new("red", id).unwrap())
                .await
                .unwrap()
                .is_none()
        );
        let status: String = sqlx::query_scalar("SELECT status FROM raddle_actor_mailbox")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(status, "ready");
        // The replacement must execute the same held original, without another send.
        let Fixture {
            host,
            mut entered,
            release,
            ..
        } = fixture(store);
        drive(host, async {
            let recovered = entered.recv().await.unwrap();
            assert_eq!((recovered.actor, recovered.value), (id, 1));
            release.add_permits(1);
            committed(&mailbox, &ActorId::new("red", id).unwrap(), 1).await;
        })
        .await;
        assert_eq!(effects(&pool).await, 1);
        let status: String = sqlx::query_scalar("SELECT status FROM raddle_actor_mailbox")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(status, "completed");
    })
    .await
    .unwrap();
}
