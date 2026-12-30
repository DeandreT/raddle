//! Real hosted PostgreSQL slot ownership and original-member settlement.
#![allow(clippy::unwrap_used)]

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chrono::{TimeDelta, Utc};
use raddle::RuntimeBuilder;
use raddle::grouping::{Dispatch, DispatchOptions, GroupId};
use raddle::sequencing::SlotSet;
use raddle::wire::{Envelope, WireMessage};
use raddle_batching::postgres::{BatchStore, Isolation};
use raddle_batching::{Decision, ExecutionQueue, Options, Resolution};
use raddle_host::Host;
use raddle_messaging::effects::{Effect, Effects, HandlerOutput};
use raddle_messaging::routing::{GroupingRule, MessageDeclaration, MessageRole, RoutingConfig};
use raddle_messaging::scoped::{Completion, HandleFuture, LocalOnlyFlush, ScopedHandler};
use raddle_messaging::{
    BoxFuture, BusBuilder, DurableEndpoint, JsonIngress, MessageBus, MessageContext, TrustedOrigin,
};
use raddle_postgres::grouping::{Grouping, Mode};
use raddle_postgres::{DeliveryKind, RetryPolicy, Scope, Store};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use tokio::sync::{Semaphore, mpsc};

const TIMEOUT: Duration = Duration::from_secs(8);

#[path = "durable_grouping/broker.rs"]
mod broker;
#[path = "durable_grouping/crash.rs"]
mod crash;
#[path = "durable_grouping/shared_registration.rs"]
mod shared_registration;
#[path = "durable_grouping/tenant_batches.rs"]
mod tenant_batches;

#[derive(Serialize, Deserialize)]
struct Individual {
    id: i32,
    group: String,
}
impl WireMessage for Individual {
    const NAME: &'static str = "test.grouped-individual";
    const VERSION: u32 = 1;
}

#[derive(Serialize, Deserialize)]
struct Item {
    id: i32,
    group: String,
    coalesce: String,
}
impl WireMessage for Item {
    const NAME: &'static str = "test.grouped-batch";
    const VERSION: u32 = 1;
}

struct IndividualHandler {
    committed: mpsc::Sender<i32>,
    release_first_cleanup: Arc<Semaphore>,
    emit_child: bool,
}

impl ScopedHandler<Individual> for IndividualHandler {
    type Resources = i32;
    type Reply = ();
    type Error = sqlx::Error;

    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> BoxFuture<'a, Result<Self::Resources, Self::Error>> {
        Box::pin(async move { Ok(context.envelope().decode::<Individual>().unwrap().id) })
    }

    fn handle<'a>(
        &'a self,
        message: &'a Individual,
        _: &'a mut Self::Resources,
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> HandleFuture<'a, (), i32, Self::Error> {
        Box::pin(async move {
            sqlx::query("INSERT INTO business(id) VALUES ($1)")
                .bind(message.id)
                .execute(scope.connection())
                .await?;
            let effects = if self.emit_child {
                let child = Item {
                    id: message.id,
                    group: "child-group".into(),
                    coalesce: "a".into(),
                };
                let intents = context
                    .returned_grouped(&child, Default::default(), true)
                    .unwrap();
                Effects::returned(
                    intents
                        .into_iter()
                        .map(Effect::prepared)
                        .collect::<Vec<_>>(),
                )
                .unwrap()
            } else {
                Effects::default()
            };
            Ok(HandlerOutput { reply: (), effects })
        })
    }

    fn finally<'a>(
        &'a self,
        completion: Completion,
        id: &'a mut i32,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async move {
            if completion == Completion::Committed {
                self.committed.send(*id).await.unwrap();
                if *id == 1 {
                    self.release_first_cleanup.acquire().await.unwrap().forget();
                }
            }
            Ok(())
        })
    }
}

fn origin() -> TrustedOrigin {
    TrustedOrigin::authenticated("trusted", "fixture", None).unwrap()
}

async fn ingress(bus: &MessageBus, envelope: &Envelope) {
    bus.receive(
        &JsonIngress::new(Default::default()),
        &envelope.to_vec().unwrap(),
        origin(),
        Utc::now(),
        true,
    )
    .await
    .unwrap();
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn hosted_individuals_and_original_batches_share_one_postgres_slot(pool: PgPool) {
    mixed(pool, None).await;
}

async fn individual(bus: &MessageBus, broker: &mut Option<broker::Input>, message: Individual) {
    if let Some(input) = broker {
        input
            .deliver(bus, &Envelope::encode(&message).unwrap(), "individual")
            .await;
    } else {
        bus.send(&message, origin()).await.unwrap();
    }
}

async fn mixed(pool: PgPool, mut broker: Option<broker::Input>) {
    Store::new(pool.clone()).migrate().await.unwrap();
    sqlx::query("CREATE TABLE business(id integer PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    // Distinct pools/configuration handles model independent owners.
    let second_pool = PgPool::connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let batch = BatchStore::new(second_pool);
    let groups = Grouping::new("orders", 3, Mode::Batch).unwrap();
    let (committed, mut direct_results) = mpsc::channel(8);
    let first_cleanup = Arc::new(Semaphore::new(0));
    let mut direct =
        DurableEndpoint::new(store.clone(), "individual", 3, RetryPolicy::default()).unwrap();
    direct.partitioned("orders", 3).unwrap();
    direct
        .handle::<Individual, _>(
            Arc::new(IndividualHandler {
                committed,
                release_first_cleanup: Arc::clone(&first_cleanup),
                emit_child: false,
            }),
            Arc::new(LocalOnlyFlush),
        )
        .unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.partitioned_durable(&direct).unwrap();
    builder
        .partitioned_batch::<Item>("batch", store.clone(), groups.clone())
        .unwrap();
    builder.route::<Individual>("individual").unwrap();
    builder.route::<Item>("batch").unwrap();
    let mut routing = RoutingConfig::default();
    routing
        .declare(MessageDeclaration::of::<Item>(MessageRole::Handled).unwrap())
        .unwrap();
    routing
        .declare(MessageDeclaration::of::<Individual>(MessageRole::Handled).unwrap())
        .unwrap();
    routing
        .grouping()
        .rule(GroupingRule::properties(vec!["group".into()]).unwrap())
        .unwrap();
    let bus = builder.build_routed(routing).unwrap();

    let hot = "a\0logical group".repeat(16);
    let slots = SlotSet::new("orders", 3).unwrap();
    let slot = |group: &str| slots.slot("trusted", Some(&GroupId::new(group)), uuid::Uuid::nil());
    let cold = (0..64)
        .map(|id| format!("cold-{id}"))
        .find(|group| slot(group) != slot(&hot))
        .unwrap();
    individual(
        &bus,
        &mut broker,
        Individual {
            id: 1,
            group: hot.clone(),
        },
    )
    .await;
    let mut host = Host::new(TIMEOUT).unwrap();
    direct.attach(&mut host, Duration::from_millis(10)).unwrap();
    let shutdown = host.handle();
    let host = tokio::spawn(host.run());
    assert_eq!(
        tokio::time::timeout(TIMEOUT, direct_results.recv())
            .await
            .unwrap(),
        Some(1)
    );
    // A later arrival on the same host must not wait for the hot slot's
    // committed-but-not-yet-joined cleanup to finish.
    individual(
        &bus,
        &mut broker,
        Individual {
            id: 7,
            group: cold.clone(),
        },
    )
    .await;
    assert_eq!(
        tokio::time::timeout(TIMEOUT, direct_results.recv())
            .await
            .unwrap(),
        Some(7)
    );

    let options = Options::new(3, Duration::from_millis(20), 8).unwrap();
    for (id, coalesce) in [(2, "a"), (3, "b"), (4, "a")] {
        let root = Envelope::encode(&Item {
            id,
            group: hot.clone(),
            coalesce: coalesce.into(),
        })
        .unwrap();
        for _ in 0..2 {
            if let Some(input) = &mut broker {
                input.deliver(&bus, &root, "batch").await;
            } else {
                ingress(&bus, &root).await;
            }
        }
    }
    let batch_id = batch
        .assemble_grouped("batch", &groups, options, Utc::now(), |envelope| {
            Ok(Some(envelope.decode::<Item>().unwrap().coalesce))
        })
        .await
        .unwrap()
        .unwrap();
    assert!(
        batch
            .claim_grouped("batch", &groups, Utc::now(), TIMEOUT)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        batch
            .claim(
                &ExecutionQueue::Independent("batch".into()),
                Utc::now(),
                TIMEOUT
            )
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .claim(DeliveryKind::Local, 32, TIMEOUT, Utc::now())
            .await
            .unwrap()
            .is_empty()
    );
    let original_attempts = || {
        sqlx::query_scalar::<_, i32>(
            "SELECT attempts FROM raddle_jobs WHERE destination='batch' ORDER BY sequence",
        )
        .fetch_all(&pool)
    };
    assert_eq!(original_attempts().await.unwrap(), [0, 0, 0]);
    first_cleanup.add_permits(1);

    // Wait for the host poll to join cleanup and release its actual database slot.
    let ready = tokio::time::timeout(TIMEOUT, async {
        loop {
            if let Some(reservation) = store
                .try_grouping_slot(&groups, slot(&hot) as i16)
                .await
                .unwrap()
            {
                break reservation;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(ready);
    let release_batch = Arc::new(Semaphore::new(0));
    let (batch_entered, mut batch_results) = mpsc::channel(1);
    let task = {
        let groups = groups.clone();
        let batch = batch.clone();
        let hot = hot.clone();
        let release_batch = Arc::clone(&release_batch);
        tokio::spawn(async move {
            // A dropped standalone PostgreSQL session may take a scheduler turn
            // to release its advisory lock on the server.
            tokio::time::timeout(TIMEOUT, async {
                loop {
                    let report = batch
                        .run_grouped_once::<Infallible, _, _>(
                            "batch",
                            &groups,
                            Utc::now(),
                            TIMEOUT,
                            TIMEOUT,
                            Utc::now(),
                            Isolation::Disabled,
                            |view, scope| {
                                let release = Arc::clone(&release_batch);
                                let entered = batch_entered.clone();
                                let hot = hot.clone();
                                Box::pin(async move {
                                    assert_eq!(view.key().group(), Some(hot.as_str()));
                                    let originals: Vec<_> = view
                                        .originals()
                                        .iter()
                                        .map(|m| m.value.decode::<Item>().unwrap().id)
                                        .collect();
                                    let inputs = view.input();
                                    assert_eq!(originals, [2, 3, 4]);
                                    assert_eq!(
                                        inputs
                                            .iter()
                                            .map(|m| m.value.decode::<Item>().unwrap().id)
                                            .collect::<Vec<_>>(),
                                        [3, 4]
                                    );
                                    entered.send(()).await.unwrap();
                                    release.acquire().await.unwrap().forget();
                                    sqlx::query("INSERT INTO business(id) VALUES (4)")
                                        .execute(scope.connection())
                                        .await
                                        .unwrap();
                                    Ok(Resolution::named(
                                        view.originals(),
                                        [(inputs[1].context.delivery_id, Decision::Commit)],
                                    )
                                    .unwrap())
                                })
                            },
                            |_| false,
                        )
                        .await
                        .unwrap();
                    if report.claimed {
                        break report;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap()
        })
    };
    tokio::time::timeout(TIMEOUT, batch_results.recv())
        .await
        .unwrap()
        .unwrap();
    individual(&bus, &mut broker, Individual { id: 5, group: hot }).await;
    individual(&bus, &mut broker, Individual { id: 6, group: cold }).await;
    assert_eq!(
        tokio::time::timeout(TIMEOUT, direct_results.recv())
            .await
            .unwrap(),
        Some(6)
    );
    let stalled: (String, i32, i64, bool) = sqlx::query_as(
        "SELECT status,attempts,generation,lease_until IS NULL FROM raddle_jobs WHERE \
         destination='individual' ORDER BY sequence OFFSET 2 LIMIT 1",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(stalled, ("ready".into(), 0, 0, true));
    release_batch.add_permits(1);
    let report = task.await.unwrap();
    assert_eq!(report.settlements[0].committed.len(), 2);
    assert_eq!(
        tokio::time::timeout(TIMEOUT, direct_results.recv())
            .await
            .unwrap(),
        Some(5)
    );

    let report = batch
        .run_grouped_once::<Infallible, _, _>(
            "batch",
            &groups,
            Utc::now(),
            TIMEOUT,
            TIMEOUT,
            Utc::now(),
            Isolation::Disabled,
            |view, scope| {
                Box::pin(async move {
                    assert_eq!(view.originals().len(), 1);
                    assert_eq!(view.originals()[0].value.decode::<Item>().unwrap().id, 3);
                    sqlx::query("INSERT INTO business(id) VALUES (3)")
                        .execute(scope.connection())
                        .await
                        .unwrap();
                    Ok(Resolution::committed(view.originals()))
                })
            },
            |_| false,
        )
        .await
        .unwrap();
    assert_eq!(report.settlements[0].committed.len(), 1);
    assert_eq!(original_attempts().await.unwrap(), [1, 2, 1]);
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT status FROM raddle_batches WHERE id=$1")
            .bind(batch_id)
            .fetch_one(&pool)
            .await
            .unwrap(),
        "completed",
    );
    shutdown.shutdown();
    host.await.unwrap().unwrap();
    if let Some(input) = broker {
        input.finish().await;
    }
}

#[tokio::test]
async fn prepared_partition_keys_use_child_then_null_only_parent_fallback() {
    let pool = PgPoolOptions::new().connect_lazy_with(sqlx::postgres::PgConnectOptions::new());
    pool.close().await;
    let store = Store::new(pool);
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    let (tx, mut rx) = mpsc::channel(2);
    for name in ["batch", "audit"] {
        builder
            .partitioned_batch::<Item>(
                name,
                store.clone(),
                Grouping::new("orders", 2, Mode::Batch).unwrap(),
            )
            .unwrap();
        builder.route::<Item>(name).unwrap();
    }
    builder
        .message_header_rule::<Item>(move |envelope| {
            tx.try_send(envelope.clone()).unwrap();
            Ok(Default::default())
        })
        .unwrap();
    let mut routing = RoutingConfig::default();
    routing
        .declare(MessageDeclaration::of::<Item>(MessageRole::Handled).unwrap())
        .unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    routing
        .grouping()
        .rule(GroupingRule::inferred::<Item>(move |item| {
            seen.fetch_add(1, Ordering::SeqCst);
            (item.group != "absent").then(|| GroupId::new(&item.group))
        }))
        .unwrap();
    routing.grouping().propagate_group_to_partition_key();
    let legacy = builder.clone().build_routed(routing.clone()).unwrap();
    routing.grouping().promote_group_to_partition_key();
    let bus = builder.build_routed(routing).unwrap();
    let parent = Envelope::encode(&Individual {
        id: 2,
        group: "unused".into(),
    })
    .unwrap();
    let mut child = Item {
        id: 3,
        group: String::new(),
        coalesce: "a".into(),
    };
    for (index, (group, key, parent_key, parent_group, expected)) in [
        (
            "child",
            Some("explicit"),
            Some("parent"),
            "origin",
            Some("explicit"),
        ),
        ("child", Some(""), Some("parent"), "origin", Some("child")),
        ("child", None, Some("parent"), "origin", Some("child")),
        ("", None, Some("parent"), "origin", Some("parent")),
        ("absent", Some(""), None, "origin", Some("origin")),
        ("absent", None, Some(""), "origin", None),
        ("", Some(""), Some(""), "origin", Some("")),
        ("", None, None, "", None),
    ]
    .into_iter()
    .enumerate()
    {
        let envelope = parent
            .clone()
            .with_dispatch(Dispatch::resolved(
                Some(GroupId::new(parent_group)),
                parent_key.map(str::to_owned),
            ))
            .unwrap();
        let context = MessageContext::new(origin(), envelope, Utc::now());
        child.group = group.into();
        let options = DispatchOptions {
            group: None,
            partition_key: key.map(str::to_owned),
        };
        let children = bus
            .grouped_intents(&child, &context, options, true)
            .unwrap();
        assert_eq!(children.len(), 2);
        assert_eq!(calls.load(Ordering::SeqCst), index + 1);
        let first = rx.try_recv().unwrap();
        let second = rx.try_recv().unwrap();
        assert_eq!(first.id(), second.id());
        assert_eq!(first.causation_id(), Some(parent.id()));
        assert_eq!(first.dispatch(), second.dispatch());
        let dispatch = first.dispatch().unwrap();
        assert!(dispatch.is_resolved());
        assert_eq!(
            dispatch.group().map(GroupId::as_str),
            (group != "absent").then_some(group)
        );
        assert_eq!(dispatch.partition_key(), expected);
    }
    let parent_with_key = parent
        .clone()
        .with_dispatch(Dispatch::resolved(
            Some(GroupId::new("origin")),
            Some("parent".into()),
        ))
        .unwrap();
    let context = MessageContext::new(origin(), parent_with_key, Utc::now());
    child.group = "child".into();
    for (key, expected) in [(None, "origin"), (Some(""), "")] {
        let options = DispatchOptions {
            group: None,
            partition_key: key.map(str::to_owned),
        };
        let children = legacy
            .grouped_intents(&child, &context, options, true)
            .unwrap();
        assert_eq!(children.len(), 2);
        for _ in 0..2 {
            let envelope = rx.try_recv().unwrap();
            assert_eq!(envelope.dispatch().unwrap().partition_key(), Some(expected));
        }
    }
    let protected = Envelope::from_parts(
        parent.metadata(),
        serde_json::json!({"format":"raddle-aes-test"}),
        Default::default(),
    )
    .unwrap();
    let context = MessageContext::new(origin(), protected, Utc::now());
    let before = calls.load(Ordering::SeqCst);
    assert!(
        bus.grouped_intents(&child, &context, Default::default(), true)
            .is_err()
    );
    assert_eq!(calls.load(Ordering::SeqCst), before);
    assert!(rx.try_recv().is_err());
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn atomic_grouped_children_propagate_the_parent_key_once(pool: PgPool) {
    atomic_grouped_children(pool, false).await;
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn atomic_grouped_children_promote_the_child_group_once(pool: PgPool) {
    atomic_grouped_children(pool, true).await;
}

async fn atomic_grouped_children(pool: PgPool, promote: bool) {
    Store::new(pool.clone()).migrate().await.unwrap();
    sqlx::query("CREATE TABLE business(id integer PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    let grouped = Grouping::new("orders", 2, Mode::Batch).unwrap();
    let (committed, mut results) = mpsc::channel(2);
    let mut endpoint =
        DurableEndpoint::new(store.clone(), "individual", 2, RetryPolicy::default()).unwrap();
    endpoint.partitioned("orders", 2).unwrap();
    endpoint
        .handle::<Individual, _>(
            Arc::new(IndividualHandler {
                committed,
                release_first_cleanup: Arc::new(Semaphore::new(1)),
                emit_child: true,
            }),
            Arc::new(LocalOnlyFlush),
        )
        .unwrap();
    let callback_count = Arc::new(AtomicUsize::new(0));
    let build_bus = |value: &'static str, change_routes: bool| {
        let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
        builder.partitioned_durable(&endpoint).unwrap();
        builder
            .partitioned_batch::<Item>("batch", store.clone(), grouped.clone())
            .unwrap();
        builder.route::<Individual>("individual").unwrap();
        builder.route::<Item>("batch").unwrap();
        if change_routes {
            builder
                .partitioned_batch::<Individual>("replacement", store.clone(), grouped.clone())
                .unwrap();
            builder.route::<Individual>("replacement").unwrap();
        }
        let mut routing = RoutingConfig::default();
        routing
            .declare(MessageDeclaration::of::<Item>(MessageRole::Handled).unwrap())
            .unwrap();
        routing
            .declare(MessageDeclaration::of::<Individual>(MessageRole::Handled).unwrap())
            .unwrap();
        let calls = callback_count.clone();
        routing
            .grouping()
            .rule(GroupingRule::typed::<Individual>(move |_| {
                calls.fetch_add(1, Ordering::SeqCst);
                raddle_messaging::routing::RuleMatch::Matched(GroupId::new(value))
            }))
            .unwrap();
        routing
            .grouping()
            .rule(GroupingRule::properties(vec!["group".into()]).unwrap())
            .unwrap();
        if promote {
            routing.grouping().promote_group_to_partition_key();
        } else {
            routing.grouping().propagate_group_to_partition_key();
        }
        builder.build_routed(routing).unwrap()
    };
    let bus = build_bus("", false);
    let other_rules = build_bus("reconfigured", false);
    let other_routes = build_bus("", true);
    endpoint.message_bus(bus.clone());
    let original = Envelope::encode(&Individual {
        id: 2,
        group: "unused".into(),
    })
    .unwrap();
    ingress(&bus, &original).await;
    ingress(&other_rules, &original).await;
    assert!(matches!(
        other_routes
            .receive(
                &JsonIngress::new(Default::default()),
                &original.to_vec().unwrap(),
                origin(),
                Utc::now(),
                true
            )
            .await,
        Err(raddle_messaging::IngressError::Admission(
            raddle_messaging::BusError::Storage(raddle_postgres::Error::IdentityConflict)
        ))
    ));
    assert_eq!(callback_count.load(Ordering::SeqCst), 1);
    assert_eq!(endpoint.run_once().await.unwrap(), 1);
    assert_eq!(results.recv().await, Some(2));
    assert_eq!(endpoint.run_once().await.unwrap(), 0);
    let (envelope, db_key): (Vec<u8>, Option<String>) =
        sqlx::query_as("SELECT envelope,partition_key FROM raddle_jobs WHERE destination='batch'")
            .fetch_one(&pool)
            .await
            .unwrap();
    let child = Envelope::from_slice(&envelope, Default::default()).unwrap();
    assert_eq!(child.causation_id(), Some(original.id()));
    assert_eq!(
        child.dispatch().unwrap().group().unwrap().as_str(),
        "child-group"
    );
    assert_eq!(
        child.dispatch().unwrap().partition_key(),
        Some(if promote { "child-group" } else { "" })
    );
    assert!(db_key.is_none());
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn changed_grouped_root_plan_does_not_commit_a_sibling_in_another_store(pool: PgPool) {
    Store::new(pool.clone()).migrate().await.unwrap();
    // Distinct schemas at the same server are distinct custody authorities.
    sqlx::query("CREATE SCHEMA alternate_custody")
        .execute(&pool)
        .await
        .unwrap();
    let alternate = PgPoolOptions::new()
        .after_connect(|connection, _| {
            Box::pin(async move {
                sqlx::query("SET search_path = alternate_custody")
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let primary_pool = PgPool::connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let primary = Store::new(primary_pool.clone());
    let other = Store::new(alternate.clone());
    other.migrate().await.unwrap();
    let group = Grouping::new("orders", 1, Mode::Batch).unwrap();
    let make_bus = |other_route| {
        let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
        builder
            .partitioned_batch::<Item>("original", primary.clone(), group.clone())
            .unwrap();
        match other_route {
            Some(true) => {
                builder
                    .partitioned_batch::<Item>("replacement", other.clone(), group.clone())
                    .unwrap();
                builder.route::<Item>("replacement").unwrap();
            }
            Some(false) => {
                builder.durable("replacement", other.clone()).unwrap();
                builder.route::<Item>("replacement").unwrap();
            }
            None => {}
        }
        builder.route::<Item>("original").unwrap();
        builder.build()
    };
    let root = Envelope::encode(&Item {
        id: 1,
        group: "hot".into(),
        coalesce: "a".into(),
    })
    .unwrap();
    let old = make_bus(None);
    ingress(&old, &root).await;
    ingress(&old, &root).await;
    let receive = |bus: MessageBus| {
        let bytes = root.to_vec().unwrap();
        async move {
            bus.receive(
                &JsonIngress::new(Default::default()),
                &bytes,
                origin(),
                Utc::now(),
                true,
            )
            .await
        }
    };
    assert!(matches!(
        receive(make_bus(Some(true))).await,
        Err(raddle_messaging::IngressError::Admission(
            raddle_messaging::BusError::Invalid(
                "a grouped publication must share one PostgreSQL receipt store",
            )
        ))
    ));
    assert!(matches!(
        receive(make_bus(Some(false))).await,
        Err(raddle_messaging::IngressError::Admission(
            raddle_messaging::BusError::Storage(raddle_postgres::Error::IdentityConflict,)
        ))
    ));
    primary_pool.close().await;
    assert!(matches!(
        receive(make_bus(Some(false))).await,
        Err(raddle_messaging::IngressError::Admission(
            raddle_messaging::BusError::Storage(raddle_postgres::Error::Database(
                sqlx::Error::PoolClosed,
            ))
        ))
    ));
    let restored = PgPool::connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let restored_store = Store::new(restored.clone());
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder
        .partitioned_batch::<Item>("original", restored_store, group.clone())
        .unwrap();
    builder.route::<Item>("original").unwrap();
    ingress(&builder.build(), &root).await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs")
            .fetch_one(&alternate)
            .await
            .unwrap(),
        0
    );
    alternate.close().await;
    restored.close().await;
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn grouped_batch_claim_takeover_and_execution_ignore_skewed_caller_clock(pool: PgPool) {
    Store::new(pool.clone()).migrate().await.unwrap();
    let store = Store::new(pool.clone());
    let batch = BatchStore::new(pool.clone());
    let grouping = Grouping::new("orders", 1, Mode::Batch).unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder
        .partitioned_batch::<Item>("batch", store, grouping.clone())
        .unwrap();
    builder.route::<Item>("batch").unwrap();
    builder
        .build()
        .send(
            &Item {
                id: 1,
                group: "value".into(),
                coalesce: "a".into(),
            },
            origin(),
        )
        .await
        .unwrap();
    let earlier = Utc::now() - TimeDelta::days(7);
    let later = Utc::now() + TimeDelta::days(7);
    sqlx::query("UPDATE raddle_jobs SET expires_at=clock_timestamp()+interval '1 day'")
        .execute(&pool)
        .await
        .unwrap();
    let batch_id = batch
        .assemble_grouped(
            "batch",
            &grouping,
            Options::new(1, Duration::from_millis(10), 1).unwrap(),
            later,
            |_| Ok(None),
        )
        .await
        .unwrap()
        .unwrap();
    let assembled: (String, i32) = sqlx::query_as("SELECT status,attempts FROM raddle_jobs")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(assembled, ("active".into(), 0));
    let claim = batch
        .claim_grouped("batch", &grouping, earlier, TIMEOUT)
        .await
        .unwrap()
        .unwrap();
    let execution = batch.execution(&claim, later, TIMEOUT).await.unwrap();
    execution.rollback().await.unwrap();
    // No advisory reservation for an absent group, so the row clock alone
    // determines whether a future-dated competing poll may steal its lease.
    assert!(
        batch
            .claim_grouped("batch", &grouping, later, TIMEOUT)
            .await
            .unwrap()
            .is_none()
    );
    sqlx::query(
        "UPDATE raddle_batches SET lease_until=clock_timestamp()-interval '1 minute' WHERE id=$1",
    )
    .bind(batch_id)
    .execute(&pool)
    .await
    .unwrap();
    assert!(matches!(
        batch.execution(&claim, earlier, TIMEOUT).await,
        Err(raddle_batching::postgres::Error::Stale)
    ));
    let successor = batch
        .claim_grouped("batch", &grouping, earlier, TIMEOUT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(successor.id(), batch_id);
    assert_eq!(successor.attempts(), 2);

    let expired = Envelope::encode(&Item {
        id: 2,
        group: "expired".into(),
        coalesce: "b".into(),
    })
    .unwrap()
    .with_dispatch(raddle::grouping::Dispatch::resolved(
        Some(GroupId::new("expired")),
        None,
    ))
    .unwrap();
    let expiry_id = expired.id();
    let store = Store::new(pool.clone());
    let mut scope = store.begin().await.unwrap();
    let mut delivery = raddle_postgres::Delivery::new(DeliveryKind::Local, "batch", earlier);
    delivery.expires_at = Some(earlier + TimeDelta::days(1));
    scope
        .stage_grouped(
            "fixture",
            &expired,
            &[],
            grouping
                .prepare("trusted", &expired, &delivery, false)
                .unwrap(),
        )
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    assert!(
        batch
            .assemble_grouped(
                "batch",
                &grouping,
                Options::new(1, Duration::from_millis(10), 1).unwrap(),
                earlier,
                |_| panic!("expired original was exposed to preparation"),
            )
            .await
            .unwrap()
            .is_none()
    );
    let expired: (String, i32, String) =
        sqlx::query_as("SELECT status,attempts,last_error FROM raddle_jobs WHERE message_id=$1")
            .bind(expiry_id)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(expired, ("dead".into(), 0, "expired".into()));
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn grouped_policy_attempt_begins_only_after_its_slot_is_free(pool: PgPool) {
    Store::new(pool.clone()).migrate().await.unwrap();
    sqlx::query("CREATE TABLE business(id integer PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    let (committed, mut results) = mpsc::channel(1);
    let mut endpoint =
        DurableEndpoint::new(store.clone(), "policy", 2, RetryPolicy::default()).unwrap();
    endpoint
        .policies(raddle_messaging::EndpointPolicies::new(
            raddle_policies::PolicySet::default(),
        ))
        .unwrap();
    endpoint.partitioned("orders", 1).unwrap();
    endpoint
        .handle_policy::<Individual, _>(
            Arc::new(IndividualHandler {
                committed,
                release_first_cleanup: Arc::new(Semaphore::new(1)),
                emit_child: false,
            }),
            Arc::new(LocalOnlyFlush),
            raddle_policies::ReplaySafety::Transactional,
        )
        .unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.partitioned_durable(&endpoint).unwrap();
    builder.route::<Individual>("policy").unwrap();
    let bus = builder.build();
    bus.send(
        &Individual {
            id: 2,
            group: "a".into(),
        },
        origin(),
    )
    .await
    .unwrap();
    let policy = Grouping::new("orders", 1, Mode::Policy).unwrap();
    let slot = store.try_grouping_slot(&policy, 0).await.unwrap().unwrap();
    assert_eq!(endpoint.run_once().await.unwrap(), 0);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_policy_attempts")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    drop(slot);
    tokio::time::timeout(TIMEOUT, async {
        while endpoint.run_once().await.unwrap() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(results.recv().await, Some(2));
    assert_eq!(sqlx::query_as::<_, (String, i32, i64)>(
        "SELECT j.status,j.attempts,p.handling FROM raddle_jobs j JOIN raddle_policy_attempts p ON p.job_id=j.id",
    ).fetch_one(&pool).await.unwrap(), ("completed".into(), 1, 1));
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn grouped_batch_cancellation_and_uncertain_commit_keep_original_custody(pool: PgPool) {
    Store::new(pool.clone()).migrate().await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE business(id integer PRIMARY KEY);
         CREATE FUNCTION deferred_fault() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RAISE EXCEPTION 'test ambiguous outcome' USING ERRCODE='40003'; END $$;
         CREATE CONSTRAINT TRIGGER deferred_fault AFTER INSERT ON business
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION deferred_fault();",
    )
    .execute(&pool)
    .await
    .unwrap();
    let batches = BatchStore::new(pool.clone());
    let store = Store::new(pool.clone());
    let grouping = Grouping::new("orders", 1, Mode::Batch).unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder
        .partitioned_batch::<Item>("batch", store, grouping.clone())
        .unwrap();
    builder.route::<Item>("batch").unwrap();
    let bus = builder.build();
    for id in [1, 2] {
        bus.send_with_options(
            &Item {
                id,
                group: "".into(),
                coalesce: id.to_string(),
            },
            origin(),
            raddle::grouping::DispatchOptions {
                group: Some(GroupId::new("")),
                partition_key: None,
            },
        )
        .await
        .unwrap();
    }
    let batch_id = batches
        .assemble_grouped(
            "batch",
            &grouping,
            Options::new(2, Duration::from_millis(10), 2).unwrap(),
            Utc::now(),
            |_| Ok(None),
        )
        .await
        .unwrap()
        .unwrap();
    let lease = Duration::from_millis(200);
    let now = Utc::now();
    let (entered, mut starts) = mpsc::channel(1);
    {
        let run = batches.run_grouped_once::<Infallible, _, _>(
            "batch",
            &grouping,
            now,
            lease,
            TIMEOUT,
            now,
            Isolation::Disabled,
            |_, scope| {
                let entered = entered.clone();
                Box::pin(async move {
                    sqlx::query("INSERT INTO business VALUES(1)")
                        .execute(scope.connection())
                        .await
                        .unwrap();
                    entered.send(()).await.unwrap();
                    std::future::pending().await
                })
            },
            |_| false,
        );
        tokio::pin!(run);
        tokio::select! {
            _ = starts.recv() => {}
            result = &mut run => panic!("batch completed instead of waiting for cancellation: {result:?}"),
            _ = tokio::time::sleep(TIMEOUT) => panic!("batch did not start"),
        }
    }
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM business")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    tokio::time::sleep(lease).await;
    let result = batches
        .run_grouped_once::<Infallible, _, _>(
            "batch",
            &grouping,
            Utc::now(),
            lease,
            TIMEOUT,
            Utc::now(),
            Isolation::Disabled,
            |view, scope| {
                Box::pin(async move {
                    sqlx::query("INSERT INTO business VALUES(2)")
                        .execute(scope.connection())
                        .await
                        .unwrap();
                    Ok(Resolution::committed(view.originals()))
                })
            },
            |_| false,
        )
        .await;
    assert!(
        matches!(
            result,
            Err(raddle_batching::postgres::Error::CommitUncertain(_))
        ),
        "{result:?}"
    );
    tokio::time::sleep(lease).await;
    assert!(
        batches
            .claim_grouped("batch", &grouping, Utc::now(), TIMEOUT)
            .await
            .unwrap()
            .is_none()
    );
    let original_states = || {
        sqlx::query_as::<_, (String, i32)>(
            "SELECT status,attempts FROM raddle_jobs ORDER BY sequence",
        )
        .fetch_all(&pool)
    };
    assert_eq!(
        original_states().await.unwrap(),
        [("active".into(), 2), ("active".into(), 2)]
    );
    assert!(
        batches
            .reconcile_grouped_commit("trusted", batch_id, "fixture", "verified data rollback")
            .await
            .unwrap()
    );
    sqlx::query("DROP TRIGGER deferred_fault ON business")
        .execute(&pool)
        .await
        .unwrap();
    let report = batches
        .run_grouped_once::<Infallible, _, _>(
            "batch",
            &grouping,
            Utc::now(),
            TIMEOUT,
            TIMEOUT,
            Utc::now(),
            Isolation::Disabled,
            |view, scope| {
                Box::pin(async move {
                    sqlx::query("INSERT INTO business VALUES(3)")
                        .execute(scope.connection())
                        .await
                        .unwrap();
                    Ok(Resolution::committed(view.originals()))
                })
            },
            |_| false,
        )
        .await
        .unwrap();
    assert_eq!(report.settlements[0].committed.len(), 2);
    assert_eq!(
        original_states().await.unwrap(),
        [("completed".into(), 3), ("completed".into(), 3)]
    );
}
