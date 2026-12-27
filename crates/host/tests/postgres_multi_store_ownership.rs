//! Configured Host composition for independent store and tenant custody.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::Utc;
use raddle::{
    SubscriptionName,
    wire::{Codecs, Envelope, WireMessage},
};
use raddle_host::{Application, ApplicationBuilder, RestartPolicy, ServiceFailure};
use raddle_postgres::{
    Delivery, DeliveryKind, JobStatus, RetryPolicy, Store, Worker,
    cluster::{AgentSpec, Cluster, ClusterOptions},
    tenancy::Registry,
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::sync::mpsc;
use uuid::Uuid;

const ENDPOINT: &str = "orders-listener";
const WAIT: Duration = Duration::from_secs(15);

#[derive(Serialize, Deserialize)]
struct Order(i32);
impl WireMessage for Order {
    const NAME: &'static str = "test.multi-store.custody";
    const VERSION: u32 = 1;
}

struct Binding {
    tenant: &'static str,
    store: Store,
    cluster: Cluster,
    pool: PgPool,
}

#[derive(Clone, Copy)]
struct Sample {
    member: &'static str,
    tenant: &'static str,
    completed: Option<i64>,
}

async fn database(master: &PgPool) -> PgPool {
    let name = format!("host_store_{}", Uuid::new_v4().simple());
    sqlx::query(&format!("CREATE DATABASE \"{name}\""))
        .execute(master)
        .await
        .unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(8)
        .connect_with(master.connect_options().as_ref().clone().database(&name))
        .await
        .unwrap();
    Store::new(pool.clone()).migrate().await.unwrap();
    pool
}

async fn stage(binding: &Binding, tenant: &str, value: i32) -> Uuid {
    let now = Utc::now();
    let mut scope = binding.store.begin().await.unwrap();
    let jobs = scope
        .stage(
            "fixture",
            tenant,
            &Envelope::encode(&Order(value)).unwrap(),
            &[Delivery::new(DeliveryKind::ExclusiveInbox, ENDPOINT, now)],
        )
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
    jobs[0]
}

async fn configured_host(
    bindings: &[Binding],
    member: &'static str,
    samples: mpsc::UnboundedSender<Sample>,
) -> Application {
    let mut services = Vec::new();
    for binding in bindings {
        let node = binding
            .cluster
            .register(member, &["receiver"])
            .await
            .unwrap();
        services.push((
            binding.tenant,
            binding.store.clone(),
            binding.cluster.clone(),
            node,
        ));
    }
    ApplicationBuilder::new(WAIT)
        .unwrap()
        .build(move |application| {
            for (tenant, store, cluster, node) in services {
                let samples = samples.clone();
                application.host.cluster_service(
                    tenant,
                    RestartPolicy::NEVER,
                    move |mut context| {
                        let (store, cluster, node, samples) = (
                            store.clone(),
                            cluster.clone(),
                            node.clone(),
                            samples.clone(),
                        );
                        async move {
                            let mut worker = Worker::new(store.clone(), RetryPolicy::default());
                            worker
                                .handle(ENDPOINT, Codecs::default(), move |order: Order, scope| {
                                    Box::pin(async move {
                                        sqlx::query("INSERT INTO owned_effect VALUES ($1,$2)")
                                            .bind(order.0)
                                            .bind(member)
                                            .execute(scope.connection())
                                            .await
                                            .unwrap();
                                        Ok(())
                                    })
                                })
                                .unwrap();
                            let mut listener = worker
                                .into_exclusive_inbox(tenant, ENDPOINT)
                                .unwrap()
                                .coordinated(cluster.clone(), node.clone())
                                .unwrap();
                            let mut previous = None;
                            while !*context.shutdown().borrow() {
                                let active = listener
                                    .poll(8)
                                    .await
                                    .map_err(|_| ServiceFailure::Transient)?;
                                context.set_ready(active);
                                let completed = if active {
                                    Some(
                                        store
                                            .statistics(tenant)
                                            .await
                                            .map_err(|_| ServiceFailure::Transient)?
                                            .completed,
                                    )
                                } else {
                                    None
                                };
                                if previous != Some(completed) {
                                    samples
                                        .send(Sample {
                                            member,
                                            tenant,
                                            completed,
                                        })
                                        .unwrap();
                                    previous = Some(completed);
                                }
                                tokio::select! {
                                    biased;
                                    () = context.cancelled() => break,
                                    () = tokio::time::sleep(Duration::from_millis(30)) => {}
                                }
                            }
                            listener.deactivate().await.unwrap();
                            cluster.leave(&node).await.unwrap();
                            Ok(())
                        }
                    },
                )?;
            }
            Ok(())
        })
        .await
        .unwrap()
}

async fn observe(
    rx: &mut mpsc::UnboundedReceiver<Sample>,
    expected_member: &str,
    completed: Option<i64>,
) {
    tokio::time::timeout(WAIT, async {
        let mut tenants = std::collections::BTreeSet::new();
        while tenants.len() < 3 {
            let sample = rx.recv().await.unwrap();
            assert_eq!(sample.member, expected_member);
            if sample.completed == completed {
                tenants.insert(sample.tenant);
            }
        }
        assert_eq!(
            tenants.into_iter().collect::<Vec<_>>(),
            ["ancillary", "main", "tenant"]
        );
    })
    .await
    .unwrap();
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires a disposable PostgreSQL server with isolated databases"]
async fn configured_hosts_transfer_per_store_custody_and_only_owners_sample_tenant_statistics(
    main: PgPool,
) {
    let ancillary = database(&main).await;
    let tenant = database(&main).await;
    let registry = Registry::new(main.clone());
    for (name, pool) in [
        ("main", &main),
        ("ancillary", &ancillary),
        ("tenant", &tenant),
    ] {
        let key = SubscriptionName::try_new(name).unwrap();
        registry
            .register_store(&key, Store::new(pool.clone()))
            .unwrap();
        registry.bind(name, None, &key).await.unwrap();
    }
    let options = ClusterOptions::new(
        "store-workers",
        &["receiver"],
        vec![AgentSpec::exclusive_inbox(ENDPOINT, "receiver").unwrap()],
    )
    .unwrap();
    let mut bindings = Vec::new();
    for (name, pool) in [("main", main), ("ancillary", ancillary), ("tenant", tenant)] {
        sqlx::query("CREATE TABLE owned_effect(id integer PRIMARY KEY, member text NOT NULL)")
            .execute(&pool)
            .await
            .unwrap();
        let store = registry.resolve(name, None).await.unwrap();
        bindings.push(Binding {
            tenant: name,
            store,
            cluster: Cluster::connect(pool.clone(), options.clone())
                .await
                .unwrap(),
            pool,
        });
    }
    let mut initial = Vec::new();
    for binding in &bindings {
        let own = stage(binding, binding.tenant, 1).await;
        let foreign = stage(binding, "foreign", 9).await;
        initial.push((own, foreign));
    }
    let (a, mut first_samples) = mpsc::unbounded_channel();
    let first = configured_host(&bindings, "first", a).await;
    let stop_first = first.host.handle();
    let joined_first = tokio::spawn(first.host.run());
    observe(&mut first_samples, "first", Some(1)).await;

    let (b, mut second_samples) = mpsc::unbounded_channel();
    let second = configured_host(&bindings, "second", b).await;
    let stop_second = second.host.handle();
    let joined_second = tokio::spawn(second.host.run());
    observe(&mut second_samples, "second", None).await;
    assert!(!stop_second.snapshot().ready);
    stop_first.shutdown();
    tokio::time::timeout(WAIT, joined_first)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    let mut replacements = Vec::new();
    for binding in &bindings {
        replacements.push(stage(binding, binding.tenant, 2).await);
    }
    observe(&mut second_samples, "second", Some(2)).await;
    assert!(stop_second.snapshot().ready);
    stop_second.shutdown();
    tokio::time::timeout(WAIT, joined_second)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    for (binding, ((first, foreign), second)) in
        bindings.iter().zip(initial.into_iter().zip(replacements))
    {
        let effects: Vec<(i32, String)> =
            sqlx::query_as("SELECT id,member FROM owned_effect ORDER BY id")
                .fetch_all(&binding.pool)
                .await
                .unwrap();
        assert_eq!(effects, [(1, "first".into()), (2, "second".into())]);
        for job in [first, second] {
            let stored = binding
                .store
                .inspect(binding.tenant, job)
                .await
                .unwrap()
                .unwrap();
            assert_eq!((stored.status, stored.attempts), (JobStatus::Completed, 1));
        }
        let foreign = binding
            .store
            .inspect("foreign", foreign)
            .await
            .unwrap()
            .unwrap();
        assert_eq!((foreign.status, foreign.attempts), (JobStatus::Ready, 0));
        assert!(binding.cluster.members(1024).await.unwrap().is_empty());
        binding.pool.close().await;
    }
    println!(
        "configured main, ancillary and tenant stores each handed off worker ownership and statistics after joined stop; foreign tenant rows stayed pending"
    );
}
