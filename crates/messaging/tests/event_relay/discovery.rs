use std::{collections::BTreeMap, sync::Arc};

use raddle::SubscriptionName;
use raddle_messaging::event_relay::{DiscoveredRelay, DiscoveryStatus};
use raddle_postgres::events::EventRelayMappings;
use sqlx::postgres::PgPoolOptions;

use super::*;

#[derive(Deserialize, Serialize)]
struct PriorityOrder(u16);

impl WireMessage for PriorityOrder {
    const NAME: &'static str = "hosted.priority-order";
    const VERSION: u32 = 1;
}

#[derive(Clone)]
struct Shard {
    pool: PgPool,
    stream: EventStream,
}

impl Shard {
    async fn provision(catalog: &PgPool, tenant: &str) -> Self {
        let database = format!("relay_{}", Uuid::new_v4().simple());
        sqlx::query(&format!("CREATE DATABASE \"{database}\""))
            .execute(catalog)
            .await
            .unwrap();
        let pool = PgPoolOptions::new()
            .max_connections(4)
            .connect_with(
                catalog
                    .connect_options()
                    .as_ref()
                    .clone()
                    .database(&database),
            )
            .await
            .unwrap();
        Store::new(pool.clone()).migrate().await.unwrap();
        Self {
            pool,
            stream: EventStream::new(tenant, Uuid::new_v4(), "orders", 1).unwrap(),
        }
    }

    async fn append<M: WireMessage>(&self, expected: ExpectedRevision, values: &[M]) {
        let store = Store::new(self.pool.clone());
        let mut scope = store.begin().await.unwrap();
        scope
            .append_messages(&self.stream, expected, values)
            .await
            .unwrap();
        scope.commit(Utc::now()).await.unwrap();
    }

    fn relay(&self, include_priority: bool) -> Result<EventRelay, EventError> {
        let mut mappings = EventRelayMappings::default();
        mappings.register(Codecs::default(), |order: Order| Ok(order))?;
        if include_priority {
            mappings.register(Codecs::default(), |order: PriorityOrder| Ok(Order(order.0)))?;
        }
        Store::new(self.pool.clone()).register_checked_event_relay(
            "discovered-orders",
            self.stream.clone(),
            "notices",
            mappings,
        )
    }

    async fn outgoing(&self) -> i64 {
        sqlx::query_scalar(
            "SELECT count(*) FROM raddle_jobs WHERE tenant=$1 AND destination='notices'",
        )
        .bind(self.stream.tenant())
        .fetch_one(&self.pool)
        .await
        .unwrap()
    }
}

async fn discover(
    catalog: PgPool,
    available: Arc<BTreeMap<&'static str, Shard>>,
) -> Result<Vec<DiscoveredRelay>, EventError> {
    let rows: Vec<(String, i64, bool)> = sqlx::query_as(
        "SELECT name,generation,include_priority FROM fixture_relay_catalog ORDER BY name",
    )
    .fetch_all(&catalog)
    .await?;
    rows.into_iter()
        .map(|(name, generation, include_priority)| {
            let shard = available
                .get(name.as_str())
                .ok_or(EventError::Invalid("unknown configured shard"))?;
            Ok(DiscoveredRelay {
                key: SubscriptionName::try_new(name)
                    .map_err(|_| EventError::Invalid("invalid discovery key"))?,
                generation: generation
                    .try_into()
                    .map_err(|_| EventError::Invalid("invalid generation"))?,
                relay: Arc::new(shard.relay(include_priority)?),
            })
        })
        .collect()
}

async fn observe(observer: &mut watch::Receiver<DiscoveryStatus>, expected: &[(&str, Status)]) {
    timeout(
        Duration::from_secs(20),
        observer.wait_for(|report| {
            !report.discovery_failed
                && expected.iter().all(|(key, status)| {
                    report
                        .bindings
                        .get(&SubscriptionName::try_new(*key).unwrap())
                        == Some(status)
                })
        }),
    )
    .await
    .unwrap()
    .unwrap();
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires a disposable PostgreSQL Unix-socket fixture"]
async fn discovered_shard_pauses_on_unknown_contract_and_resumes_at_same_checkpoint(pool: PgPool) {
    sqlx::query("CREATE TABLE fixture_relay_catalog (name text PRIMARY KEY, generation bigint NOT NULL, include_priority boolean NOT NULL)")
        .execute(&pool).await.unwrap();
    let healthy = Shard::provision(&pool, "healthy").await;
    let blocked = Shard::provision(&pool, "new-shard").await;
    healthy
        .append(ExpectedRevision::NoStream, &[Order(1)])
        .await;
    blocked
        .append(ExpectedRevision::NoStream, &[Order(2)])
        .await;
    blocked
        .append(ExpectedRevision::Exact(1), &[PriorityOrder(3)])
        .await;
    let available = Arc::new(BTreeMap::from([
        ("healthy", healthy.clone()),
        ("new-shard", blocked.clone()),
    ]));
    let mut owners = Vec::new();
    for index in 0..2 {
        let catalog = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(pool.connect_options().as_ref().clone())
            .await
            .unwrap();
        let mut host = Host::new(Duration::from_secs(10)).unwrap();
        let available = available.clone();
        let status = event_relay::attach_discovered(
            &mut host,
            &format!("discovery-{index}"),
            move || discover(catalog.clone(), available.clone()),
            4,
            settings(),
        )
        .unwrap();
        owners.push((host.handle(), tokio::spawn(host.run()), status));
    }
    sqlx::query("INSERT INTO fixture_relay_catalog VALUES ('healthy',0,false)")
        .execute(&pool)
        .await
        .unwrap();
    for (_, _, status) in &mut owners {
        observe(status, &[("healthy", Status::Running(1))]).await;
        assert_eq!(status.borrow().bindings.len(), 1);
    }
    sqlx::query("INSERT INTO fixture_relay_catalog VALUES ('new-shard',0,false)")
        .execute(&pool)
        .await
        .unwrap();
    for (_, _, status) in &mut owners {
        observe(
            status,
            &[("new-shard", Status::Paused(Failure::UnsupportedEvent))],
        )
        .await;
    }
    assert_eq!(blocked.outgoing().await, 1);
    sqlx::query("UPDATE fixture_relay_catalog SET include_priority=true WHERE name='new-shard'")
        .execute(&pool)
        .await
        .unwrap();
    healthy
        .append(ExpectedRevision::Exact(1), &[Order(4)])
        .await;
    for (_, _, status) in &mut owners {
        observe(
            status,
            &[
                ("healthy", Status::Running(2)),
                ("new-shard", Status::Paused(Failure::UnsupportedEvent)),
            ],
        )
        .await;
    }
    assert_eq!(blocked.outgoing().await, 1);
    sqlx::query("UPDATE fixture_relay_catalog SET generation=1 WHERE name='new-shard'")
        .execute(&pool)
        .await
        .unwrap();
    for (_, _, status) in &mut owners {
        observe(status, &[("new-shard", Status::Running(2))]).await;
    }
    assert_eq!(blocked.outgoing().await, 2);
    assert_eq!(healthy.outgoing().await, 2);
    for (control, task, status) in owners {
        control.shutdown();
        task.await.unwrap().unwrap();
        assert!(
            status
                .borrow()
                .bindings
                .values()
                .all(|state| *state == Status::Stopped)
        );
    }
}
