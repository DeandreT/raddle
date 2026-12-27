use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use raddle::{RuntimeBuilder, wire::Envelope};
use raddle_batching::{
    Options, Resolution,
    postgres::{BatchStore, Isolation},
};
use raddle_messaging::{
    BusBuilder, JsonIngress, TrustedOrigin,
    routing::{GroupingRule, MessageDeclaration, MessageRole, RoutingConfig},
};
use raddle_postgres::{
    Store,
    grouping::{Grouping, Mode},
};
use sqlx::{PgPool, postgres::PgPoolOptions};

use super::Item;

const QUEUE: &str = "shared-batches";
const GROUP: &str = "day-end";
const WAIT: Duration = Duration::from_secs(10);

#[derive(Debug, thiserror::Error)]
enum FixtureFailure {
    #[error("retry requested by fixture")]
    Retry,
    #[error(transparent)]
    Database(#[from] sqlx::Error),
}

async fn execute(
    batches: &BatchStore,
    grouping: &Grouping,
    tenant: &'static str,
    fail: bool,
    retry_at: DateTime<Utc>,
) {
    let report = batches
        .run_grouped_once::<FixtureFailure, _, _>(
            QUEUE,
            grouping,
            Utc::now(),
            WAIT * 2,
            WAIT,
            retry_at,
            Isolation::Disabled,
            move |view, scope| {
                Box::pin(async move {
                    assert_eq!(
                        (view.key().tenant(), view.key().group()),
                        (tenant, Some(GROUP))
                    );
                    let ids = |members: &[raddle_batching::Member<Envelope>]| {
                        members
                            .iter()
                            .map(|member| member.value.decode::<Item>().unwrap().id)
                            .collect::<Vec<_>>()
                    };
                    assert_eq!(ids(view.originals()), [1, 2, 3]);
                    let values = view
                        .input()
                        .iter()
                        .map(|member| member.value.decode::<Item>().unwrap().id)
                        .collect::<Vec<_>>();
                    assert_eq!(values, [2, 3]);
                    for id in values {
                        sqlx::query("INSERT INTO batch_effects VALUES($1,$2)")
                            .bind(tenant)
                            .bind(id)
                            .execute(scope.connection())
                            .await?;
                    }
                    if fail {
                        return Err(FixtureFailure::Retry);
                    }
                    Ok(Resolution::committed(view.originals()))
                })
            },
            |_| false,
        )
        .await
        .unwrap();
    assert!(report.claimed);
}

async fn outcomes(pool: &PgPool) -> Vec<(String, String, Vec<i32>)> {
    sqlx::query_as(
        "SELECT tenant,status,array_agg(attempts ORDER BY sequence)
         FROM raddle_jobs GROUP BY tenant,status ORDER BY tenant,status",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn tenant_batches_with_identical_groups_and_ids_retry_and_settle_independently(pool: PgPool) {
    Store::new(pool.clone()).migrate().await.unwrap();
    sqlx::query(
        "CREATE TABLE batch_effects(tenant text, value integer, PRIMARY KEY(tenant,value))",
    )
    .execute(&pool)
    .await
    .unwrap();
    let independent = PgPoolOptions::new()
        .max_connections(3)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let batches = BatchStore::new(independent.clone());
    let grouping = Grouping::new("shared-custody", 1, Mode::Batch).unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder
        .partitioned_batch::<Item>(QUEUE, Store::new(pool.clone()), grouping.clone())
        .unwrap();
    builder.route::<Item>(QUEUE).unwrap();
    let mut routing = RoutingConfig::default();
    routing
        .declare(MessageDeclaration::of::<Item>(MessageRole::Handled).unwrap())
        .unwrap();
    routing
        .grouping()
        .rule(GroupingRule::properties(vec!["group".into()]).unwrap())
        .unwrap();
    let bus = builder.build_routed(routing).unwrap();
    let messages: Vec<_> = [(1, "same"), (2, "other"), (3, "same")]
        .into_iter()
        .map(|(id, key)| {
            Envelope::encode(&Item {
                id,
                group: GROUP.into(),
                coalesce: key.into(),
            })
            .unwrap()
            .to_vec()
            .unwrap()
        })
        .collect();
    let options = Options::new(3, Duration::from_millis(20), 8).unwrap();
    for tenant in ["north", "south"] {
        for bytes in &messages {
            bus.receive(
                &JsonIngress::new(Default::default()),
                bytes,
                TrustedOrigin::authenticated(tenant, "fixture", None).unwrap(),
                Utc::now(),
                true,
            )
            .await
            .unwrap();
        }
        assert!(
            batches
                .assemble_grouped(QUEUE, &grouping, options, Utc::now(), |envelope| {
                    Ok(Some(envelope.decode::<Item>().unwrap().coalesce))
                })
                .await
                .unwrap()
                .is_some()
        );
    }
    let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pool)
        .await
        .unwrap();
    let retry_at = now + TimeDelta::seconds(5);
    execute(&batches, &grouping, "north", true, retry_at).await;
    execute(&batches, &grouping, "south", false, retry_at).await;
    assert_eq!(
        outcomes(&pool).await,
        [
            ("north".into(), "active".into(), vec![1, 1, 1]),
            ("south".into(), "completed".into(), vec![1, 1, 1]),
        ]
    );
    let effects = || {
        sqlx::query_as::<_, (String, i32)>(
            "SELECT tenant,value FROM batch_effects ORDER BY tenant,value",
        )
        .fetch_all(&pool)
    };
    assert_eq!(
        effects().await.unwrap(),
        [("south".into(), 2), ("south".into(), 3)]
    );

    tokio::time::timeout(WAIT, sqlx::query(
        "SELECT pg_sleep(GREATEST(0, EXTRACT(EPOCH FROM ($1::timestamptz - clock_timestamp())))::double precision + 0.01)"
    ).bind(retry_at).execute(&pool)).await.unwrap().unwrap();
    execute(&batches, &grouping, "north", false, retry_at).await;
    assert_eq!(
        outcomes(&pool).await,
        [
            ("north".into(), "completed".into(), vec![2, 2, 2]),
            ("south".into(), "completed".into(), vec![1, 1, 1]),
        ]
    );
    assert_eq!(
        effects().await.unwrap(),
        [
            ("north".into(), 2),
            ("north".into(), 3),
            ("south".into(), 2),
            ("south".into(), 3),
        ]
    );
    independent.close().await;
}
