//! Payload-free tenant statistics and availability against PostgreSQL.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{TimeDelta, Utc};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::http_responses::{self, ClaimResult, ResponseKey};
use raddle_postgres::{
    Delivery, DeliveryKind, Error, FailureDisposition, JobStatus, RetryPolicy, Store, Worker,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

#[derive(Serialize, Deserialize)]
struct Event {
    private: String,
}
impl WireMessage for Event {
    const NAME: &'static str = "operations.event";
    const VERSION: u32 = 1;
}

#[sqlx::test]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn statistics_are_tenant_scoped_and_never_include_payloads(pool: PgPool) {
    let store = Store::new(pool);
    store.migrate().await.unwrap();
    assert!(store.is_available().await);
    for tenant in ["one", "two"] {
        let mut scope = store.begin().await.unwrap();
        scope
            .stage(
                "test",
                tenant,
                &Envelope::encode(&Event {
                    private: "sensitive-body".into(),
                })
                .unwrap(),
                &[Delivery::new(DeliveryKind::Local, "handler", Utc::now())],
            )
            .await
            .unwrap();
        scope.commit(Utc::now()).await.unwrap();
    }
    let counts = store.statistics("one").await.unwrap();
    assert_eq!(counts.ready, 1);
    assert_eq!(counts.due, 1);
    assert_eq!(counts.dead, 0);
    assert!(
        !serde_json::to_string(&counts)
            .unwrap()
            .contains("sensitive-body")
    );
    assert_eq!(store.statistics("absent").await.unwrap().ready, 0);
    assert!(store.statistics("").await.is_err());
}

#[sqlx::test(migrations = false)]
#[ignore = "requires a fresh disposable PostgreSQL database"]
async fn clear_envelope_storage_preserves_application_data_and_allows_fresh_delivery(pool: PgPool) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let database: String = sqlx::query_scalar("SELECT current_database()::text")
        .fetch_one(&pool)
        .await
        .unwrap();
    let jobs_oid: i64 = sqlx::query_scalar("SELECT 'raddle_jobs'::regclass::oid::bigint")
        .fetch_one(&pool)
        .await
        .unwrap();
    sqlx::query("CREATE TABLE raddle_app_sentinel (value text PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO raddle_app_sentinel VALUES ('app-owned')")
        .execute(&pool)
        .await
        .unwrap();

    let now = Utc::now();
    let envelope = Envelope::encode(&Event {
        private: "handle exactly once per run".into(),
    })
    .unwrap();
    let route = [Delivery::new(DeliveryKind::Local, "handler", now)];
    let response_key = ResponseKey::new(Some("one"), None, Some("endpoint"), "request").unwrap();
    let mut scope = store.begin().await.unwrap();
    assert_eq!(
        scope
            .stage_idempotent("test", "one", "message", &envelope, &route)
            .await
            .unwrap(),
        envelope.id()
    );
    assert!(matches!(
        http_responses::claim(
            &mut scope,
            &response_key,
            &[1; 32],
            now + TimeDelta::hours(1)
        )
        .await
        .unwrap(),
        ClaimResult::Claimed(_)
    ));
    let waiting = scope
        .stage(
            "test",
            "two",
            &envelope,
            &[
                Delivery::new(DeliveryKind::Local, "scheduled", now + TimeDelta::days(1)),
                Delivery::new(DeliveryKind::Remote, "audited", now),
                Delivery::new(DeliveryKind::Remote, "outbox", now),
            ],
        )
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    worker
        .handle::<Event, _>("handler", Codecs::default(), |event, scope| {
            assert_eq!(event.private, "handle exactly once per run");
            assert_eq!(scope.tenant(), Some("one"));
            Box::pin(async { Ok(()) })
        })
        .unwrap();
    assert_eq!(worker.run_once(10).await.unwrap(), 1);
    assert_eq!(store.statistics("one").await.unwrap().completed, 1);
    assert_eq!(store.statistics("two").await.unwrap().ready, 3);
    assert_eq!(store.statistics("two").await.unwrap().due, 2);

    // Use the public claim/settlement and management APIs to create both kinds
    // of retained delivery history, whose foreign keys must clear with the jobs.
    for replay in [true, false] {
        let claims = store
            .claim_for(
                DeliveryKind::Remote,
                "audited",
                1,
                Duration::from_secs(60),
                now,
            )
            .await
            .unwrap();
        assert_eq!(claims[0].id(), waiting[1]);
        store
            .fail(
                &claims[0],
                FailureDisposition::Reject,
                RetryPolicy::default(),
                "failed",
                now,
            )
            .await
            .unwrap();
        if replay {
            assert!(
                store
                    .replay("two", waiting[1], "tester", "requeue test", now)
                    .await
                    .unwrap()
            );
        }
    }
    assert!(
        store
            .discard_dead_letter("two", waiting[1], "tester", "discard test", now)
            .await
            .unwrap()
    );
    assert!(matches!(
        store
            .clear_envelope_storage(&format!("{database}-other"))
            .await,
        Err(Error::Invalid(_))
    ));
    assert_eq!(
        store
            .inspect("two", waiting[1])
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Discarded
    );
    let audits = "SELECT (SELECT count(*) FROM raddle_replay_audit),
                         (SELECT count(*) FROM raddle_discard_audit)";
    assert_eq!(
        sqlx::query_as::<_, (i64, i64)>(audits)
            .fetch_one(&pool)
            .await
            .unwrap(),
        (1, 1)
    );

    let empty = store.statistics("absent").await.unwrap();
    for _ in 0..2 {
        store.clear_envelope_storage(&database).await.unwrap();
        assert_eq!(
            sqlx::query_as::<_, (i64, i64)>(audits)
                .fetch_one(&pool)
                .await
                .unwrap(),
            (0, 0)
        );
        for tenant in ["one", "two"] {
            assert_eq!(store.statistics(tenant).await.unwrap(), empty);
        }
    }
    for job in waiting {
        assert!(store.inspect("two", job).await.unwrap().is_none());
    }
    assert_eq!(worker.run_once(10).await.unwrap(), 0);
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT value FROM raddle_app_sentinel")
            .fetch_one(&pool)
            .await
            .unwrap(),
        "app-owned"
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT 'raddle_jobs'::regclass::oid::bigint")
            .fetch_one(&pool)
            .await
            .unwrap(),
        jobs_oid
    );

    let mut scope = store.begin().await.unwrap();
    scope
        .stage_idempotent("test", "one", "message", &envelope, &route)
        .await
        .unwrap();
    assert!(matches!(
        http_responses::claim(
            &mut scope,
            &response_key,
            &[1; 32],
            now + TimeDelta::hours(1)
        )
        .await
        .unwrap(),
        ClaimResult::Claimed(_)
    ));
    scope.commit(Utc::now()).await.unwrap();
    assert_eq!(worker.run_once(10).await.unwrap(), 1);
    assert_eq!(store.statistics("one").await.unwrap().completed, 1);
}
