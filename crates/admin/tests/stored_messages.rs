//! Read-only operator checks against application-owned registrations.
#![cfg(feature = "application-diagnostics")]
#![allow(clippy::unwrap_used)]

use std::sync::Arc;

use chrono::Utc;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_admin::stored_messages::{Finding, Inspection, Location, Registry, Scope, Status};
use raddle_messaging::scoped::{HandleFuture, LocalOnlyFlush, ScopedHandler};
use raddle_messaging::{BoxFuture, DurableEndpoint, MessageContext};
use raddle_postgres::{Delivery, DeliveryKind, RetryPolicy, Store, Worker};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

const SCOPE: Scope<'static> = Scope {
    store_name: "main",
    tenant: "north",
    source: "orders",
    destination: "fulfillment",
};

#[derive(Serialize, Deserialize)]
struct Known(String);

impl WireMessage for Known {
    const NAME: &'static str = "known.command";
    const VERSION: u32 = 1;
}

struct NeverRun;

impl ScopedHandler<Known> for NeverRun {
    type Resources = ();
    type Reply = ();
    type Error = sqlx::Error;

    fn create<'a>(
        &'a self,
        _: &'a mut raddle_postgres::Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        panic!("inspection started the handler")
    }

    fn handle<'a>(
        &'a self,
        _: &'a Known,
        _: &'a mut (),
        _: &'a mut raddle_postgres::Scope<'static>,
        _: &'a MessageContext,
    ) -> HandleFuture<'a, (), (), Self::Error> {
        panic!("inspection dispatched a message")
    }
}

#[tokio::test]
async fn disabled_and_unavailable_stores_never_report_a_clean_scan() {
    for (inspection, status) in [
        (Inspection::default(), Status::Unchecked),
        (Inspection::Absent, Status::Absent),
        (Inspection::Unsupported, Status::Unsupported),
    ] {
        let report = inspection.describe(SCOPE).await;
        assert_eq!(report.status, status);
        let mut output = Vec::new();
        report.warn_if_unknown(&mut output).unwrap();
        assert!(output.is_empty());
    }
    let invalid = Inspection::default()
        .describe(Scope {
            store_name: "postgres://secret@host/db",
            ..SCOPE
        })
        .await;
    assert_eq!(invalid.status, Status::Failed);
    assert!(!serde_json::to_string(&invalid).unwrap().contains("secret"));
}

async fn snapshot(pool: &PgPool) -> Vec<(uuid::Uuid, String)> {
    sqlx::query_as("SELECT id,xmin::text FROM raddle_jobs ORDER BY id")
        .fetch_all(pool)
        .await
        .unwrap()
}

#[sqlx::test(migrations = false)]
#[ignore = "requires a fresh disposable PostgreSQL database"]
async fn renamed_handlers_are_reported_once_per_location_without_delivery(pool: PgPool) {
    let store = Store::new(pool.clone());
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    worker
        .handle::<Known, _>(SCOPE.destination, Codecs::default(), |_, _| {
            panic!("unexpected dispatch")
        })
        .unwrap();
    let inspect = || Inspection::Postgres(&store, Registry::Worker(&worker));
    assert_eq!(inspect().describe(SCOPE).await.status, Status::Absent);
    sqlx::query("CREATE TABLE raddle_jobs (id uuid PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(inspect().describe(SCOPE).await.status, Status::Unsupported);
    sqlx::query("DROP TABLE raddle_jobs")
        .execute(&pool)
        .await
        .unwrap();
    store.migrate().await.unwrap();
    let mut endpoint =
        DurableEndpoint::new(store.clone(), SCOPE.destination, 1, RetryPolicy::default()).unwrap();
    endpoint
        .handle::<Known, _>(Arc::new(NeverRun), Arc::new(LocalOnlyFlush))
        .unwrap();
    let durable = || Inspection::Postgres(&store, Registry::Durable(&endpoint));
    let other_pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy_with(pool.connect_options().as_ref().clone());
    let other = Store::new(other_pool);
    for registry in [Registry::Worker(&worker), Registry::Durable(&endpoint)] {
        let report = Inspection::Postgres(&other, registry).describe(SCOPE).await;
        assert_eq!(report.status, Status::Unchecked);
    }
    let envelope = Envelope::encode(&Known("private-payload".into()))
        .unwrap()
        .with_header("label".into(), "private-header".into())
        .unwrap();
    sqlx::query(
        "INSERT INTO raddle_jobs (id,message_id,tenant,source,destination,kind,status,
             envelope,fingerprint,available_at,max_attempts,scheduled_contract,archived_at)
         SELECT gen_random_uuid(), mid, tenant, source, dest, kind, state,
             convert_to((convert_from($1,'UTF8')::jsonb ||
                 jsonb_build_object('contract',name,'version',version,'id',mid))::text,'UTF8'),
             'x'::bytea,now()+interval '1 day',5,CASE WHEN booked THEN name END,
             CASE WHEN archived THEN now() END
         FROM (VALUES
             ('old.timeout',1,'ready',true,false,'north','orders','fulfillment','local',3),
             ('old.timeout',1,'dead',true,false,'north','orders','fulfillment','local',1),
             ('old.command',1,'ready',false,false,'north','orders','fulfillment','local',2),
             ('known.command',1,'ready',false,false,'north','orders','fulfillment','local',1),
             ('finished',1,'completed',false,false,'north','orders','fulfillment','local',1),
             ('archived',1,'dead',false,true,'north','orders','fulfillment','local',1),
             ('discarded',1,'discarded',false,false,'north','orders','fulfillment','local',1),
             ('outside',1,'ready',false,false,'south','orders','fulfillment','local',1),
             ('outside',1,'ready',false,false,'north','orders','another','local',1),
             ('outside',1,'ready',false,false,'north','orders','fulfillment','remote',1),
             ('known.command',1,'ready',false,false,'north','clean','fulfillment','local',1),
             ('known.command',2,'ready',false,false,'north','versioned','fulfillment','local',1)
         ) AS seed(name,version,state,booked,archived,tenant,source,dest,kind,copies)
         CROSS JOIN LATERAL (SELECT gen_random_uuid() AS mid FROM generate_series(1,copies)) ids",
    )
    .bind(envelope.to_vec().unwrap())
    .execute(&pool)
    .await
    .unwrap();
    // Stage canonical wire bytes directly: jsonb cannot represent this payload.
    let padded = Envelope::encode(&Known("private-padded\0\0".into())).unwrap();
    let now = Utc::now();
    let mut tx = store.begin().await.unwrap();
    let staged = tx
        .stage(
            SCOPE.source,
            SCOPE.tenant,
            &padded,
            &[Delivery::new(DeliveryKind::Local, SCOPE.destination, now)],
        )
        .await
        .unwrap();
    tx.commit(now).await.unwrap();
    assert_eq!(staged.len(), 1);
    let before = snapshot(&pool).await;
    for inspection in [inspect(), durable()] {
        let report = inspection.describe(SCOPE).await;
        assert_eq!(report.store_uri, "postgresql://main");
        assert_eq!(report.status, Status::Checked);
        assert_eq!(
            report.unknown,
            [
                Finding {
                    contract: "old.command".into(),
                    version: 1,
                    location: Location::Incoming,
                    count: 2
                },
                Finding {
                    contract: "old.timeout".into(),
                    version: 1,
                    location: Location::Scheduled,
                    count: 3
                },
                Finding {
                    contract: "old.timeout".into(),
                    version: 1,
                    location: Location::DeadLetter,
                    count: 1
                },
            ]
        );
        let mut output = Vec::new();
        report.warn_if_unknown(&mut output).unwrap();
        let text = String::from_utf8(output).unwrap();
        assert_eq!(text.lines().count(), 1);
        assert!(text.contains("old.timeout") && text.contains("old.command"));
        assert!(!text.contains("private") && !text.contains("known.command"));
    }
    let clean = inspect()
        .describe(Scope {
            source: "clean",
            ..SCOPE
        })
        .await;
    assert_eq!(clean.status, Status::Checked);
    let mut output = Vec::new();
    clean.warn_if_unknown(&mut output).unwrap();
    assert!(output.is_empty());
    let versioned = Scope {
        source: "versioned",
        ..SCOPE
    };
    assert_eq!(durable().describe(versioned).await.unknown[0].version, 2);
    let by_name = inspect().describe(versioned).await;
    assert_eq!(by_name.status, Status::Checked);
    assert!(by_name.unknown.is_empty());
    assert_eq!(
        inspect()
            .describe(Scope {
                destination: "another",
                ..SCOPE
            })
            .await
            .status,
        Status::Unchecked
    );
    assert_eq!(snapshot(&pool).await, before);
    sqlx::query("UPDATE raddle_jobs SET envelope='private-invalid'::bytea WHERE source='clean'")
        .execute(&pool)
        .await
        .unwrap();
    let failed = inspect()
        .describe(Scope {
            source: "clean",
            ..SCOPE
        })
        .await;
    assert_eq!(failed.status, Status::Failed);
    assert!(!serde_json::to_string(&failed).unwrap().contains("private"));
    assert_eq!(inspect().describe(SCOPE).await.status, Status::Checked);

    // The same escape in an identity must fail, never turn into a known name.
    let mut malformed = serde_json::to_value(&padded).unwrap();
    malformed["contract"] = "known.command\0".into();
    sqlx::query("UPDATE raddle_jobs SET envelope=$1 WHERE id=$2")
        .bind(serde_json::to_vec(&malformed).unwrap())
        .bind(staged[0])
        .execute(&pool)
        .await
        .unwrap();
    let invalid = inspect().describe(SCOPE).await;
    assert_eq!(invalid.status, Status::Failed);
    assert!(invalid.unknown.is_empty());
    assert!(!serde_json::to_string(&invalid).unwrap().contains("private"));
}
