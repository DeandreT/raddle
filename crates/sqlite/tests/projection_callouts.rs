//! PostgreSQL projection custody relayed through the real outbox into a SQLite model receiver.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::Utc;
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::events::{EventError, EventStream, ExpectedRevision, RecordedEvent};
use raddle_postgres::{Delivery, DeliveryKind, OutboxWorker, RetryPolicy, Store};
use raddle_sqlite::callouts::testing::{ScriptStep, ScriptedProvider};
use raddle_sqlite::callouts::{
    CALLOUT_QUEUE, CalloutHandler, ModelCallout, ModelDefaults, ModelTextResult,
};
use raddle_sqlite::{FailureDisposition, Store as Sqlite, Worker};
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

const DESTINATION: &str = "projection-to-model";
const ANSWERS: &str = "projection-model-answers";

#[derive(Serialize, Deserialize)]
struct Incident(String);

impl WireMessage for Incident {
    const NAME: &'static str = "projection.incident";
    const VERSION: u32 = 1;
}

// This explicitly configured application adapter acknowledges only after
// SQLite commits custody. No broker, transport multiplexing, or cross-store
// transaction is implied.
struct CalloutIngress {
    sqlite: Sqlite,
    tenant: &'static str,
}

impl Transport for CalloutIngress {
    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        if destination != DESTINATION || envelope.contract() != ModelCallout::NAME {
            return Err(TransportError::Rejected);
        }
        let mut scope = self
            .sqlite
            .begin()
            .await
            .map_err(|_| TransportError::Transient)?;
        scope
            .stage(
                DESTINATION,
                self.tenant,
                envelope,
                &[ModelCallout::delivery(envelope.created_at())],
            )
            .await
            .map_err(|_| TransportError::Transient)?;
        scope
            .commit(Utc::now())
            .await
            .map_err(|_| TransportError::Transient)
    }
}

async fn view(
    event: &RecordedEvent,
    connection: &mut PgConnection,
    rebuilt: bool,
) -> Result<(), EventError> {
    sqlx::query(
        "INSERT INTO incident_view(tenant,stream,revision,rebuilt) VALUES($1,$2,$3,$4)
         ON CONFLICT(tenant,stream,revision) DO UPDATE SET rebuilt = excluded.rebuilt",
    )
    .bind(event.stream.tenant())
    .bind(event.stream.id())
    .bind(i64::try_from(event.revision).unwrap())
    .bind(rebuilt)
    .execute(connection)
    .await?;
    Ok(())
}

async fn project(store: &Store, checkpoint: &str, stream: &EventStream, deduplicate: bool) {
    let progress = store
        .project_stream(checkpoint, stream, 1, |event, scope| {
            Box::pin(async move {
                view(event, scope.connection(), false).await?;
                let seed = &event.envelope;
                let callout = ModelCallout::ask_text("Classify incident").with_context(
                    &serde_json::json!({"eventId": seed.id(), "revision":event.revision}),
                )?;
                let request = if deduplicate {
                    // The application owns one callout intent per persisted event
                    // for this projection, independent of the relay checkpoint.
                    let id = Uuid::new_v5(&seed.id(), DESTINATION.as_bytes());
                    Envelope::with_identity(id, seed.created_at(), &callout)?
                } else {
                    Envelope::encode(&callout)?
                }
                .correlated(seed.id(), seed.id())?;
                scope
                    .stage(
                        DESTINATION,
                        event.stream.tenant(),
                        &request,
                        &[Delivery::new(
                            DeliveryKind::Remote,
                            DESTINATION,
                            seed.created_at(),
                        )],
                    )
                    .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    assert_eq!(progress.applied, 1);
}

async fn postgres_intents(pool: &PgPool, tenant: &str) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM raddle_jobs WHERE tenant=$1 AND destination=$2")
        .bind(tenant)
        .bind(DESTINATION)
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn sqlite_custody(store: &Sqlite, destination: &str) -> Vec<String> {
    let mut scope = store.begin().await.unwrap();
    let statuses =
        sqlx::query_scalar("SELECT status FROM raddle_jobs WHERE destination=? ORDER BY rowid")
            .bind(destination)
            .fetch_all(scope.connection())
            .await
            .unwrap();
    scope.rollback().await.unwrap();
    statuses
}

#[sqlx::test(migrations = false)]
#[ignore = "requires a task-owned disposable PostgreSQL cluster via DATABASE_URL"]
async fn live_projection_routes_model_answers_rebuild_is_quiet_and_dedup_is_opt_in(pool: PgPool) {
    let pg = Store::new(pool.clone());
    pg.migrate().await.unwrap();
    sqlx::query(
        "CREATE TABLE incident_view(tenant text, stream uuid, revision bigint, rebuilt bool,
         PRIMARY KEY(tenant,stream,revision))",
    )
    .execute(&pool)
    .await
    .unwrap();
    for (tenant, deduplicate) in [("stable-event", true), ("fresh-intent", false)] {
        let fixture = tempfile::tempdir().unwrap();
        let sqlite = Sqlite::open(fixture.path().join("projection-callouts.sqlite"))
            .await
            .unwrap();
        sqlite.migrate().await.unwrap();
        let stream = EventStream::new(tenant, Uuid::new_v4(), "incidents", 1).unwrap();
        let event = Envelope::encode(&Incident("opened".into())).unwrap();
        let mut scope = pg.begin().await.unwrap();
        scope
            .append_events(
                &stream,
                ExpectedRevision::NoStream,
                std::slice::from_ref(&event),
            )
            .await
            .unwrap();
        scope.commit(Utc::now()).await.unwrap();

        let outbox = OutboxWorker::new(
            pg.clone(),
            CalloutIngress {
                sqlite: sqlite.clone(),
                tenant,
            },
            RetryPolicy::default(),
        );
        let scripted = ScriptedProvider::new([
            ScriptStep::Answer("triaged".into()),
            ScriptStep::Answer("triaged again".into()),
        ]);
        let mut callouts = CalloutHandler::new(scripted.clone(), ModelDefaults::default());
        callouts.route_text(ANSWERS).unwrap();
        let mut receiver = Worker::try_new(sqlite.clone(), Duration::from_secs(5)).unwrap();
        callouts.register(&mut receiver).unwrap();

        project(&pg, "live", &stream, deduplicate).await;
        assert_eq!(postgres_intents(&pool, tenant).await, 1);
        assert!(sqlite_custody(&sqlite, CALLOUT_QUEUE).await.is_empty());
        assert_eq!(outbox.run_once_for(DESTINATION, 8).await.unwrap(), 1);
        assert_eq!(sqlite_custody(&sqlite, CALLOUT_QUEUE).await, ["ready"]);
        assert!(scripted.take_requests().await.is_empty());
        assert!(receiver.run_once().await.unwrap());
        let request = scripted.take_requests().await;
        assert_eq!(request.len(), 1);
        assert!(request[0].prompt.contains(&event.id().to_string()));
        assert_eq!(sqlite_custody(&sqlite, ANSWERS).await, ["ready"]);

        let id = stream.id();
        let rebuilt = pg
            .rebuild_stream_projection(
                "live",
                &stream,
                5,
                move |connection| {
                    Box::pin(async move {
                        sqlx::query("DELETE FROM incident_view WHERE tenant=$1 AND stream=$2")
                            .bind(tenant)
                            .bind(id)
                            .execute(connection)
                            .await?;
                        Ok(())
                    })
                },
                |event, connection| Box::pin(view(event, connection, true)),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (rebuilt.previous_revision, rebuilt.revision, rebuilt.applied),
            (1, 1, 1)
        );
        let rebuilt_row: bool =
            sqlx::query_scalar("SELECT rebuilt FROM incident_view WHERE tenant=$1 AND stream=$2")
                .bind(tenant)
                .bind(id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert!(rebuilt_row);
        assert_eq!(postgres_intents(&pool, tenant).await, 1);
        assert_eq!(outbox.run_once_for(DESTINATION, 8).await.unwrap(), 0);
        assert!(!receiver.run_once().await.unwrap());
        assert!(scripted.take_requests().await.is_empty());

        // Reprocess the same durable event from an independent checkpoint,
        // using the same application intent namespace and destination.
        project(&pg, "reprocessed", &stream, deduplicate).await;
        let repeat = usize::from(!deduplicate);
        assert_eq!(
            postgres_intents(&pool, tenant).await,
            1 + i64::try_from(repeat).unwrap()
        );
        assert_eq!(outbox.run_once_for(DESTINATION, 8).await.unwrap(), repeat);
        assert_eq!(
            sqlite_custody(&sqlite, CALLOUT_QUEUE).await.len(),
            1 + repeat
        );
        assert_eq!(receiver.run_once().await.unwrap(), !deduplicate);
        assert_eq!(scripted.take_requests().await.len(), repeat);

        let observed = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let handler_observed = std::sync::Arc::clone(&observed);
        let mut results = Worker::try_new(sqlite.clone(), Duration::from_secs(5)).unwrap();
        results
            .handle::<ModelTextResult, _>(ANSWERS, Codecs::default(), move |answer, scope| {
                let observed = std::sync::Arc::clone(&handler_observed);
                Box::pin(async move {
                    let envelope = scope
                        .envelope()
                        .map_err(|_| FailureDisposition::Reject)?
                        .ok_or(FailureDisposition::Reject)?;
                    observed.lock().unwrap().push((
                        envelope.correlation_id(),
                        envelope.causation_id(),
                        answer.text,
                    ));
                    Ok(())
                })
            })
            .unwrap();
        for _ in 0..=repeat {
            assert!(results.run_once().await.unwrap());
        }
        assert!(!results.run_once().await.unwrap());
        {
            let answers = observed.lock().unwrap();
            assert_eq!(answers.len(), 1 + repeat);
            assert!(
                answers
                    .iter()
                    .all(|(correlation, cause, _)| *correlation == Some(event.id())
                        && cause.is_some())
            );
            assert_eq!(answers[0].2, "triaged");
            if deduplicate {
                assert_eq!(
                    answers[0].1,
                    Some(Uuid::new_v5(&event.id(), DESTINATION.as_bytes()))
                );
            } else {
                assert_ne!(answers[0].1, answers[1].1);
                assert_eq!(answers[1].2, "triaged again");
            }
        }
        sqlite.close().await;
    }
    pool.close().await;
}
