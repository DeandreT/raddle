//! One host, two PostgreSQL outbox recovery services, one configured sender.
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use raddle::{
    transport::{Transport, TransportError},
    wire::{Envelope, WireMessage},
};
use raddle_host::{Host, RestartPolicy, ServiceFailure};
use raddle_postgres::{
    Delivery, DeliveryKind, JobStatus, OutboxRecoveryReport, OutboxWorker, RetryPolicy, Store,
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::{
    sync::{Notify, mpsc, oneshot},
    time::{sleep, timeout},
};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(45);
const FIRST_PASS: Duration = Duration::from_secs(6);
const TENANT: &str = "shop";
const ENDPOINT: &str = "receipts";
const NEXT_ENDPOINT: &str = "next-receipts";

#[derive(Serialize, Deserialize)]
struct Receipt(u32);

impl WireMessage for Receipt {
    const NAME: &'static str = "fixture.hosted-outbox-receipt";
    const VERSION: u32 = 1;
}

struct SendAttempt {
    destination: String,
    envelope: Envelope,
    confirm: oneshot::Sender<()>,
}

/// Return success only when the test confirms that exact send attempt.
#[derive(Clone)]
struct ControlledSender(mpsc::Sender<SendAttempt>);

impl Transport for ControlledSender {
    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        let (confirm, accepted) = oneshot::channel();
        self.0
            .send(SendAttempt {
                destination: destination.into(),
                envelope: envelope.clone(),
                confirm,
            })
            .await
            .map_err(|_| TransportError::Transient)?;
        accepted.await.map_err(|_| TransportError::Transient)
    }
}

async fn connect(variable: &str) -> (PgPool, Store, String) {
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&std::env::var(variable).unwrap())
        .await
        .unwrap();
    let database = sqlx::query_scalar("SELECT current_database()")
        .fetch_one(&pool)
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    (pool, store, database)
}

async fn stage(pool: &PgPool, store: &Store, deliveries: &[(&Envelope, &str)]) -> Vec<Uuid> {
    let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(pool)
        .await
        .unwrap();
    let mut scope = store.begin().await.unwrap();
    let mut jobs = Vec::new();
    for (envelope, endpoint) in deliveries {
        jobs.extend(
            scope
                .stage(
                    "fixture",
                    TENANT,
                    envelope,
                    &[Delivery::new(
                        DeliveryKind::Remote,
                        *endpoint,
                        now - TimeDelta::minutes(1),
                    )],
                )
                .await
                .unwrap(),
        );
    }
    scope.commit(now).await.unwrap();
    jobs
}

async fn assert_custody(store: &Store, job: Uuid, message: Uuid, status: JobStatus, attempts: u32) {
    let job = store.inspect(TENANT, job).await.unwrap().unwrap();
    assert_eq!(
        (job.message_id, job.status, job.attempts),
        (message, status, attempts)
    );
}

#[tokio::test]
#[ignore = "requires two empty disposable databases via DATABASE_URL and RADDLE_SECOND_DATABASE_URL"]
async fn hosted_outbox_passes_settle_in_their_origin_databases() {
    let (primary_pool, primary, primary_name) = connect("DATABASE_URL").await;
    let (ancillary_pool, ancillary, ancillary_name) = connect("RADDLE_SECOND_DATABASE_URL").await;
    assert_ne!(primary_name, ancillary_name);

    let first = Envelope::encode(&Receipt(10)).unwrap();
    let second = Envelope::with_identity(first.id(), first.created_at(), &Receipt(20)).unwrap();
    let held = Envelope::encode(&Receipt(11)).unwrap();
    let next = Envelope::encode(&Receipt(12)).unwrap();
    let primary_jobs = stage(
        &primary_pool,
        &primary,
        &[(&first, ENDPOINT), (&next, NEXT_ENDPOINT)],
    )
    .await;
    let ancillary_jobs = stage(&ancillary_pool, &ancillary, &[(&second, ENDPOINT)]).await;
    let [primary_job, next_job] = primary_jobs.as_slice() else {
        panic!("expected two staged primary deliveries");
    };
    let [ancillary_job] = ancillary_jobs.as_slice() else {
        panic!("expected one staged ancillary delivery");
    };
    let (primary_job, next_job, ancillary_job) = (*primary_job, *next_job, *ancillary_job);

    let (sends, mut attempts) = mpsc::channel(2);
    let sender = ControlledSender(sends);
    let (reports, mut completed) = mpsc::channel(2);
    let resume_primary = Arc::new(Notify::new());
    let mut host = Host::new(Duration::from_secs(15)).unwrap();
    let policy =
        RetryPolicy::try_new(Duration::from_secs(1), Duration::from_secs(1), WAIT).unwrap();
    let competing = OutboxWorker::new(primary.clone(), sender.clone(), policy);
    for (name, store) in [("primary", &primary), ("ancillary", &ancillary)] {
        let worker = Arc::new(OutboxWorker::new(store.clone(), sender.clone(), policy));
        let reports = reports.clone();
        let resume = resume_primary.clone();
        host.service(name, RestartPolicy::NEVER, move |context| {
            let worker = Arc::clone(&worker);
            let reports = reports.clone();
            let resume = resume.clone();
            async move {
                let budgets: &[Duration] = if name == "primary" {
                    &[FIRST_PASS, WAIT, WAIT]
                } else {
                    &[WAIT]
                };
                for (index, budget) in budgets.iter().enumerate() {
                    if index != 0 {
                        resume.notified().await;
                    }
                    let report = worker
                        .run_recovery_pass(1, *budget)
                        .await
                        .map_err(|error| {
                            eprintln!("{name} recovery pass failed: {error}");
                            ServiceFailure::Permanent
                        })?;
                    context.set_ready(true);
                    reports
                        .send((name, report))
                        .await
                        .map_err(|_| ServiceFailure::Permanent)?;
                }
                Ok(())
            }
        })
        .unwrap();
    }
    drop((sender, reports));

    let observe = async {
        let mut observed = [
            attempts.recv().await.unwrap(),
            attempts.recv().await.unwrap(),
        ];
        observed.sort_by_key(|attempt| attempt.envelope.decode::<Receipt>().unwrap().0);
        let [primary_send, ancillary_send] = observed;
        for (attempt, expected) in [(&primary_send, &first), (&ancillary_send, &second)] {
            assert_eq!(attempt.destination, ENDPOINT);
            assert_eq!(
                attempt.envelope.to_vec().unwrap(),
                expected.to_vec().unwrap()
            );
        }
        assert_custody(&primary, primary_job, first.id(), JobStatus::Active, 1).await;
        assert_custody(&ancillary, ancillary_job, second.id(), JobStatus::Active, 1).await;
        assert_custody(&primary, next_job, next.id(), JobStatus::Ready, 0).await;

        let skipped = competing.run_recovery_pass(1, WAIT).await.unwrap();
        assert_eq!(
            skipped,
            OutboxRecoveryReport {
                skipped: true,
                ..OutboxRecoveryReport::default()
            }
        );
        assert!(skipped.has_more_work());
        assert!(attempts.try_recv().is_err());
        drop(competing);

        ancillary_send.confirm.send(()).unwrap();
        assert_eq!(
            completed.recv().await.unwrap(),
            (
                "ancillary",
                OutboxRecoveryReport {
                    claimed: 1,
                    ..OutboxRecoveryReport::default()
                }
            )
        );
        assert_custody(
            &ancillary,
            ancillary_job,
            second.id(),
            JobStatus::Completed,
            1,
        )
        .await;
        assert_custody(&primary, primary_job, first.id(), JobStatus::Active, 1).await;
        println!(
            "{ancillary_name}: confirmed same-alias payload 20 and settled its own row while {primary_name} still owned payload 10"
        );

        // The first batch must settle, but the pass must not start the next
        // batch after its deadline. The publish timeout is independently longer.
        sleep(FIRST_PASS).await;
        assert_custody(&primary, primary_job, first.id(), JobStatus::Active, 1).await;
        primary_send.confirm.send(()).unwrap();
        assert_eq!(
            completed.recv().await.unwrap(),
            (
                "primary",
                OutboxRecoveryReport {
                    claimed: 1,
                    remaining: true,
                    timed_out: true,
                    ..OutboxRecoveryReport::default()
                },
            )
        );
        assert_custody(&primary, primary_job, first.id(), JobStatus::Completed, 1).await;
        assert_custody(&primary, next_job, next.id(), JobStatus::Ready, 0).await;
        println!(
            "{primary_name}: skipped competing pass without scanning; the confirmed batch settled past its deadline and an eligible next page stayed Ready at zero attempts"
        );

        let held_job = stage(&primary_pool, &primary, &[(&held, ENDPOINT)]).await[0];
        let mut hold = primary_pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM raddle_jobs WHERE id=$1 FOR UPDATE")
            .bind(held_job)
            .fetch_one(&mut *hold)
            .await
            .unwrap();
        resume_primary.notify_one();
        let next_send = attempts.recv().await.unwrap();
        assert_eq!(next_send.destination, NEXT_ENDPOINT);
        assert_eq!(next_send.envelope.to_vec().unwrap(), next.to_vec().unwrap());
        next_send.confirm.send(()).unwrap();
        let (name, report) = completed.recv().await.unwrap();
        assert_eq!(name, "primary");
        assert_eq!(
            report,
            OutboxRecoveryReport {
                claimed: 1,
                remaining: true,
                ..OutboxRecoveryReport::default()
            }
        );
        assert!(report.has_more_work());
        assert_custody(&primary, next_job, next.id(), JobStatus::Completed, 1).await;
        assert_custody(&primary, held_job, held.id(), JobStatus::Ready, 0).await;
        println!("{primary_name}: next destination settled, only the locked row remained");

        hold.rollback().await.unwrap();
        resume_primary.notify_one();
        let held_send = attempts.recv().await.unwrap();
        assert_eq!(held_send.destination, ENDPOINT);
        assert_eq!(held_send.envelope.to_vec().unwrap(), held.to_vec().unwrap());
        held_send.confirm.send(()).unwrap();
        let (name, report) = completed.recv().await.unwrap();
        assert_eq!(name, "primary");
        assert_eq!(report.claimed, 1);
        assert!(!report.has_more_work());
        assert_custody(&primary, held_job, held.id(), JobStatus::Completed, 1).await;
        assert!(attempts.recv().await.is_none());
        println!("{primary_name}: unlocked row settled on attempt one; no work remained");
    };
    let (result, ()) = timeout(WAIT, async { tokio::join!(host.run(), observe) })
        .await
        .unwrap();
    result.unwrap();
    primary_pool.close().await;
    ancillary_pool.close().await;
}
