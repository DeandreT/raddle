//! Durable delivery through ordinary PostgreSQL workers and native TCP.
#![allow(clippy::unwrap_used)]

use std::net::Ipv4Addr;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_host::{Host, PollSettings, RestartPolicy, postgres_outbox, postgres_worker};
use raddle_postgres::{
    Delivery, DeliveryKind, Error, HandlerFailure, JobStatus, OutboxWorker, RetryPolicy,
    ScheduledMessageQuery, Store, Worker,
};
use raddle_tcp::{Consumer, Delivery as Disposition, Endpoint, Limits, Peer, Publisher, Receiver};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::time::{sleep, timeout};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const TENANT: &str = "scheduled-tenant";
const LOCAL: &str = "scheduled-local";
const REMOTE: &str = "scheduled-remote";
const INBOX: &str = "scheduled-inbox";
const JOIN: Duration = Duration::from_secs(5);
const WAIT: Duration = Duration::from_secs(15);

#[derive(Serialize, Deserialize)]
struct Work(Uuid);

impl WireMessage for Work {
    const NAME: &'static str = "test.hosted-schedule";
    const VERSION: u32 = 1;
}

struct Inbox(Store);

impl Inbox {
    async fn accept_custody(&self, envelope: &Envelope) -> Result<(), Error> {
        let now = Utc::now();
        let mut scope = self.0.begin().await?;
        scope
            .stage_received(
                "configured-tcp-sender",
                TENANT,
                envelope,
                &[Delivery::new(DeliveryKind::Local, INBOX, now)],
            )
            .await?;
        scope.commit(now).await
    }
}

impl Consumer for Inbox {
    async fn accept(&self, _: Peer, envelope: Envelope) -> Disposition {
        match self.accept_custody(&envelope).await {
            Ok(()) => Disposition::Accepted,
            Err(_) => Disposition::Retry,
        }
    }
}

async fn member_store(pool: &PgPool, schema: &'static str) -> (PgPool, Store) {
    let member = PgPoolOptions::new()
        .after_connect(move |connection, _| {
            Box::pin(async move {
                sqlx::query("SELECT set_config('search_path', $1, false)")
                    .bind(schema)
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let store = Store::new(member.clone());
    store.migrate().await.unwrap();
    sqlx::query(
        "CREATE TABLE scheduled_effect (id uuid PRIMARY KEY, worked_at timestamptz NOT NULL)",
    )
    .execute(&member)
    .await
    .unwrap();
    (member, store)
}

fn attach_handler(host: &mut Host, store: &Store, endpoint: &'static str, poll: PollSettings) {
    let mut worker = Worker::new(store.clone(), RetryPolicy::default());
    worker
        .handle::<Work, _>(endpoint, Codecs::default(), |message, scope| {
            Box::pin(async move {
                sqlx::query("INSERT INTO scheduled_effect VALUES ($1, clock_timestamp())")
                    .bind(message.0)
                    .execute(scope.connection())
                    .await
                    .map_err(|_| HandlerFailure::Retry)?;
                Ok(())
            })
        })
        .unwrap();
    let worker = Arc::new(worker);
    host.service(endpoint, RestartPolicy::NEVER, move |context| {
        let worker = Arc::clone(&worker);
        async move { postgres_worker(&worker, poll, context).await }
    })
    .unwrap();
}

#[sqlx::test(migrations = false)]
#[ignore = "requires a disposable PostgreSQL database and loopback TCP"]
async fn recovered_tcp_work_commits_before_its_cascade_returns_to_origin(pool: PgPool) {
    sqlx::raw_sql("CREATE SCHEMA sender; CREATE SCHEMA receiver;")
        .execute(&pool)
        .await
        .unwrap();
    let (sender_pool, sender) = member_store(&pool, "sender").await;
    let (receiver_pool, receiving) = member_store(&pool, "receiver").await;
    let limits = Limits::default();
    let initial = Receiver::bind((Ipv4Addr::LOCALHOST, 0).into(), limits)
        .await
        .unwrap();
    let address = initial.local_addr().unwrap();
    let consumer = Arc::new(Inbox(receiving.clone()));
    let stop = CancellationToken::new();
    let initial_task = tokio::spawn(initial.run(Arc::clone(&consumer), stop.clone()));
    drop(tokio::net::TcpStream::connect(address).await.unwrap());
    stop.cancel();
    timeout(JOIN, initial_task).await.unwrap().unwrap().unwrap();

    let publisher = Publisher::try_new(
        [(
            REMOTE.to_owned(),
            Endpoint::try_new("127.0.0.1", address.port()).unwrap(),
        )]
        .into(),
        limits,
    )
    .unwrap();
    let poll = PollSettings::new(4, Duration::from_millis(25)).unwrap();
    let retry = Duration::from_secs(2);
    let policy = RetryPolicy::try_new(retry, retry, retry).unwrap();
    let outbox = Arc::new(OutboxWorker::new(sender.clone(), publisher, policy));
    let mut sender_host = Host::new(JOIN).unwrap();
    sender_host
        .service(REMOTE, RestartPolicy::NEVER, move |context| {
            let outbox = Arc::clone(&outbox);
            async move { postgres_outbox(&outbox, poll, context).await }
        })
        .unwrap();
    let sending = sender_host.handle();
    let sender_task = tokio::spawn(sender_host.run());
    let work_id = Uuid::new_v4();
    let original = Envelope::encode(&Work(work_id)).unwrap();
    let message_id = original.id();
    let mut scope = sender.begin().await.unwrap();
    let job_id = scope
        .stage(
            "origin",
            TENANT,
            &original,
            &[Delivery::new(DeliveryKind::Remote, REMOTE, Utc::now())],
        )
        .await
        .unwrap()[0];
    scope.commit(Utc::now()).await.unwrap();
    let pending = timeout(WAIT, async {
        loop {
            let job = sender.inspect(TENANT, job_id).await.unwrap().unwrap();
            if job.status == JobStatus::Ready && job.attempts > 0 {
                break job;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(pending.message_id, message_id);
    assert_eq!(pending.last_error.as_deref(), Some("publish-failed"));
    let outgoing: Vec<Vec<u8>> = sqlx::query_scalar(
        "SELECT envelope FROM raddle_jobs WHERE kind='remote' AND status='ready'",
    )
    .fetch_all(&sender_pool)
    .await
    .unwrap();
    assert_eq!(outgoing, [original.to_vec().unwrap()]);
    let before: i64 = sqlx::query_scalar("SELECT count(*) FROM raddle_jobs")
        .fetch_one(&receiver_pool)
        .await
        .unwrap();
    assert_eq!(before, 0);

    let replacement = Receiver::bind(address, limits).await.unwrap();
    let stop = CancellationToken::new();
    let receiver_task = tokio::spawn(replacement.run(consumer, stop.clone()));
    let confirmed = timeout(WAIT, async {
        loop {
            let job = sender.inspect(TENANT, job_id).await.unwrap().unwrap();
            if job.status == JobStatus::Completed {
                break job;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    sending.shutdown();
    stop.cancel();
    timeout(JOIN, sender_task).await.unwrap().unwrap().unwrap();
    timeout(JOIN, receiver_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let confirmed = confirmed.unwrap();
    assert_eq!(confirmed.message_id, message_id);
    assert!(confirmed.attempts > pending.attempts);
    let custody: Vec<(Uuid, String)> = sqlx::query_as(
        "SELECT message_id,status FROM raddle_jobs WHERE tenant=$1 AND destination=$2",
    )
    .bind(TENANT)
    .bind(INBOX)
    .fetch_all(&receiver_pool)
    .await
    .unwrap();
    assert_eq!(custody, [(message_id, "ready".to_owned())]);
    let unhandled: i64 = sqlx::query_scalar("SELECT count(*) FROM scheduled_effect")
        .fetch_one(&receiver_pool)
        .await
        .unwrap();
    assert_eq!(unhandled, 0);

    // The application write and the return message share the handler transaction.
    let mut worker = Worker::new(receiving.clone(), RetryPolicy::default());
    worker
        .handle::<Work, _>(INBOX, Codecs::default(), move |work, scope| {
            Box::pin(async move {
                assert_eq!(scope.envelope().unwrap().unwrap().id(), message_id);
                sqlx::query("INSERT INTO scheduled_effect VALUES ($1, clock_timestamp())")
                    .bind(work.0)
                    .execute(scope.connection())
                    .await
                    .unwrap();
                let cascade = Envelope::encode(&Applied(work.0))
                    .unwrap()
                    .correlated(message_id, message_id)
                    .unwrap();
                scope
                    .stage(
                        "application",
                        TENANT,
                        &cascade,
                        &[Delivery::new(DeliveryKind::Remote, "origin", Utc::now())],
                    )
                    .await
                    .unwrap();
                Ok(())
            })
        })
        .unwrap();
    assert_eq!(worker.run_once(1).await.unwrap(), 1);
    assert_eq!(worker.run_once(1).await.unwrap(), 0);
    let effects: Vec<Uuid> = sqlx::query_scalar("SELECT id FROM scheduled_effect")
        .fetch_all(&receiver_pool)
        .await
        .unwrap();
    assert_eq!(effects, [work_id]);

    let origin = Receiver::bind((Ipv4Addr::LOCALHOST, 0).into(), limits)
        .await
        .unwrap();
    let endpoint = Endpoint::try_new("127.0.0.1", origin.local_addr().unwrap().port()).unwrap();
    let publisher = Publisher::try_new([("origin".to_owned(), endpoint)].into(), limits).unwrap();
    let stop = CancellationToken::new();
    let task = tokio::spawn(origin.run(Arc::new(Inbox(sender.clone())), stop.clone()));
    let returns = OutboxWorker::new(receiving, publisher, policy);
    assert_eq!(returns.run_once_for("origin", 1).await.unwrap(), 1);
    stop.cancel();
    timeout(JOIN, task).await.unwrap().unwrap().unwrap();
    let mut at_origin = Worker::new(sender, RetryPolicy::default());
    at_origin
        .handle::<Applied, _>(INBOX, Codecs::default(), move |applied, scope| {
            Box::pin(async move {
                let envelope = scope.envelope().unwrap().unwrap();
                assert_ne!(envelope.id(), message_id);
                assert_eq!(envelope.causation_id(), Some(message_id));
                assert_eq!(envelope.correlation_id(), Some(message_id));
                assert_eq!(applied.0, work_id);
                Ok(())
            })
        })
        .unwrap();
    assert_eq!(at_origin.run_once(4).await.unwrap(), 1);
    let returned: Vec<String> =
        sqlx::query_scalar("SELECT status FROM raddle_jobs WHERE kind='local'")
            .fetch_all(&sender_pool)
            .await
            .unwrap();
    assert_eq!(returned, ["completed"]);
}

#[derive(Serialize, Deserialize)]
struct Applied(Uuid);

impl WireMessage for Applied {
    const NAME: &'static str = "test.work-applied";
    const VERSION: u32 = 1;
}

#[sqlx::test(migrations = false)]
#[ignore = "requires a disposable PostgreSQL database"]
async fn hosted_due_work_leaves_both_future_bookings_intact(pool: PgPool) {
    let (pool, store) = member_store(&pool, "public").await;
    let mut host = Host::new(JOIN).unwrap();
    attach_handler(
        &mut host,
        &store,
        LOCAL,
        PollSettings::new(4, Duration::from_millis(25)).unwrap(),
    );
    let handle = host.handle();
    let mut scope = store.begin().await.unwrap();
    let now: DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(scope.connection())
        .await
        .unwrap();
    let due = now + TimeDelta::seconds(5);
    let future = now + TimeDelta::hours(2);
    let mut bookings = Vec::new();
    for at in [future, due, future] {
        let id = Uuid::new_v4();
        let wire = Envelope::encode(&Work(id)).unwrap();
        let job = scope
            .stage_scheduled(
                "origin",
                TENANT,
                &wire,
                &[Delivery::new(DeliveryKind::Local, LOCAL, at)],
            )
            .await
            .unwrap()[0];
        bookings.push((job, wire.id(), id));
    }
    scope.commit(Utc::now()).await.unwrap();
    let query = ScheduledMessageQuery::default();
    let before = store.scheduled_messages(TENANT, &query).await.unwrap();
    assert_eq!(before.total_count, 3);
    for &(job, message, _) in &bookings {
        assert!(
            before
                .items
                .iter()
                .any(|row| (row.id, row.message_id) == (job, message))
        );
    }
    let effects =
        || sqlx::query_as::<_, (Uuid, DateTime<Utc>)>("SELECT id, worked_at FROM scheduled_effect");
    assert!(effects().fetch_all(&pool).await.unwrap().is_empty());
    let task = tokio::spawn(host.run());
    let budget = Duration::from_secs(60);
    let received = timeout(budget, async {
        loop {
            if let Some(effect) = effects().fetch_optional(&pool).await.unwrap() {
                break effect;
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    let remaining = timeout(budget, async {
        loop {
            let page = store.scheduled_messages(TENANT, &query).await.unwrap();
            if page.total_count == 2 {
                break page;
            }
            sleep(Duration::from_millis(250)).await;
        }
    })
    .await;
    handle.shutdown();
    timeout(JOIN, task).await.unwrap().unwrap().unwrap();
    let effect = received.unwrap();
    assert_eq!(effect.0, bookings[1].2);
    assert!(effect.1 >= due);
    assert_eq!(effects().fetch_all(&pool).await.unwrap(), [effect]);
    let page = remaining.unwrap();
    for &(job, message, _) in &[bookings[0], bookings[2]] {
        assert!(
            page.items
                .iter()
                .any(|row| (row.id, row.message_id) == (job, message))
        );
        assert_eq!(
            store.inspect(TENANT, job).await.unwrap().unwrap().attempts,
            0
        );
    }
    assert_eq!(
        store
            .inspect(TENANT, bookings[1].0)
            .await
            .unwrap()
            .unwrap()
            .status,
        JobStatus::Completed
    );
}
