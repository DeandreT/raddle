//! Configured competing cron Hosts and one fenced retry of an unroutable occurrence.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use raddle::{transport::TransportError, wire::WireMessage};
use raddle_host::{Application, ApplicationBuilder, RestartPolicy};
use raddle_policies::{Action, ErrorFilter, Jitter, Plan, PolicySet, Rule, Step, Tail};
use raddle_postgres::{
    CronSchedule, Delivery, DeliveryKind, JobStatus, OutboxWorker, RecurringSchedule,
    RecurringScheduler, RetryPolicy, ScheduleKey, SendingPolicies, Store,
};
use raddle_rabbitmq::{Connection, ManagedResource, Queue, Route, Topology};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::sync::mpsc;
use uuid::Uuid;

const TENANT: &str = "tenant";
const DESTINATION: &str = "reminders";
const WAIT: Duration = Duration::from_secs(15);
const RETRY_DELAY: Duration = Duration::from_secs(5);

#[derive(Deserialize, Serialize)]
struct Reminder;
impl WireMessage for Reminder {
    const NAME: &'static str = "test.recurring-broker-route-retry";
    const VERSION: u32 = 1;
}

async fn configured_host(
    store: Store,
    definition: RecurringSchedule,
    before: DateTime<Utc>,
    scheduled: mpsc::UnboundedSender<u32>,
) -> Application {
    let mut application = ApplicationBuilder::new(WAIT).unwrap();
    application.include_async("recurring-cadence", move |config| {
        Box::pin(async move {
            let mut registration = store.begin().await?;
            registration.register_recurring(&definition).await?;
            registration.commit(before).await?;
            config
                .host
                .cluster_service("scheduler", RestartPolicy::NEVER, move |_| {
                    let scheduler = RecurringScheduler::new(store.clone());
                    let scheduled = scheduled.clone();
                    async move {
                        let pass = scheduler.run_at(1, 1, before).await.unwrap();
                        assert!(pass.failures.is_empty());
                        scheduled.send(pass.occurrences).unwrap();
                        Ok(())
                    }
                })?;
            Ok(())
        })
    });
    application.build(|_| Ok(())).await.unwrap()
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL and RabbitMQ"]
async fn configured_cron_hosts_share_one_occurrence_that_retries_after_a_broker_route_is_added(
    pool: PgPool,
) {
    let peer = PgPool::connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    let seed = Utc::now() - TimeDelta::days(2);
    let cron = CronSchedule::new("@daily", Some("UTC")).unwrap();
    let due = cron.next_after(seed).unwrap().unwrap();
    let before = due - TimeDelta::seconds(1);
    let key = ScheduleKey::new(TENANT, "configured", "daily").unwrap();
    let definition = || {
        RecurringSchedule::cron(
            key.clone(),
            seed,
            cron.clone(),
            &Reminder,
            &[Delivery::new(DeliveryKind::Remote, DESTINATION, due)],
        )
        .unwrap()
        .prescheduled()
        .unwrap()
    };
    let (scheduled, mut observations) = mpsc::unbounded_channel();
    let first = configured_host(store.clone(), definition(), before, scheduled.clone()).await;
    let second = configured_host(Store::new(peer.clone()), definition(), before, scheduled).await;
    let (first_result, second_result) = tokio::join!(first.host.run(), second.host.run());
    first_result.unwrap();
    second_result.unwrap();
    let mut counts = [
        observations.recv().await.unwrap(),
        observations.recv().await.unwrap(),
    ];
    counts.sort_unstable();
    assert_eq!(counts, [0, 1]);
    assert!(observations.try_recv().is_err());
    let state = store.recurring_state(&key).await.unwrap().unwrap();
    assert_eq!(state.next_due, Some(due));
    assert_eq!(state.pending_jobs.len(), 1);
    let job = state.pending_jobs[0];
    let original = store.inspect(TENANT, job).await.unwrap().unwrap();
    assert_eq!((original.status, original.attempts), (JobStatus::Ready, 0));

    let connection = Connection::connect(&std::env::var("RADDLE_RABBITMQ_TEST_URI").unwrap())
        .await
        .unwrap()
        .with_identifier_prefix(&format!("cron-retry-{}", Uuid::new_v4().simple()))
        .unwrap();
    let publisher = connection
        .publisher([Route {
            alias: DESTINATION.into(),
            exchange: String::new(),
            routing_key: DESTINATION.into(),
        }])
        .await
        .unwrap();
    // A mandatory send to the known configured name currently has no queue.
    // Opt this endpoint's confirmed rejection into one durable retry.
    let mut rules = PolicySet::default();
    rules.endpoint(
        DESTINATION,
        Rule {
            filter: ErrorFilter::predicate(|error| {
                matches!(error.downcast_ref(), Some(TransportError::Rejected))
            }),
            plan: Plan::new(
                vec![Step::new(Action::Schedule(RETRY_DELAY))],
                Tail::Terminal(Action::DeadLetter),
                Jitter::None,
            )
            .unwrap(),
        },
    );
    let mut policies = SendingPolicies::new(rules);
    policies.register(DESTINATION, None).unwrap();
    let outbox = OutboxWorker::new(store.clone(), publisher, RetryPolicy::default())
        .with_sending_policies(policies);
    assert_eq!(outbox.run_once_for(DESTINATION, 1).await.unwrap(), 1);
    let retry = store.inspect(TENANT, job).await.unwrap().unwrap();
    assert_eq!(
        (retry.message_id, retry.status, retry.attempts),
        (original.message_id, JobStatus::Ready, 1)
    );
    assert_eq!(retry.last_error.as_deref(), Some("publish-rejected"));
    let retry_due: DateTime<Utc> =
        sqlx::query_scalar("SELECT available_at FROM raddle_jobs WHERE id=$1")
            .bind(job)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(retry_due > Utc::now());
    assert_eq!(outbox.run_once_for(DESTINATION, 1).await.unwrap(), 0);

    let topology = Topology::new(
        [],
        [Queue {
            name: DESTINATION.into(),
            durable: true,
        }],
        [],
    )
    .unwrap();
    connection.declare_topology(&topology).await.unwrap();
    tokio::time::sleep(
        (retry_due - Utc::now()).to_std().unwrap_or_default() + Duration::from_millis(50),
    )
    .await;
    assert_eq!(outbox.run_once_for(DESTINATION, 1).await.unwrap(), 1);
    let mut receiver = connection.receiver(DESTINATION, 1).await.unwrap();
    let mut delivery = receiver.receive(WAIT).await.unwrap().unwrap();
    let envelope = delivery.decode().unwrap();
    assert_eq!(
        (envelope.id(), envelope.created_at()),
        (original.message_id, due)
    );
    envelope.decode::<Reminder>().unwrap();
    delivery.complete().await.unwrap();
    assert!(
        receiver
            .receive(Duration::from_millis(100))
            .await
            .unwrap()
            .is_none()
    );
    let committed = store.inspect(TENANT, job).await.unwrap().unwrap();
    assert_eq!(
        (committed.status, committed.attempts),
        (JobStatus::Completed, 2)
    );
    receiver.close().await.unwrap();
    outbox.into_transport().close().await.unwrap();
    connection
        .remove_idle(&topology, ManagedResource::Queue(DESTINATION))
        .await
        .unwrap();
    connection.close().await.unwrap();
    peer.close().await;
    println!(
        "two configured cron Hosts staged one occurrence; missing broker routing retained its due retry and the original envelope was confirmed once after queue declaration"
    );
}
