//! Real PostgreSQL quota admission through two independently running Hosts.
#![allow(clippy::unwrap_used)]

use std::future::Future;
use std::io::Read;
use std::num::NonZeroU32;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, FixedOffset, TimeDelta, Utc};
use raddle::RuntimeBuilder;
use raddle::wire::{Envelope, WireMessage};
use raddle_host::Host;
use raddle_messaging::effects::HandlerOutput;
use raddle_messaging::scoped::{LocalOnlyFlush, ScopedHandler};
use raddle_messaging::{
    BoxFuture, BusBuilder, BusError, DurableEndpoint, EndpointPolicies, IngressError, JsonIngress,
    MessageBus, MessageContext, PolicyQueueBuilder, SharedRateLimits, TrustedOrigin,
};
use raddle_policies::{Quota, ReplaySafety, ScopedQuotas};
use raddle_postgres::rate_limits::{RateLimitBucket, RateLimitStore};
use raddle_postgres::{RetryPolicy, Scope, Store};
use serde::{Deserialize, Serialize};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{ConnectOptions, PgPool};
use uuid::Uuid;

const CAPPED: &str = "weighted";
const SCHEDULED: &str = "scheduled";
const NEIGHBOR: &str = "neighbor";
const WINDOW: Duration = Duration::from_secs(30);
const QUOTA_DEADLINE: Duration = Duration::from_secs(5);

#[derive(Serialize, Deserialize)]
struct Work(i32);

impl WireMessage for Work {
    const NAME: &'static str = "test.shared-quota";
    const VERSION: u32 = 1;
}

struct Handler;

impl ScopedHandler<Work> for Handler {
    type Resources = ();
    type Reply = ();
    type Error = sqlx::Error;

    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async { Ok(()) })
    }

    fn handle<'a>(
        &'a self,
        work: &'a Work,
        _: &'a mut (),
        scope: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<HandlerOutput<(), ()>, Self::Error>> {
        Box::pin(async move {
            sqlx::query("INSERT INTO quota_fixture_effects (value, process_id) VALUES ($1, $2)")
                .bind(work.0)
                .bind(i64::from(std::process::id()))
                .execute(scope.connection())
                .await?;
            Ok(HandlerOutput::reply(()))
        })
    }
}

fn units(value: u32) -> NonZeroU32 {
    NonZeroU32::new(value).unwrap()
}

fn origin() -> TrustedOrigin {
    TrustedOrigin::authenticated("tenant", "authenticated-peer", None).unwrap()
}

fn listener(host: &mut Host, store: &Store, alias: &str, policies: EndpointPolicies) {
    let mut endpoint =
        DurableEndpoint::new(store.clone(), alias, 1, RetryPolicy::default()).unwrap();
    endpoint.policies(policies).unwrap();
    endpoint
        .handle_policy::<Work, _>(
            Arc::new(Handler),
            Arc::new(LocalOnlyFlush),
            ReplaySafety::Transactional,
        )
        .unwrap();
    endpoint.attach(host, Duration::from_millis(25)).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "launched by the shared quota integration fixture"]
async fn shared_quota_host_process() {
    let Ok(label) = std::env::var("RADDLE_QUOTA_CHILD") else {
        return;
    };
    let options: PgConnectOptions = std::env::var("RADDLE_QUOTA_DATABASE")
        .unwrap()
        .parse()
        .unwrap();
    let boundary: DateTime<Utc> = std::env::var("RADDLE_QUOTA_BOUNDARY")
        .unwrap()
        .parse()
        .unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect_with(options.clone())
        .await
        .unwrap();
    let quota_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect_with(options.application_name(&label))
        .await
        .unwrap();
    let mut quotas =
        SharedRateLimits::new(RateLimitStore::new(quota_pool), "fixture", QUOTA_DEADLINE).unwrap();
    quotas.endpoint(CAPPED, WINDOW, units(3), units(2)).unwrap();
    // A business-hours change expressed in local civil time. For the
    // fixture it happens at the same instant as the endpoint's UTC rollover.
    let zone = FixedOffset::west_opt(7 * 3_600).unwrap();
    let business_start = boundary.with_timezone(&zone).naive_local();
    quotas
        .message_schedule::<Work>(units(1), move |db_now| {
            let limit = if db_now.with_timezone(&zone).naive_local() < business_start {
                units(1)
            } else {
                units(4)
            };
            RateLimitBucket::aligned(db_now, WINDOW, limit)
        })
        .unwrap();
    let quotas = Arc::new(quotas);
    let mut host = Host::new(Duration::from_secs(8)).unwrap();
    let store = Store::new(pool.clone());
    for alias in [CAPPED, SCHEDULED] {
        listener(
            &mut host,
            &store,
            alias,
            EndpointPolicies::new(Default::default()).with_shared_rate_limits(Arc::clone(&quotas)),
        );
    }
    listener(
        &mut host,
        &store,
        NEIGHBOR,
        EndpointPolicies::new(Default::default()),
    );
    let control = host.handle();
    let mut task = tokio::spawn(host.run());
    until("child Host readiness", Duration::from_secs(8), || async {
        control.snapshot().ready
    })
    .await;
    sqlx::query("INSERT INTO quota_fixture_hosts (label, process_id) VALUES ($1, $2)")
        .bind(&label)
        .bind(i64::from(std::process::id()))
        .execute(&pool)
        .await
        .unwrap();
    let stop = tokio::task::spawn_blocking(|| std::io::stdin().read(&mut [0]).unwrap());
    tokio::select! {
        result = &mut task => panic!("Host exited before its stop request: {result:?}"),
        result = stop => { assert_eq!(result.unwrap(), 0); }
    }
    control.shutdown();
    tokio::time::timeout(Duration::from_secs(9), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

struct OwnedHost(Child);

impl OwnedHost {
    fn start(pool: &PgPool, label: &str, boundary: DateTime<Utc>) -> Self {
        Self(
            Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "shared_quota_host_process",
                    "--ignored",
                    "--nocapture",
                ])
                .env("RADDLE_QUOTA_CHILD", label)
                .env("RADDLE_QUOTA_BOUNDARY", boundary.to_rfc3339())
                .env(
                    "RADDLE_QUOTA_DATABASE",
                    pool.connect_options().to_url_lossy().as_str(),
                )
                .stdin(Stdio::piped())
                .spawn()
                .unwrap(),
        )
    }

    async fn stop(mut self) {
        drop(self.0.stdin.take());
        until("child Host joined stop", Duration::from_secs(10), || {
            let status = self.0.try_wait().unwrap();
            std::future::ready(status.is_some_and(|status| {
                assert!(status.success());
                true
            }))
        })
        .await;
    }
}

impl Drop for OwnedHost {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

async fn until<F, Fut>(step: &str, bound: Duration, mut condition: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    tokio::time::timeout(bound, async {
        while !condition().await {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("deadline waiting for {step}"));
}

async fn ready_hosts(pool: &PgPool, count: i64) {
    until(
        "independent Host processes",
        Duration::from_secs(10),
        || async {
            sqlx::query_scalar::<_, i64>(
                "SELECT count(DISTINCT process_id) FROM quota_fixture_hosts",
            )
            .fetch_one(pool)
            .await
            .unwrap()
                == count
        },
    )
    .await;
}

async fn blocked_quota_processes(pool: &PgPool, count: i64) {
    until(
        "quota queries blocked in PostgreSQL",
        Duration::from_secs(3),
        || async {
            sqlx::query_scalar::<_, i64>(
                "SELECT count(DISTINCT application_name) FROM pg_stat_activity
             WHERE datname=current_database() AND application_name LIKE 'quota-host-%'
               AND state='active' AND wait_event_type='Lock'
               AND query LIKE 'INSERT INTO raddle_rate_limit_windows%'",
            )
            .fetch_one(pool)
            .await
            .unwrap()
                == count
        },
    )
    .await;
}

async fn effects(pool: &PgPool, min: i32, max: i32) -> Vec<(i32, i64)> {
    sqlx::query_as(
        "SELECT value, process_id FROM quota_fixture_effects WHERE value BETWEEN $1 AND $2 ORDER BY value",
    )
    .bind(min)
    .bind(max)
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn deferred(pool: &PgPool, alias: &str, code: &str) -> Option<(Uuid, DateTime<Utc>, i64)> {
    sqlx::query_as(
        "SELECT j.message_id, j.available_at, COALESCE(p.handling,0)
           FROM raddle_jobs j LEFT JOIN raddle_policy_attempts p ON p.job_id=j.id
          WHERE j.destination=$1 AND j.last_error=$2 AND j.status='ready' AND j.owner IS NULL",
    )
    .bind(alias)
    .bind(code)
    .fetch_optional(pool)
    .await
    .unwrap()
}

async fn receive(bus: &MessageBus, work: i32) -> Uuid {
    let envelope = Envelope::encode(&Work(work)).unwrap();
    bus.receive(
        &JsonIngress::new(Default::default()),
        &envelope.to_vec().unwrap(),
        origin(),
        Utc::now(),
        true,
    )
    .await
    .unwrap();
    envelope.id()
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires a disposable PostgreSQL server via DATABASE_URL"]
async fn two_processes_share_weighted_quota_and_join_durable_retry_after_rollover(pool: PgPool) {
    let quota = RateLimitStore::new(pool.clone());
    quota.provision().await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE quota_fixture_effects (value integer PRIMARY KEY, process_id bigint NOT NULL);
         CREATE TABLE quota_fixture_hosts (label text PRIMARY KEY, process_id bigint NOT NULL);",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    for alias in [CAPPED, SCHEDULED, NEIGHBOR] {
        builder.durable(alias, Store::new(pool.clone())).unwrap();
    }
    builder.route::<Work>(CAPPED).unwrap();
    let bus = builder.build();

    let now = quota.now().await.unwrap();
    let width = i64::try_from(WINDOW.as_secs()).unwrap();
    let mut boundary =
        DateTime::from_timestamp((now.timestamp().div_euclid(width) + 1) * width, 0).unwrap();
    if boundary - now < TimeDelta::seconds(20) {
        boundary += TimeDelta::seconds(width);
    }
    let first = OwnedHost::start(&pool, "quota-host-a", boundary);
    let second = OwnedHost::start(&pool, "quota-host-b", boundary);
    ready_hosts(&pool, 2).await;
    until("start of first quota window", WINDOW, || async {
        quota.now().await.unwrap() >= boundary - TimeDelta::seconds(width)
    })
    .await;
    assert!(quota.now().await.unwrap() < boundary - TimeDelta::seconds(10));

    // Force both OS processes to reach the same pending database write,
    // then let PostgreSQL admit one whole weight-two request at limit three.
    let mut locked = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE raddle_rate_limit_windows IN SHARE MODE")
        .execute(&mut *locked)
        .await
        .unwrap();
    let messages = [receive(&bus, 1).await, receive(&bus, 2).await];
    blocked_quota_processes(&pool, 2).await;
    assert!(effects(&pool, 1, 2).await.is_empty());
    locked.commit().await.unwrap();
    until("persisted quota denial", Duration::from_secs(4), || async {
        deferred(&pool, CAPPED, "policy-rate-limited")
            .await
            .is_some()
            && effects(&pool, 1, 2).await.len() == 1
    })
    .await;
    let (loser, due, attempts) = deferred(&pool, CAPPED, "policy-rate-limited")
        .await
        .unwrap();
    assert!(messages.contains(&loser));
    assert_eq!((due, attempts), (boundary, 0));
    assert_eq!(
        sqlx::query_as::<_, (i64, String)>(
            "SELECT permit_limit, requested::text FROM raddle_rate_limit_windows
             WHERE scope_key=convert_to('raddle:v1:fixture:endpoint:weighted','UTF8')",
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        (3, "4".into()),
    );
    assert_eq!(
        sqlx::query_scalar::<_, DateTime<Utc>>(
            "SELECT paused_until FROM raddle_endpoint_policy_pauses WHERE destination=$1",
        )
        .bind(CAPPED)
        .fetch_one(&pool)
        .await
        .unwrap(),
        due,
    );
    println!(
        "two blocked Host processes: one weight-two commit, requested=4/limit=3, loser={loser} due={due} attempts=0"
    );

    for (alias, value) in [(SCHEDULED, 10), (SCHEDULED, 11), (NEIGHBOR, 20)] {
        bus.send_to(alias, &Work(value), origin()).await.unwrap();
    }
    until(
        "independent endpoint and time-of-day rule",
        Duration::from_secs(4),
        || async {
            effects(&pool, 20, 20).await.len() == 1
                && effects(&pool, 10, 11).await.len() == 1
                && deferred(&pool, SCHEDULED, "policy-rate-limited")
                    .await
                    .is_some()
        },
    )
    .await;
    let (_, scheduled_due, scheduled_attempts) = deferred(&pool, SCHEDULED, "policy-rate-limited")
        .await
        .unwrap();
    assert_eq!((scheduled_due, scheduled_attempts), (boundary, 0));
    assert!(quota.now().await.unwrap() < due);
    tokio::join!(first.stop(), second.stop());

    let successor = OwnedHost::start(&pool, "quota-host-successor", boundary);
    ready_hosts(&pool, 3).await;
    let successor_pid = i64::from(successor.0.id());
    until(
        "durable retries after real database-clock rollover",
        WINDOW,
        || async {
            effects(&pool, 1, 2).await.len() == 2 && effects(&pool, 10, 11).await.len() == 2
        },
    )
    .await;
    assert!(
        effects(&pool, 1, 2)
            .await
            .iter()
            .any(|&(_, pid)| pid == successor_pid)
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT p.handling FROM raddle_jobs j JOIN raddle_policy_attempts p
             ON p.job_id=j.id WHERE j.message_id=$1",
        )
        .bind(loser)
        .fetch_one(&pool)
        .await
        .unwrap(),
        1,
    );
    assert_eq!(
        sqlx::query_as::<_, (i64, String)>(
            "SELECT permit_limit, requested::text FROM raddle_rate_limit_windows
             WHERE scope_key=convert_to('raddle:v1:fixture:message:test.shared-quota:1','UTF8')",
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        (4, "1".into()),
    );
    println!(
        "one denied delivery survived both original Host stops and entered its handler after rollover"
    );

    // A quota store round-trip that never confirms admission also retries
    // without entering application code or pausing an unrelated listener.
    let mut locked = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE raddle_rate_limit_windows IN SHARE MODE")
        .execute(&mut *locked)
        .await
        .unwrap();
    bus.send_to(SCHEDULED, &Work(12), origin()).await.unwrap();
    blocked_quota_processes(&pool, 1).await;
    bus.send_to(NEIGHBOR, &Work(21), origin()).await.unwrap();
    until(
        "neighbor during quota outage",
        Duration::from_secs(3),
        || async { effects(&pool, 21, 21).await.len() == 1 },
    )
    .await;
    until(
        "pre-entry store outage deferred",
        QUOTA_DEADLINE + Duration::from_secs(2),
        || async { deferred(&pool, SCHEDULED, "policy-retry").await.is_some() },
    )
    .await;
    let (_, retry, attempts) = deferred(&pool, SCHEDULED, "policy-retry").await.unwrap();
    assert_eq!(attempts, 0);
    assert!(retry > quota.now().await.unwrap());
    assert!(effects(&pool, 12, 12).await.is_empty());
    locked.rollback().await.unwrap();
    until("quota store restored", Duration::from_secs(8), || async {
        effects(&pool, 12, 12).await == [(12, successor_pid)]
    })
    .await;
    successor.stop().await;
}

#[tokio::test]
async fn external_rate_limited_ingress_refuses_a_volatile_inbox() {
    let mut quotas = ScopedQuotas::default();
    quotas
        .endpoint(
            "volatile".into(),
            Quota::fixed_window_utc(1, WINDOW).unwrap(),
        )
        .unwrap();
    let policies = EndpointPolicies::new(Default::default()).with_quotas(Arc::new(quotas));
    let builder = PolicyQueueBuilder::new("volatile", 4, Duration::from_secs(1), policies).unwrap();
    let (queue, _runner) = builder.build().unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.policy_queue(queue.clone()).unwrap();
    builder.route::<Work>("volatile").unwrap();
    let bus = builder.build();
    let envelope = Envelope::encode(&Work(1)).unwrap();
    assert!(matches!(
        bus.receive(
            &JsonIngress::new(Default::default()),
            &envelope.to_vec().unwrap(),
            origin(),
            Utc::now(),
            true
        )
        .await,
        Err(IngressError::Admission(BusError::Invalid(
            "rate-limited external listener requires a durable inbox"
        )))
    ));
    let bound = bus.receiving_endpoint("volatile", origin()).unwrap();
    assert!(matches!(
        bound.dispatch(envelope).await,
        Err(BusError::Invalid(
            "rate-limited external listener requires a durable inbox"
        ))
    ));
    assert!(queue.deliveries().unwrap().is_empty());
    // Storeless local sends keep their explicit lightweight custody path.
    bus.send(&Work(2), origin()).await.unwrap();

    let store = RateLimitStore::new(
        PgPoolOptions::new()
            .connect_lazy("postgresql://localhost/unused")
            .unwrap(),
    );
    let quotas = SharedRateLimits::new(store, "fixture", QUOTA_DEADLINE).unwrap();
    let policies =
        EndpointPolicies::new(Default::default()).with_shared_rate_limits(Arc::new(quotas));
    assert!(PolicyQueueBuilder::new("volatile", 4, Duration::from_secs(1), policies).is_err());
}
