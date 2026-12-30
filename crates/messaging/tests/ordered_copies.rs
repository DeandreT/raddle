//! Registered, ordered PostgreSQL fanout. All recovery starts from stored rows.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::wire::{Envelope, WireMessage};
use raddle_messaging::composition::{Group, Then};
use raddle_messaging::effects::HandlerOutput;
use raddle_messaging::handler_routing::{
    Custody, DispatchOwners, EndpointOptions, HandlerSet, MultipleHandlerBehavior,
};
use raddle_messaging::routing::{GroupingRule, MessageDeclaration, MessageRole, RoutingConfig};
use raddle_messaging::scoped::{HandleFuture, LocalOnlyFlush, ScopedHandler};
use raddle_messaging::{
    BoxFuture, BusBuilder, JsonIngress, MessageBus, MessageContext, TrustedOrigin,
};
use raddle_postgres::{DeadLetterQuery, FailureDisposition, RetryPolicy, Scope, Store};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
struct Work {
    group: String,
    number: i32,
}

impl WireMessage for Work {
    const NAME: &'static str = "test.ordered-copies";
    const VERSION: u32 = 1;
}

struct Member(&'static str, AtomicBool);
impl ScopedHandler<Work> for Member {
    type Error = sqlx::Error;
    type Reply = ();
    type Resources = ();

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
        context: &'a MessageContext,
    ) -> HandleFuture<'a, (), (), Self::Error> {
        Box::pin(async move {
            let envelope = context.envelope();
            assert_eq!(envelope.headers()["raddle-ordered-handler"], self.0);
            assert_eq!(
                envelope.dispatch().unwrap().group().unwrap().as_str(),
                work.group
            );
            sqlx::query("INSERT INTO effects(g,n,member,copy,original) VALUES ($1,$2,$3,$4,$5)")
                .bind(&work.group)
                .bind(work.number)
                .bind(self.0)
                .bind(envelope.id())
                .bind(envelope.causation_id().unwrap())
                .execute(scope.connection())
                .await?;
            if self.0 == "first"
                && work.number == 1
                && (work.group == "dead"
                    || (work.group == "retry" && self.1.swap(false, Ordering::SeqCst)))
            {
                return Err(sqlx::Error::RowNotFound);
            }
            Ok(HandlerOutput::reply(()))
        })
    }
}

async fn schema(pool: &PgPool) {
    sqlx::query(
        "CREATE TABLE effects(seq bigserial PRIMARY KEY,g text,n integer,member text,
        copy uuid UNIQUE NOT NULL, original uuid NOT NULL, UNIQUE(g,n,member))",
    )
    .execute(pool)
    .await
    .unwrap();
}

fn registered(pool: &PgPool, reject: bool) -> (MessageBus, DispatchOwners) {
    let chain = Then::new(
        Group::new("first", Arc::new(Member("first", AtomicBool::new(true)))),
        Group::new("second", Arc::new(Member("second", AtomicBool::new(false)))),
    );
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    let mut options = EndpointOptions::default().classify(move |_| {
        if reject {
            FailureDisposition::Reject
        } else {
            FailureDisposition::Retry
        }
    });
    options.retry = RetryPolicy::try_new(
        Duration::from_secs(2),
        Duration::from_secs(2),
        Duration::from_secs(10),
    )
    .unwrap();
    let owners = HandlerSet::<Work, _>::new(chain)
        .behavior(MultipleHandlerBehavior::Separated)
        .custody(Custody::Durable)
        .sticky("first", "z-handler")
        .unwrap()
        .sticky("second", "a-handler")
        .unwrap()
        .endpoint_options("z-handler", options)
        .unwrap()
        .register_ordered_durable(
            &mut builder,
            "orders",
            "delivery",
            1,
            Store::new(pool.clone()),
            Arc::new(LocalOnlyFlush),
        )
        .unwrap();
    assert!(
        builder
            .durable("a-handler", Store::new(pool.clone()))
            .is_err()
    );
    (routed(builder), owners)
}

fn routed(builder: BusBuilder) -> MessageBus {
    let mut routing = RoutingConfig::default();
    routing
        .declare(MessageDeclaration::of::<Work>(MessageRole::Handled).unwrap())
        .unwrap();
    routing
        .grouping()
        .rule(GroupingRule::properties(vec!["group".into()]).unwrap())
        .unwrap();
    builder.build_routed(routing).unwrap()
}

fn origin() -> TrustedOrigin {
    TrustedOrigin::authenticated("tenant", "source", None).unwrap()
}

fn work(group: &str, number: i32) -> Work {
    Work {
        group: group.into(),
        number,
    }
}

async fn receive(bus: &MessageBus, input: &Envelope) {
    bus.receive(
        &JsonIngress::new(Default::default()),
        &input.to_vec().unwrap(),
        origin(),
        Utc::now(),
        true,
    )
    .await
    .unwrap();
}

async fn trace(pool: &PgPool, group: &str) -> Vec<String> {
    sqlx::query_scalar("SELECT member || ':' || n::text FROM effects WHERE g=$1 ORDER BY seq")
        .bind(group)
        .fetch_all(pool)
        .await
        .unwrap()
}

async fn step(owners: &DispatchOwners, index: usize) -> usize {
    owners.durable[index].1.run_once().await.unwrap()
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn two_workers_recover_frozen_originals_once_in_each_group(pool: PgPool) {
    use raddle_postgres::grouping::{Grouping, Mode};
    schema(&pool).await;
    let (bus, left) = registered(&pool, false);
    let (_, right) = registered(&pool, false);
    let input = Envelope::encode(&work("east", 1)).unwrap();
    receive(&bus, &input).await;
    receive(&bus, &input).await;
    bus.send(&work("west", 1), origin()).await.unwrap();
    bus.send(&work("east", 2), origin()).await.unwrap();
    bus.send(&work("west", 2), origin()).await.unwrap();
    let store = Store::new(pool.clone());
    let changed = Grouping::ordered_handlers::<Work>(
        "delivery",
        1,
        "orders",
        vec![
            ("second".into(), "a-handler".into()),
            ("first".into(), "z-handler".into()),
        ],
    )
    .unwrap();
    assert!(store.expand_ordered(&changed).await.is_err());
    assert!(
        store
            .claim_grouped_for(
                "z-handler",
                &Grouping::new("delivery", 1, Mode::Direct).unwrap(),
                1,
                Duration::from_secs(5)
            )
            .await
            .is_err()
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM raddle_jobs WHERE ordered_position=0 AND status='ready'"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        4
    );

    // Competing later aliases can expand originals in either order. Even
    // when they win the row locks they cannot run a later member first.
    let counts = tokio::join!(step(&left, 1), step(&right, 1));
    assert_eq!(counts, (0, 0));
    for _ in 0..8 {
        for index in [1, 0] {
            tokio::join!(step(&left, index), step(&right, index));
        }
    }
    for group in ["east", "west"] {
        assert_eq!(
            trace(&pool, group).await,
            ["first:1", "second:1", "first:2", "second:2"]
        );
    }
    receive(&bus, &input).await;
    let rows: (i64, i64, i64, i64) = sqlx::query_as(
        "SELECT count(*),count(DISTINCT message_id),count(*) FILTER (WHERE status='completed'),
         sum(attempts) FROM raddle_jobs",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(rows, (12, 12, 12, 8));
    destination_identity(&pool).await;
}

// Distinct copy IDs alone cannot distinguish the two upstream inbox keys.
// Route the same wire ID to two inputs in ONE immutable route plan.
async fn destination_identity(pool: &PgPool) {
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    let mut receivers = Vec::new();
    for (input, member, alias) in [
        ("east-input", "east-member", "east-copy"),
        ("west-input", "west-member", "west-copy"),
    ] {
        let group = Group::new(member, Arc::new(Member(member, AtomicBool::new(false))));
        receivers.push(
            HandlerSet::<Work, _>::new(group)
                .behavior(MultipleHandlerBehavior::Separated)
                .custody(Custody::Durable)
                .sticky(member, alias)
                .unwrap()
                .register_ordered_durable(
                    &mut builder,
                    input,
                    input,
                    1,
                    Store::new(pool.clone()),
                    Arc::new(LocalOnlyFlush),
                )
                .unwrap(),
        );
    }
    let bus = routed(builder);
    let root = Envelope::encode(&work("identity", 1)).unwrap();
    receive(&bus, &root).await;
    receive(&bus, &root).await;
    for owner in &receivers {
        assert_eq!(step(owner, 0).await, 1);
    }
    receive(&bus, &root).await;
    for owner in &receivers {
        assert_eq!(step(owner, 0).await, 0);
    }
    let rows: Vec<(String,String,String,Uuid)> = sqlx::query_as(
        "SELECT o.destination,c.destination,c.ordered_handler,c.message_id
         FROM raddle_jobs o JOIN raddle_grouping_receipts r ON r.job_id=o.id
         JOIN raddle_jobs c ON c.ordered_sequence=o.sequence AND c.ordered_position=1
         JOIN effects e ON e.original=o.message_id AND e.copy=c.message_id AND e.member=c.ordered_handler
         WHERE o.message_id=$1 AND r.root_id=$1 AND r.destination=o.destination
           AND o.status='completed' AND o.attempts=0 AND c.status='completed' AND c.attempts=1
           AND o.ordered_copies=ARRAY[c.message_id] ORDER BY o.destination")
        .bind(root.id()).fetch_all(pool).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert_ne!(rows[0].3, rows[1].3);
    for ((input, alias, handler, id), side) in rows.into_iter().zip(["east", "west"]) {
        assert_eq!(input, format!("{side}-input"));
        assert_eq!(alias, format!("{side}-copy"));
        assert_eq!(handler, format!("{side}-member"));
        assert_ne!(id, root.id());
    }
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn declaration_order_survives_competing_aliases_and_deferred_retry(pool: PgPool) {
    schema(&pool).await;
    let (bus, owners) = registered(&pool, false);
    let (_, peer) = registered(&pool, false);
    bus.send(&work("retry", 1), origin()).await.unwrap();
    bus.publish(&work("retry", 2), origin()).await.unwrap();
    bus.send(&work("cold", 1), origin()).await.unwrap();
    assert_eq!(step(&peer, 1).await, 0);
    assert_eq!(step(&owners, 0).await, 1);
    // The retry has released the only physical slot. Neither the sibling
    // nor the later original may pass, but a colliding logical group can.
    assert_eq!(step(&peer, 1).await, 0);
    assert_eq!(step(&owners, 0).await, 1);
    assert_eq!(step(&peer, 1).await, 1);
    assert_eq!(trace(&pool, "cold").await, ["first:1", "second:1"]);
    assert!(trace(&pool, "retry").await.is_empty());
    let pending: Vec<i32> = sqlx::query_scalar(
        "SELECT attempts FROM raddle_jobs WHERE grouping_group=convert_to('retry','UTF8')
         AND ordered_position>0 AND status='ready' ORDER BY ordered_sequence,ordered_position",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(pending, [1, 0, 0, 0]);
    sqlx::query("SELECT pg_sleep(GREATEST(0,EXTRACT(EPOCH FROM (available_at-clock_timestamp())))::double precision + 0.01)
        FROM raddle_jobs WHERE status='ready' AND attempts=1").execute(&pool).await.unwrap();
    for _ in 0..2 {
        assert_eq!(step(&owners, 0).await, 1);
        assert_eq!(step(&owners, 0).await, 0);
        assert_eq!(step(&peer, 1).await, 1);
    }
    assert_eq!(
        trace(&pool, "retry").await,
        ["first:1", "second:1", "first:2", "second:2"]
    );
    let counts: (i64,i64,i64) = sqlx::query_as(
        "SELECT count(*), count(DISTINCT message_id), count(*) FILTER(WHERE status='completed') FROM raddle_jobs")
        .fetch_one(&pool).await.unwrap();
    assert_eq!(counts, (9, 9, 9));
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM effects e JOIN raddle_jobs c ON c.message_id=e.copy
         JOIN raddle_jobs o ON o.message_id=e.original AND o.sequence=c.ordered_sequence
         WHERE c.ordered_handler=e.member AND o.ordered_copies[c.ordered_position]=c.message_id"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        6
    );
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn only_failed_copy_is_dead_and_successors_advance(pool: PgPool) {
    schema(&pool).await;
    let (bus, owners) = registered(&pool, true);
    let original = Envelope::encode(&work("dead", 1)).unwrap();
    receive(&bus, &original).await;
    bus.send(&work("dead", 2), origin()).await.unwrap();
    assert_eq!(step(&owners, 0).await, 1);
    assert!(trace(&pool, "dead").await.is_empty());
    assert!(sqlx::query_scalar::<_,bool>(
        "SELECT EXISTS(SELECT FROM raddle_jobs o JOIN raddle_jobs c ON c.ordered_sequence=o.sequence
         WHERE o.message_id=$1 AND o.status='completed' AND c.message_id=o.ordered_copies[1]
         AND c.ordered_handler='first' AND c.status='dead' AND c.attempts=1)")
        .bind(original.id()).fetch_one(&pool).await.unwrap());
    assert_eq!(step(&owners, 1).await, 1);
    assert_eq!(step(&owners, 0).await, 1);
    assert_eq!(step(&owners, 1).await, 1);
    assert_eq!(
        trace(&pool, "dead").await,
        ["second:1", "first:2", "second:2"]
    );
    let dead = Store::new(pool.clone())
        .search_dead_letters(
            "tenant",
            &DeadLetterQuery {
                limit: 10,
                after: 0,
                destination: None,
                contract: None,
                error_code: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(dead.items.len(), 1);
    let failed = &dead.items[0];
    assert_eq!(failed.destination, "z-handler");
    assert_eq!(failed.envelope.headers()["raddle-ordered-handler"], "first");
    assert_ne!(failed.envelope.id(), original.id());
    assert_eq!(failed.envelope.causation_id(), Some(original.id()));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs WHERE status='completed'")
            .fetch_one(&pool)
            .await
            .unwrap(),
        5
    );
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn quota_reserves_every_copy_and_uncertain_commit_blocks_the_group(pool: PgPool) {
    schema(&pool).await;
    let store = Store::new(pool.clone());
    let (bus, owners) = registered(&pool, false);
    store.set_capacity("tenant", 1).await.unwrap();
    assert!(matches!(
        bus.send(&work("uncertain", 1), origin()).await,
        Err(raddle_messaging::BusError::Storage(
            raddle_postgres::Error::Capacity
        ))
    ));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    store.set_capacity("tenant", 4).await.unwrap();
    for n in 1..=2 {
        bus.send(&work("uncertain", n), origin()).await.unwrap();
    }
    assert!(matches!(
        bus.send(&work("extra", 3), origin()).await,
        Err(raddle_messaging::BusError::Storage(
            raddle_postgres::Error::Capacity
        ))
    ));
    sqlx::raw_sql(
        "CREATE FUNCTION uncertain_effect() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RAISE EXCEPTION 'unknown outcome' USING ERRCODE='40003'; END $$;
         CREATE CONSTRAINT TRIGGER uncertain_effect AFTER INSERT ON effects
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION uncertain_effect()",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(step(&owners, 0).await, 1);
    let (_, restart) = registered(&pool, false);
    assert_eq!(step(&restart, 1).await, 0);
    assert_eq!(step(&restart, 0).await, 0);
    assert!(trace(&pool, "uncertain").await.is_empty());
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT count(*) FROM raddle_jobs j
        JOIN raddle_policy_attempts p ON p.job_id=j.id WHERE j.status='active' AND p.uncertain AND j.attempts=1")
        .fetch_one(&pool).await.unwrap(),1);
}

// The child gets only the isolated database location and a crash boundary.
// No envelope, routing receipt or recovery list crosses the process boundary.
#[tokio::test]
#[ignore = "private child of restart_recovers_ordered_copies"]
async fn ordered_process() {
    let socket = std::path::PathBuf::from(std::env::var_os("ORDERED_SOCKET").unwrap());
    assert!(socket.is_absolute());
    let database = std::env::var("ORDERED_DATABASE").unwrap();
    let options = sqlx::postgres::PgConnectOptions::new()
        .application_name(&std::env::var("ORDERED_APP").unwrap())
        .socket(socket)
        .port(std::env::var("ORDERED_PORT").unwrap().parse().unwrap())
        .username(&std::env::var("ORDERED_USER").unwrap())
        .database(&database);
    let pool = PgPool::connect_with(options).await.unwrap();
    let identity: (String, bool) =
        sqlx::query_as("SELECT current_database()::text, inet_client_addr() IS NULL")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(identity, (database, true));
    let (bus, owners) = registered(&pool, false);
    match std::env::var("ORDERED_PHASE").unwrap().as_str() {
        "original" => {
            bus.send(&work("recovery", 1), origin()).await.unwrap();
            std::process::exit(71);
        }
        "partial" => {
            assert!(owners.durable[1].1.run_once().await.is_err());
            std::process::exit(72);
        }
        "expanded" => {
            // Poll the later alias first. Expansion has committed; no copy
            // can have consumed a lease on behalf of the earlier alias.
            assert_eq!(step(&owners, 1).await, 0);
            std::process::exit(73);
        }
        _ => panic!("unknown crash boundary"),
    }
}

async fn interrupt(pool: &PgPool, phase: &str, code: i32) {
    let options = pool.connect_options();
    let app = format!("ordered-{phase}-{}", Uuid::new_v4());
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", "ordered_process", "--nocapture"])
        .env("ORDERED_SOCKET", options.get_socket().unwrap())
        .env("ORDERED_DATABASE", options.get_database().unwrap())
        .env("ORDERED_USER", options.get_username())
        .env("ORDERED_PORT", options.get_port().to_string())
        .env("ORDERED_PHASE", phase)
        .env("ORDERED_APP", &app)
        .spawn()
        .unwrap();
    let end = tokio::time::Instant::now() + Duration::from_secs(30);
    let (status, timed_out) = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break (status, false);
        }
        if tokio::time::Instant::now() >= end {
            let _ = child.kill();
            break (child.wait().unwrap(), true);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    eprintln!(
        "ordered child {phase} pid={} joined={status} timeout={timed_out}",
        child.id()
    );
    tokio::time::timeout(Duration::from_secs(5),async {
        while sqlx::query_scalar::<_,bool>(
            "SELECT EXISTS(SELECT FROM pg_stat_activity WHERE datname=current_database() AND application_name=$1)")
            .bind(&app).fetch_one(pool).await.unwrap() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }).await.unwrap_or_else(|_| panic!("child still owns PostgreSQL sessions: {phase}"));
    assert!(!timed_out, "crash boundary timed out: {phase}");
    assert_eq!(status.code(), Some(code), "{phase}");
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable socket-only PostgreSQL and child processes"]
async fn restart_recovers_ordered_copies(pool: PgPool) {
    schema(&pool).await;
    interrupt(&pool, "original", 71).await;
    let (root, reserved): (Uuid, Vec<Uuid>) = sqlx::query_as(
        "SELECT message_id,ordered_copies FROM raddle_jobs WHERE destination='orders' AND status='ready'")
        .fetch_one(&pool).await.unwrap();
    assert_eq!(reserved.len(), 2);
    assert_ne!(reserved[0], reserved[1]);
    assert!(!reserved.contains(&root));
    // A sequence survives rollback and proves the first INSERT was visible
    // inside the transaction that lost its own backend at the second INSERT.
    sqlx::raw_sql(
        "CREATE SEQUENCE interrupted;
        CREATE FUNCTION interrupt_copy() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          IF NEW.ordered_position=2 AND EXISTS(SELECT FROM raddle_jobs
              WHERE ordered_sequence=NEW.ordered_sequence AND ordered_position=1) THEN
            PERFORM setval('interrupted',pg_backend_pid(),true);
            PERFORM pg_terminate_backend(pg_backend_pid());
          END IF;
          RETURN NEW;
        END $$;
        CREATE TRIGGER interrupt_copy BEFORE INSERT ON raddle_jobs
          FOR EACH ROW EXECUTE FUNCTION interrupt_copy()",
    )
    .execute(&pool)
    .await
    .unwrap();
    interrupt(&pool, "partial", 72).await;
    let backend: i64 = sqlx::query_scalar("SELECT last_value FROM interrupted WHERE is_called")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(backend > 1);
    // Only the local postmaster can reap its backend. Wait for the actual
    // process to disappear, including any zombie interval after disconnect.
    let proc = std::path::PathBuf::from(format!("/proc/{backend}"));
    assert!(std::path::Path::new("/proc/self/stat").is_file());
    tokio::time::timeout(Duration::from_secs(5), async {
        while proc.try_exists().unwrap() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("interrupted backend {backend} was not reaped"));
    eprintln!("ordered interrupted backend {backend} reaped");
    sqlx::query("DROP TRIGGER interrupt_copy ON raddle_jobs")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        sqlx::query_scalar::<_, Vec<Uuid>>(
            "SELECT ordered_copies FROM raddle_jobs WHERE status='ready' AND attempts=0"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        reserved
    );
    interrupt(&pool, "expanded", 73).await;
    let copies: Vec<Uuid> = sqlx::query_scalar(
        "SELECT message_id FROM raddle_jobs WHERE status='ready' AND attempts=0 ORDER BY ordered_position")
        .fetch_all(&pool).await.unwrap();
    assert_eq!(copies, reserved);
    let stored: Vec<(String, String, Uuid)> = sqlx::query_as(
        "SELECT c.destination,c.ordered_handler,c.message_id FROM raddle_jobs o
         JOIN raddle_jobs c ON c.ordered_sequence=o.sequence AND c.ordered_position>0
         WHERE o.message_id=$1 AND o.destination='orders' AND o.status='completed'
           AND o.ordered_copies=$2 AND o.attempts=0 AND c.status='ready'
           AND c.owner IS NULL AND c.lease_until IS NULL AND c.generation=0
           AND o.ordered_copies[c.ordered_position]=c.message_id ORDER BY c.ordered_position",
    )
    .bind(root)
    .bind(&reserved)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        stored,
        [
            ("z-handler".into(), "first".into(), reserved[0]),
            ("a-handler".into(), "second".into(), reserved[1]),
        ]
    );
    let (_, owners) = registered(&pool, false);
    let mut host = raddle_host::Host::new(Duration::from_secs(5)).unwrap();
    for (_, endpoint) in owners.durable.into_iter().rev() {
        endpoint
            .attach(&mut host, Duration::from_millis(20))
            .unwrap();
    }
    let stop = host.handle();
    let task = tokio::spawn(host.run());
    let result = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if trace(&pool, "recovery").await.len() == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    stop.shutdown();
    task.await.unwrap().unwrap();
    result.unwrap();
    assert_eq!(trace(&pool, "recovery").await, ["first:1", "second:1"]);
    assert_eq!(
        sqlx::query_scalar::<_, Uuid>("SELECT copy FROM effects WHERE original=$1 ORDER BY seq")
            .bind(root)
            .fetch_all(&pool)
            .await
            .unwrap(),
        reserved
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM raddle_jobs WHERE status='completed'
        AND attempts=CASE WHEN ordered_position=0 THEN 0 ELSE 1 END"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        3
    );
}
