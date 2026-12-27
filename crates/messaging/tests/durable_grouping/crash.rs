//! Only durable intake retains acknowledged originals across process death.
//! Inline/buffered accumulation can lose already-settled members on exit.
use super::*;
use sqlx::{ConnectOptions, postgres::PgConnectOptions};
use std::path::Path;
use std::process::{self, Child, Command};
use uuid::Uuid;

const QUEUE: &str = "crash-batch";
const CHILD: &str = "crash::batch_owner_process";
const BOUND: Duration = Duration::from_secs(60);

fn grouping() -> Grouping {
    Grouping::new("crash-domain", 1, Mode::Batch).unwrap()
}

async fn fixture_pool() -> PgPool {
    let socket = std::env::var("RADDLE_GROUPED_CRASH_SOCKET").unwrap();
    let database = std::env::var("RADDLE_GROUPED_CRASH_DATABASE").unwrap();
    let user = std::env::var("RADDLE_GROUPED_CRASH_USER").unwrap();
    assert!(Path::new(&socket).is_absolute());
    assert!(!database.trim().is_empty() && !user.trim().is_empty());
    let options = PgConnectOptions::new()
        .socket(socket)
        .port(5432)
        .database(&database)
        .username(&user)
        .disable_statement_logging();
    let pool = PgPool::connect_with(options).await.unwrap();
    let identity: (String, bool) =
        sqlx::query_as("SELECT current_database()::text, inet_client_addr() IS NULL")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(identity, (database, true));
    pool
}

async fn admit(pool: &PgPool, ids: std::ops::RangeInclusive<i32>) {
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder
        .partitioned_batch::<Item>(QUEUE, Store::new(pool.clone()), grouping())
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
    for id in ids {
        let message = Envelope::encode(&Item {
            id,
            group: "orders".into(),
            coalesce: id.to_string(),
        })
        .unwrap();
        ingress(&bus, &message).await;
        // Independent pre-crash receipt, never a source of recovery work.
        let recorded = sqlx::query(
            "INSERT INTO originals SELECT id,message_id,$1 FROM raddle_jobs
             WHERE destination=$2 AND message_id=$3 AND status='ready'",
        )
        .bind(id)
        .bind(QUEUE)
        .bind(message.id())
        .execute(pool)
        .await
        .unwrap();
        assert_eq!(recorded.rows_affected(), 1);
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Pass {
    Execute,
    Partial,
    Replay,
    Finish,
}

async fn run(pool: &PgPool, pass: Pass) {
    let batches = BatchStore::new(pool.clone());
    let groups = grouping();
    // The previous owner's slot connection can close a scheduler turn after
    // its commit. Wait only on empty admission, never repeat a claimed pass.
    let report = loop {
        let report = batches
            .run_grouped_once::<Infallible, _, _>(
                QUEUE,
                &groups,
                Utc::now(),
                TIMEOUT,
                TIMEOUT,
                Utc::now(),
                Isolation::Disabled,
                move |view, scope| {
                    Box::pin(async move {
                        let (expected, attempt): (&[i32], u32) = match pass {
                            Pass::Execute => (&[1, 2, 3], 1),
                            Pass::Partial => (&[1, 2, 3], 2),
                            Pass::Replay => (&[2], 3),
                            Pass::Finish => (&[2], 4),
                        };
                        assert_eq!(view.key().group(), Some("orders"));
                        assert_eq!(view.key().tenant(), "trusted");
                        assert_eq!(view.originals().len(), expected.len());
                        assert_eq!(view.input().len(), expected.len());
                        let mut committed = Vec::new();
                        for (member, &value) in view.originals().iter().zip(expected) {
                            assert_eq!(member.value.decode::<Item>().unwrap().id, value);
                            assert_eq!(member.context.attempt, attempt);
                            let id = member.context.delivery_id;
                            let original: (Uuid, Uuid) = sqlx::query_as(
                                "SELECT delivery,message FROM originals WHERE value=$1",
                            )
                            .bind(value)
                            .fetch_one(scope.connection())
                            .await
                            .unwrap();
                            assert_eq!((id, member.context.id), original);
                            if pass == Pass::Partial && value == 2 {
                                continue;
                            }
                            sqlx::query("INSERT INTO effects VALUES ($1,$2)")
                                .bind(id)
                                .bind(value)
                                .execute(scope.connection())
                                .await
                                .unwrap();
                            committed.push((id, Decision::Commit));
                        }
                        // No unwind, graceful shutdown or settlement of these writes.
                        match pass {
                            Pass::Execute => process::exit(72),
                            Pass::Replay => process::exit(73),
                            _ => Ok(Resolution::named(view.originals(), committed).unwrap()),
                        }
                    })
                },
                |_| false,
            )
            .await
            .unwrap();
        if report.claimed {
            break report;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(report.settlements.len(), 1);
    assert_eq!(
        report.settlements[0].committed.len(),
        if pass == Pass::Partial { 2 } else { 1 }
    );
}

#[tokio::test]
#[ignore = "child only; launched by registered_batch_recovers_only_unsettled_originals_after_process_loss"]
async fn batch_owner_process() {
    let phase = std::env::var("RADDLE_GROUPED_CRASH_PHASE").unwrap();
    assert!(matches!(
        phase.as_str(),
        "accumulate" | "execute" | "replay"
    ));
    let pool = fixture_pool().await;
    if phase == "replay" {
        run(&pool, Pass::Partial).await;
        run(&pool, Pass::Replay).await;
    } else {
        let first = phase == "accumulate";
        admit(&pool, if first { 1..=2 } else { 3..=3 }).await;
        let batch = BatchStore::new(pool.clone())
            .assemble_grouped(
                QUEUE,
                &grouping(),
                Options::new(3, Duration::from_secs(300), 8).unwrap(),
                Utc::now(),
                |_| Ok(None),
            )
            .await
            .unwrap();
        if first {
            assert!(batch.is_none());
            process::exit(71);
        }
        assert!(batch.is_some());
        run(&pool, Pass::Execute).await;
    }
    panic!("child missed its exit boundary");
}

struct Owner(Child);
impl Drop for Owner {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

async fn crash(pool: &PgPool, phase: &str, code: i32) {
    let mut owner = Owner(
        Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", CHILD, "--nocapture"])
            .env("RADDLE_GROUPED_CRASH_PHASE", phase)
            .spawn()
            .unwrap(),
    );
    loop {
        if let Some(status) = owner.0.try_wait().unwrap() {
            assert_eq!(status.code(), Some(code), "{phase}");
            eprintln!("joined {phase} child: exit {code}");
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    if phase != "accumulate" {
        // Wait for backend rollback and the actual DB lease, never rewrite it.
        sqlx::query(
            "SELECT id FROM raddle_batches WHERE destination=$1 AND status='active' FOR UPDATE",
        )
        .bind(QUEUE)
        .fetch_one(pool)
        .await
        .unwrap();
        sqlx::query(
            "SELECT pg_sleep(GREATEST(0,EXTRACT(EPOCH FROM (lease_until-clock_timestamp())))::double precision + 0.01)
             FROM raddle_batches WHERE destination=$1",
        )
        .bind(QUEUE)
        .execute(pool)
        .await
        .unwrap();
    }
}

async fn check(pool: &PgPool, expected: &[(&str, i32, Option<i32>)]) {
    let rows: Vec<(i32, String, i32, Option<i32>)> = sqlx::query_as(
        "SELECT o.value,j.status,j.attempts,e.value FROM originals o
         FULL JOIN raddle_jobs j ON j.id=o.delivery AND j.message_id=o.message
         FULL JOIN effects e ON e.delivery=o.delivery ORDER BY o.value",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    assert_eq!(rows.len(), expected.len());
    for (index, ((value, status, attempts, effect), want)) in rows.iter().zip(expected).enumerate()
    {
        assert_eq!(*value, index as i32 + 1);
        assert_eq!((status.as_str(), *attempts, *effect), *want);
    }
    eprintln!("durable rows (original value, status, attempts, effect): {rows:?}");
}

#[tokio::test]
#[ignore = "requires an explicitly named empty PostgreSQL socket database and child processes"]
async fn registered_batch_recovers_only_unsettled_originals_after_process_loss() {
    tokio::time::timeout(BOUND, async {
        let pool = fixture_pool().await;
        let empty: bool = sqlx::query_scalar(
            "SELECT NOT EXISTS (SELECT 1 FROM pg_class WHERE relnamespace = 'public'::regnamespace)",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(empty, "requires a fresh, empty fixture database");
        Store::new(pool.clone()).migrate().await.unwrap();
        sqlx::raw_sql(
            "CREATE TABLE originals(delivery uuid PRIMARY KEY,message uuid UNIQUE,value integer UNIQUE);
             CREATE TABLE effects(delivery uuid PRIMARY KEY,value integer UNIQUE)",
        )
        .execute(&pool)
        .await
        .unwrap();
        crash(&pool, "accumulate", 71).await;
        check(&pool, &[("ready", 0, None); 2]).await;
        crash(&pool, "execute", 72).await;
        check(&pool, &[("active", 1, None); 3]).await;
        crash(&pool, "replay", 73).await;
        let first = ("completed", 2, Some(1));
        let last = ("completed", 2, Some(3));
        check(&pool, &[first, ("active", 3, None), last]).await;
        run(&pool, Pass::Finish).await;
        check(&pool, &[first, ("completed", 4, Some(2)), last]).await;
        let state: String =
            sqlx::query_scalar("SELECT status FROM raddle_batches WHERE destination=$1")
                .bind(QUEUE)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(state, "completed");
    })
    .await
    .unwrap();
}
