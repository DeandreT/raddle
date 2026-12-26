//! Compare the ordinary executable to the direct registered PostgreSQL pass.
#![allow(clippy::unwrap_used)]

#[path = "../examples/support/storage_flush.rs"]
mod orders;

use chrono::{TimeDelta, Utc};
use orders::{Order, Orders};
use raddle::wire::Envelope;
use raddle_host::{Host, HostDurabilityError, RuntimeMode};
use raddle_postgres::{
    Delivery, DeliveryKind, DurabilityExtension, DurabilityStage, DurabilityStageOutcome,
    JobStatus, Store,
};
use sqlx::{ConnectOptions, PgPool};
use std::{process::Stdio, time::Duration};
use tokio::{io::AsyncReadExt, process::Command, time::timeout};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(30);
const MODE: &str = "serverless-with-outbox";

struct Fixture {
    pool: PgPool,
    url: url::Url,
    store: Store,
    future: Uuid,
}

impl Fixture {
    async fn new(root: &PgPool, schema: &str) -> Self {
        sqlx::query(&format!("CREATE SCHEMA {schema}"))
            .execute(root)
            .await
            .unwrap();
        let mut url = root.connect_options().to_url_lossy();
        url.query_pairs_mut()
            .append_pair("options[search_path]", schema);
        let pool = PgPool::connect(url.as_str()).await.unwrap();
        let store = Store::new(pool.clone());
        store.migrate().await.unwrap();
        sqlx::raw_sql(
            "CREATE TABLE fulfilled(id integer PRIMARY KEY, note text NOT NULL);
                       CREATE TABLE order_index(id integer PRIMARY KEY)",
        )
        .execute(&pool)
        .await
        .unwrap();
        let future = seed(&store, 999, TimeDelta::hours(1)).await;
        Self {
            pool,
            url,
            store,
            future,
        }
    }

    async fn state(&self, id: Uuid, done: bool, effects: &[i32], indexed: &[i32]) {
        for (job, completed) in [(id, done), (self.future, false)] {
            let row = self.store.inspect("north", job).await.unwrap().unwrap();
            let expected = if completed {
                (JobStatus::Completed, 1)
            } else {
                (JobStatus::Ready, 0)
            };
            assert_eq!((row.status, row.attempts), expected);
        }
        for (table, ids) in [("fulfilled", effects), ("order_index", indexed)] {
            let actual: Vec<i32> =
                sqlx::query_scalar(&format!("SELECT id FROM {table} ORDER BY id"))
                    .fetch_all(&self.pool)
                    .await
                    .unwrap();
            assert_eq!(actual, ids);
        }
    }

    async fn cli(&self, flags: &[&str], mode: &str, exit: i32) -> (String, String) {
        let mut url = self.url.clone();
        url.set_password(Some("credential-canary")).unwrap();
        let mut child = Command::new(std::env::var_os("RADDLE_STORAGE_FLUSH_EXE").unwrap())
            .args(["storage", "flush"])
            .args(flags)
            .env("RADDLE_ORDERS_MODE", mode)
            .env("RADDLE_ORDERS_DATABASE_URL", url.as_str())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let Ok(status) = timeout(WAIT, child.wait()).await else {
            let _ = child.kill().await;
            panic!("storage flush did not exit");
        };
        let mut out = String::new();
        let mut err = String::new();
        child
            .stdout
            .take()
            .unwrap()
            .read_to_string(&mut out)
            .await
            .unwrap();
        child
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut err)
            .await
            .unwrap();
        for text in [&out, &err] {
            for forbidden in [
                "postgres://",
                "credential-canary",
                "payload-canary",
                "sql-canary",
            ] {
                assert!(!text.contains(forbidden));
            }
        }
        assert_eq!(status.unwrap().code(), Some(exit));
        (out, err)
    }
}

async fn seed(store: &Store, number: i32, delay: TimeDelta) -> Uuid {
    let mut scope = store.begin().await.unwrap();
    let now = Utc::now();
    let id = scope
        .stage_received(
            "http",
            "north",
            &Envelope::encode(&Order(number, "payload-canary".into())).unwrap(),
            &[Delivery::new(DeliveryKind::Local, "orders", now + delay)],
        )
        .await
        .unwrap()[0];
    scope.commit(now).await.unwrap();
    id
}

async fn compare(
    direct: &Fixture,
    cli: &Fixture,
    flags: &[&str],
    batch: u32,
    seconds: u64,
    failed: bool,
) -> String {
    let orders = Orders::register(&direct.pool).unwrap();
    let extensions = [&orders as &dyn DurabilityExtension];
    let stores = [orders.store(&extensions)];
    let report =
        raddle_postgres::run_durability_stores(&stores, batch, Duration::from_secs(seconds))
            .await
            .unwrap();
    let (out, err) = cli.cli(flags, MODE, i32::from(failed)).await;
    assert!(err.is_empty());
    let mut lines = out.lines();
    let [(name, Some(store))] = report.stores.as_slice() else {
        panic!("expected one attempted store");
    };
    assert_eq!(*name, "orders");
    assert_eq!(
        lines.next().unwrap(),
        format!(
            "store=orders attempted=true skipped={} timed_out={} lock_failed={}",
            store.skipped,
            store.timed_out,
            store.lock_error.is_some()
        )
    );
    let expected = [
        (DurabilityStage::Outgoing, "outgoing"),
        (DurabilityStage::Incoming, "incoming"),
        (DurabilityStage::Extension("index-orders"), "extension"),
    ];
    assert_eq!(store.stages.len(), if store.skipped { 0 } else { 3 });
    for ((stage, outcome), (kind, label)) in store.stages.iter().zip(expected) {
        assert_eq!(*stage, kind);
        let status = match outcome {
            DurabilityStageOutcome::Completed(p) => format!(
                "completed processed={} remaining={}",
                p.processed, p.remaining
            ),
            DurabilityStageOutcome::Failed(_) => "failed".to_owned(),
            DurabilityStageOutcome::TimedOut => "timed_out".to_owned(),
            _ => panic!("unexpected native stage outcome"),
        };
        assert_eq!(lines.next().unwrap(), format!("  {label} {status}"));
    }
    assert_eq!(
        lines.next().unwrap(),
        format!(
            "timed_out={} has_more_work={} failed={failed}",
            report.timed_out,
            report.has_more_work()
        )
    );
    assert!(lines.next().is_none());
    out
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL Unix socket and RADDLE_STORAGE_FLUSH_EXE pointing to the built example"]
async fn storage_flush_matches_the_registered_pass_and_joins(pool: PgPool) {
    let direct = Fixture::new(&pool, "direct_orders").await;
    let cli = Fixture::new(&pool, "cli_orders").await;
    let pair = [&direct, &cli];
    let first = seed(&direct.store, 1, TimeDelta::zero()).await;
    let second = seed(&cli.store, 1, TimeDelta::zero()).await;
    let jobs = [(first, &direct), (second, &cli)];
    let orders = Orders::register(&direct.pool).unwrap();
    let host = Host::with_mode(RuntimeMode::Serverless, WAIT).unwrap();
    assert!(matches!(
        host.handle()
            .run_durability_pass(&[orders.store(&[])], 100, WAIT)
            .await,
        Err(HostDurabilityError::Mode(_))
    ));
    let (out, err) = cli.cli(&[], "serverless", 1).await;
    assert!(out.is_empty() && err.contains("ServerlessWithOutbox"));
    for (batch, duration) in [(257, WAIT), (1, Duration::ZERO)] {
        let active = Host::with_mode(RuntimeMode::ServerlessWithOutbox, WAIT).unwrap();
        assert!(matches!(
            active
                .handle()
                .run_durability_pass(&[orders.store(&[])], batch, duration)
                .await,
            Err(HostDurabilityError::Store(_))
        ));
    }
    for flags in [
        &["-b", "257"][..],
        &["--max-duration", "0"],
        &["-b", "1", "--batch-size", "2"],
    ] {
        let (out, err) = cli.cli(flags, MODE, 2).await;
        assert!(out.is_empty() && err.starts_with("usage:"));
    }

    let mut locks = Vec::new();
    for db in pair {
        let mut tx = db.pool.begin().await.unwrap();
        sqlx::query(
            "SELECT pg_advisory_xact_lock(hashtextextended(
            'raddle-outbox-recovery:' || 'raddle_jobs'::regclass::oid::text, 0))",
        )
        .execute(&mut *tx)
        .await
        .unwrap();
        locks.push(tx);
    }
    let skipped = compare(&direct, &cli, &[], 100, 30, false).await;
    assert!(skipped.contains("skipped=true") && skipped.contains("has_more_work=true"));
    for tx in locks {
        tx.rollback().await.unwrap();
    }
    for (id, db) in jobs {
        db.state(id, false, &[], &[]).await;
    }

    let success = compare(
        &direct,
        &cli,
        &["--batch-size", "1", "--max-duration", "30"],
        1,
        30,
        false,
    )
    .await;
    assert!(success.contains("incoming completed processed=1"));
    assert!(success.contains("extension completed processed=1 remaining=true"));
    for (id, db) in jobs {
        db.state(id, true, &[1], &[1]).await;
    }
    for db in pair {
        sqlx::query("ALTER TABLE order_index ADD CONSTRAINT \"sql-canary\" CHECK(id < 2)")
            .execute(&db.pool)
            .await
            .unwrap();
    }
    let a = seed(&direct.store, 2, TimeDelta::zero()).await;
    let b = seed(&cli.store, 2, TimeDelta::zero()).await;
    let partial = compare(&direct, &cli, &[], 100, 30, true).await;
    assert!(
        partial.contains("incoming completed processed=1") && partial.contains("extension failed")
    );
    for (id, db) in [(a, &direct), (b, &cli)] {
        db.state(id, true, &[1, 2], &[1]).await;
        sqlx::raw_sql("CREATE FUNCTION delayed() RETURNS trigger LANGUAGE plpgsql AS $$
                        BEGIN PERFORM pg_sleep(3); RAISE EXCEPTION 'sql-canary'; END $$;
                        CREATE TRIGGER delay BEFORE INSERT ON order_index FOR EACH ROW EXECUTE FUNCTION delayed()")
            .execute(&db.pool).await.unwrap();
    }
    let timed = compare(&direct, &cli, &["-b", "2", "-d", "1"], 2, 1, true).await;
    assert!(timed.contains("extension timed_out") && timed.contains("timed_out=true"));
    for (id, db) in [(a, &direct), (b, &cli)] {
        db.state(id, true, &[1, 2], &[1]).await;
        sqlx::raw_sql(
            "DROP TRIGGER delay ON order_index;
                        ALTER TABLE order_index DROP CONSTRAINT \"sql-canary\"",
        )
        .execute(&db.pool)
        .await
        .unwrap();
    }
    let recovered = compare(&direct, &cli, &[], 100, 30, false).await;
    assert!(recovered.contains("incoming completed processed=0"));
    assert!(recovered.contains("extension completed processed=1 remaining=false"));
    for (id, db) in [(a, &direct), (b, &cli)] {
        db.state(id, true, &[1, 2], &[1, 2]).await;
        db.pool.close().await;
    }
}
