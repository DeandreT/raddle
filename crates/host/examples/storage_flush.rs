//! Run one pass for the example's pre-provisioned, local-only orders store.

#[path = "support/storage_flush.rs"]
mod orders;

use std::{process::ExitCode, sync::Arc, time::Duration};

use raddle_host::{Host, RestartPolicy, RuntimeMode, ServiceFailure, StorageFlush};
use sqlx::{PgPool, postgres::PgConnectOptions};
use tokio::{sync::mpsc, time::timeout};

const GRACE: Duration = Duration::from_secs(10);

async fn run(
    pool: &PgPool,
    command: StorageFlush,
    mode: RuntimeMode,
) -> Result<(String, bool), &'static str> {
    let mut host = Host::with_mode(mode, GRACE).map_err(|_| "invalid host")?;
    let handle = host.handle();
    let orders = Arc::new(orders::Orders::register(pool).map_err(|_| "order registration failed")?);
    let (tx, mut rx) = mpsc::channel(1);
    host.service("flush", RestartPolicy::NEVER, move |context| {
        let (tx, handle, orders) = (tx.clone(), handle.clone(), orders.clone());
        async move {
            context.set_ready(true);
            let extensions = [orders.as_ref() as &dyn raddle_postgres::DurabilityExtension];
            let stores = [orders.store(&extensions)];
            let result = command
                .run(&handle, &stores)
                .await
                .map(|report| (report.to_string(), report.failed()))
                .map_err(|e| match e {
                    raddle_host::HostDurabilityError::Mode(_) => {
                        "storage flush requires ServerlessWithOutbox"
                    }
                    _ => "durability pass refused",
                });
            tx.send(result).await.map_err(|_| ServiceFailure::Permanent)
        }
    })
    .map_err(|_| "service registration failed")?;
    // The only service is finite. Host::run joins it before reporting.
    host.run().await.map_err(|_| "flush service failed")?;
    rx.try_recv().map_err(|_| "missing flush result")?
}

async fn application(command: StorageFlush) -> Result<(String, bool), &'static str> {
    let mode = match std::env::var("RADDLE_ORDERS_MODE").as_deref() {
        Ok("serverless-with-outbox") => RuntimeMode::ServerlessWithOutbox,
        Ok("serverless") => RuntimeMode::Serverless,
        _ => return Err("set RADDLE_ORDERS_MODE to the application's serverless mode"),
    };
    let options: PgConnectOptions = std::env::var("RADDLE_ORDERS_DATABASE_URL")
        .map_err(|_| "missing orders database")?
        .parse()
        .map_err(|_| "invalid orders database")?;
    if !options.get_socket().is_some_and(|s| s.is_absolute()) {
        return Err("example requires a disposable local PostgreSQL socket");
    }
    let pool = PgPool::connect_with(options)
        .await
        .map_err(|_| "orders database unavailable")?;
    let result = run(&pool, command, mode).await;
    timeout(GRACE, pool.close())
        .await
        .map_err(|_| "pool shutdown timed out")?;
    result
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let args = std::env::args_os().skip(1);
    let Ok(command) = StorageFlush::parse(args.map(|s| s.to_string_lossy().into_owned())) else {
        eprintln!("{}", raddle_host::StorageFlushUsage);
        return ExitCode::from(2);
    };
    match application(command).await {
        Ok((report, failed)) => {
            println!("{report}");
            ExitCode::from(u8::from(failed))
        }
        Err(reason) => {
            eprintln!("{reason}");
            ExitCode::FAILURE
        }
    }
}
