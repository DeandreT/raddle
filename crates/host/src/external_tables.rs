use raddle_postgres::external_tables::{Error, Listener};

use crate::{ServiceContext, ServiceFailure};

/// Polls an explicitly registered SQL Server source without migrating its inbox
/// or provisioning the external table. Readiness follows a real successful poll.
#[cfg(feature = "sqlserver-external-tables")]
pub async fn sqlserver_external_table(
    listener: &raddle_sqlserver::storage::external_tables::ExternalTableListener,
    mut context: ServiceContext,
) -> Result<(), ServiceFailure> {
    use raddle_sqlserver::storage::Error;

    if !context.mode().starts_messaging_services() {
        return Err(ServiceFailure::Permanent);
    }
    let shutdown = context.shutdown();
    while !*shutdown.borrow() {
        let report = listener
            .poll_once(std::time::SystemTime::now().into())
            .await
            .map_err(|error| match error {
                Error::Database(_) | Error::Timeout => ServiceFailure::Transient,
                _ => ServiceFailure::Permanent,
            })?;
        if !report.busy {
            context.set_ready(true);
        }
        tokio::select! {
            biased;
            () = context.cancelled() => return Ok(()),
            () = tokio::time::sleep(listener.interval()) => {}
        }
    }
    Ok(())
}

/// Polls an explicitly configured MySQL-protocol source without migrating the
/// inbox or provisioning the source. Advisory-lock contention alone does not
/// mark the service ready.
#[cfg(feature = "mysql-external-tables")]
pub async fn mysql_external_table(
    listener: &raddle_mysql::external_tables::Listener,
    mut context: ServiceContext,
) -> Result<(), ServiceFailure> {
    use raddle_mysql::external_tables::Error;

    let shutdown = context.shutdown();
    while !*shutdown.borrow() {
        let report = listener
            .poll_once(std::time::SystemTime::now().into())
            .await
            .map_err(|error| match error {
                Error::Database(_) | Error::Timeout => ServiceFailure::Transient,
                _ => ServiceFailure::Permanent,
            })?;
        if !report.busy {
            context.set_ready(true);
        }
        tokio::select! {
            biased;
            () = context.cancelled() => return Ok(()),
            () = tokio::time::sleep(listener.options().interval) => {}
        }
    }
    Ok(())
}

/// Hosts explicitly configured external-table polling; performs no provisioning
/// or migration. Readiness follows a real successful source poll, not registration
/// or advisory-lock contention. Row-local refusals remain in the poll report and
/// do not fail the Host. Cooperative shutdown drains the current bounded round;
/// forced abort closes its owned database connection and leaves source recovery.
pub async fn postgres_external_table(
    listener: &Listener,
    mut context: ServiceContext,
) -> Result<(), ServiceFailure> {
    if !context.mode().starts_messaging_services() {
        return Err(ServiceFailure::Permanent);
    }
    loop {
        if *context.shutdown().borrow() {
            return Ok(());
        }
        let report = listener
            .poll_once(std::time::SystemTime::now().into())
            .await
            .map_err(classify)?;
        if !report.busy {
            context.set_ready(true);
        }
        tokio::select! {
            biased;
            _=context.cancelled()=>return Ok(()),
            _=tokio::time::sleep(listener.options().interval)=>{}
        }
    }
}

fn classify(error: Error) -> ServiceFailure {
    match error {
        Error::Database(_)
        | Error::Custody(raddle_postgres::Error::Database(_))
        | Error::Timeout => ServiceFailure::Transient,
        _ => ServiceFailure::Permanent,
    }
}

#[cfg(all(test, feature = "sqlserver-external-tables"))]
#[tokio::test]
#[allow(clippy::unwrap_used)]
async fn sqlserver_listener_checks_mode_before_polling() {
    use crate::{RuntimeMode, ServiceState, Status};
    use futures_util::io::Cursor;
    use raddle_sqlserver::storage::{
        Error, Store,
        external_tables::{ExternalTable, ExternalTableAliases, ExternalTableListener},
    };
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use tokio::sync::watch;

    #[derive(serde::Serialize, serde::Deserialize)]
    struct Received(u32);
    impl raddle::wire::WireMessage for Received {
        const NAME: &'static str = "external.received";
        const VERSION: u32 = 1;
    }

    let calls = Arc::new(AtomicUsize::new(0));
    let attempts = calls.clone();
    let store = Store::new(
        move || {
            attempts.fetch_add(1, Ordering::Relaxed);
            async { Err::<tiberius::Client<Cursor<Vec<u8>>>, _>(Error::Timeout) }
        },
        "offline",
        "custody",
        std::time::Duration::from_secs(15),
    )
    .unwrap();
    let mut table = ExternalTable::existing("north", "vendor-feed", "vendor", "incoming", "orders");
    table.default_alias = Some("regular".into());
    let mut aliases = ExternalTableAliases::default();
    aliases.register::<Received>("regular").unwrap();
    let listener = ExternalTableListener::new(store, table, aliases, Default::default()).unwrap();
    let (_sender, shutdown) = watch::channel(false);
    for mode in [
        RuntimeMode::MediatorOnly,
        RuntimeMode::Serverless,
        RuntimeMode::ServerlessWithOutbox,
        RuntimeMode::ProjectionWarmup,
        RuntimeMode::Solo,
        RuntimeMode::Balanced,
    ] {
        let (status, observed) = watch::channel(Status {
            name: "feed".into(),
            state: ServiceState::Starting,
            attempt: 1,
        });
        let context = ServiceContext {
            mode,
            shutdown: shutdown.clone(),
            status,
            attempt: 1,
        };
        let before = calls.load(Ordering::Relaxed);
        let result = sqlserver_external_table(&listener, context).await;
        let allowed = matches!(mode, RuntimeMode::Solo | RuntimeMode::Balanced);
        assert_eq!(calls.load(Ordering::Relaxed) - before, usize::from(allowed));
        assert_eq!(
            result,
            Err(if allowed {
                ServiceFailure::Transient
            } else {
                ServiceFailure::Permanent
            })
        );
        assert_eq!(observed.borrow().state, ServiceState::Starting);
    }
}
