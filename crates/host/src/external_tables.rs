use raddle_postgres::external_tables::{Error, Listener};

use crate::{ServiceContext, ServiceFailure};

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
