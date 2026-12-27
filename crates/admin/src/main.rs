//! Explicit operational commands. Connection credentials are accepted only through the environment.

use std::str::FromStr;
use std::time::Duration;

use raddle_postgres::{
    DeadLetterAction, DeadLetterArchiveFilter, DeadLetterHistoryQuery, DeadLetterSelection,
    LogicalDeduplicationMode, Store,
};
use sqlx::ConnectOptions;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use url::Url;

mod schema;

const USAGE: &str = "usage:
  raddle-admin check | stats TENANT | inspect TENANT JOB | failures TENANT JOB [AFTER]
  raddle-admin setup --confirm-setup
  raddle-admin failure-summary TENANT [AFTER] | archived-summary TENANT [AFTER]
  raddle-admin replay TENANT JOB ACTOR REASON --confirm-replay
  raddle-admin archive TENANT CLASSIFIER ACTOR REASON --confirm-archive [AFTER]
  raddle-admin restore TENANT CLASSIFIER ACTOR REASON --confirm-restore [AFTER]
  raddle-admin expire-archives TENANT BEFORE_RFC3339 LIMIT ACTOR REASON --confirm-expire-archives
  raddle-admin storage rebuild DATABASE SCHEMA [--logical-deduplication-mode hash|string|disabled] --confirm-rebuild
  raddle-admin storage schema shape PROVIDER TARGET
  raddle-admin storage schema diff PROVIDER TARGET EXPECTED.json
  raddle-admin storage schema export PROVIDER";

#[derive(Debug, PartialEq, Eq)]
enum Command {
    Check,
    Setup,
    Stats(String),
    Inspect(String, uuid::Uuid),
    Failures(String, uuid::Uuid, i64),
    FailureSummary(String, i64),
    ArchivedSummary(String, i64),
    ArchivePage {
        tenant: String,
        group: String,
        actor: String,
        reason: String,
        action: DeadLetterAction,
        after: i64,
    },
    ExpireArchives {
        tenant: String,
        before: chrono::DateTime<chrono::Utc>,
        limit: u32,
        actor: String,
        reason: String,
    },
    Replay {
        tenant: String,
        job: uuid::Uuid,
        actor: String,
        reason: String,
    },
    Rebuild {
        database: String,
        schema: String,
        logical_mode: Option<LogicalDeduplicationMode>,
    },
    Schema(schema::Command),
}

fn bounded(value: &str, max: usize) -> bool {
    !value.trim().is_empty() && value.len() <= max && !value.chars().any(char::is_control)
}

fn cursor(after: &[String]) -> Result<i64, &'static str> {
    let after = after
        .first()
        .map_or(Ok(0), |value| value.parse())
        .map_err(|_| USAGE)?;
    if after < 0 {
        return Err(USAGE);
    }
    Ok(after)
}

fn parse(args: &[String]) -> Result<Command, &'static str> {
    match args {
        [storage, schema, options @ ..] if storage == "storage" && schema == "schema" => {
            schema::Command::parse(options).map(Command::Schema)
        }
        [command] if command == "check" => Ok(Command::Check),
        [command, confirm] if command == "setup" && confirm == "--confirm-setup" => {
            Ok(Command::Setup)
        }
        [command, tenant] if command == "stats" && bounded(tenant, 128) => {
            Ok(Command::Stats(tenant.clone()))
        }
        [command, tenant, job] if command == "inspect" && bounded(tenant, 128) => Ok(
            Command::Inspect(tenant.clone(), job.parse().map_err(|_| USAGE)?),
        ),
        [command, tenant, job, after @ ..]
            if command == "failures" && bounded(tenant, 128) && after.len() <= 1 =>
        {
            Ok(Command::Failures(
                tenant.clone(),
                job.parse().map_err(|_| USAGE)?,
                cursor(after)?,
            ))
        }
        [command, tenant, after @ ..]
            if command == "failure-summary" && bounded(tenant, 128) && after.len() <= 1 =>
        {
            Ok(Command::FailureSummary(tenant.clone(), cursor(after)?))
        }
        [command, tenant, after @ ..]
            if command == "archived-summary" && bounded(tenant, 128) && after.len() <= 1 =>
        {
            Ok(Command::ArchivedSummary(tenant.clone(), cursor(after)?))
        }
        [command, tenant, group, actor, reason, confirm, after @ ..]
            if matches!(command.as_str(), "archive" | "restore")
                && bounded(tenant, 128)
                && bounded(group, 64)
                && bounded(actor, 128)
                && bounded(reason, 512)
                && after.len() <= 1 =>
        {
            let action = match (command.as_str(), confirm.as_str()) {
                ("archive", "--confirm-archive") => DeadLetterAction::Archive,
                ("restore", "--confirm-restore") => DeadLetterAction::Restore,
                _ => return Err(USAGE),
            };
            Ok(Command::ArchivePage {
                tenant: tenant.clone(),
                group: group.clone(),
                actor: actor.clone(),
                reason: reason.clone(),
                action,
                after: cursor(after)?,
            })
        }
        [command, tenant, before, limit, actor, reason, confirm]
            if command == "expire-archives"
                && confirm == "--confirm-expire-archives"
                && bounded(tenant, 128)
                && bounded(actor, 128)
                && bounded(reason, 512) =>
        {
            let limit = limit.parse().map_err(|_| USAGE)?;
            if !(1..=10).contains(&limit) {
                return Err(USAGE);
            }
            Ok(Command::ExpireArchives {
                tenant: tenant.clone(),
                before: before.parse().map_err(|_| USAGE)?,
                limit,
                actor: actor.clone(),
                reason: reason.clone(),
            })
        }
        [command, tenant, job, actor, reason, confirm]
            if command == "replay"
                && confirm == "--confirm-replay"
                && bounded(tenant, 128)
                && bounded(actor, 128)
                && bounded(reason, 512) =>
        {
            Ok(Command::Replay {
                tenant: tenant.clone(),
                job: job.parse().map_err(|_| USAGE)?,
                actor: actor.clone(),
                reason: reason.clone(),
            })
        }
        [storage, action, database, schema, options @ .., confirm]
            if storage == "storage"
                && action == "rebuild"
                && confirm == "--confirm-rebuild"
                && bounded(database, 63)
                && bounded(schema, 63) =>
        {
            let logical_mode = match options {
                [] => Some(LogicalDeduplicationMode::CompareByHash),
                [flag, mode] if flag == "--logical-deduplication-mode" => match mode.as_str() {
                    "hash" => Some(LogicalDeduplicationMode::CompareByHash),
                    "string" => Some(LogicalDeduplicationMode::CompareByString),
                    "disabled" => None,
                    _ => return Err(USAGE),
                },
                _ => return Err(USAGE),
            };
            Ok(Command::Rebuild {
                database: database.clone(),
                schema: schema.clone(),
                logical_mode,
            })
        }
        _ => Err(USAGE),
    }
}

fn rebuild_options(url: &str, database: &str) -> Result<PgConnectOptions, &'static str> {
    const INVALID: &str =
        "rebuild requires a PostgreSQL URL with explicit host, port, user and database";
    let url = Url::parse(url).map_err(|_| INVALID)?;
    if !matches!(url.scheme(), "postgres" | "postgresql")
        || url.host_str().is_none_or(str::is_empty)
        || url.port().is_none()
        || url.username().is_empty()
        || url.path().trim_start_matches('/').is_empty()
        || url.query_pairs().any(|(key, _)| {
            matches!(
                key.as_ref(),
                "host" | "hostaddr" | "port" | "user" | "dbname"
            )
        })
    {
        return Err(INVALID);
    }

    let options = PgConnectOptions::from_url(&url).map_err(|_| INVALID)?;
    if options.get_database() != Some(database) {
        return Err("rebuild database does not match the URL");
    }
    Ok(options.disable_statement_logging())
}

async fn rebuild(
    database: String,
    schema: String,
    logical_mode: Option<LogicalDeduplicationMode>,
) -> Result<serde_json::Value, &'static str> {
    let url = std::env::var("RADDLE_REBUILD_DATABASE_URL")
        .map_err(|_| "RADDLE_REBUILD_DATABASE_URL is required")?;
    let options = rebuild_options(&url, &database)?;
    let target_schema = schema.clone();
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_secs(2))
        .after_connect(move |connection, _| {
            let schema = target_schema.clone();
            Box::pin(async move {
                // No fallback to public or to a search path from the environment.
                sqlx::query("SELECT pg_catalog.set_config('search_path', pg_catalog.quote_ident($1), false)")
                    .bind(schema)
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .connect_with(options)
        .await
        .map_err(|_| "database unavailable")?;
    let result = async {
        let selected: bool = sqlx::query_scalar(
            "SELECT pg_catalog.current_database()::text = $1
                AND COALESCE(pg_catalog.current_schema()::text = $2, false)",
        )
        .bind(&database)
        .bind(&schema)
        .fetch_one(&pool)
        .await
        .map_err(|_| "rebuild target unavailable")?;
        if !selected {
            return Err("rebuild database or schema did not match");
        }
        let store = Store::new(pool.clone());
        store
            .migrate()
            .await
            .map_err(|_| "rebuild migration failed; envelope clear was not attempted")?;
        store
            .clear_envelope_storage_with_logical_mode(&database, logical_mode)
            .await
            .map_err(|_| "rebuild envelope clear failed after migration")?;
        Ok(serde_json::json!({"rebuilt":true,"database":database,"schema":schema}))
    }
    .await;
    pool.close().await;
    result
}

async fn execute(command: Command) -> Result<serde_json::Value, &'static str> {
    if let Command::Schema(command) = command {
        return command.execute().await;
    }
    if let Command::Rebuild {
        database,
        schema,
        logical_mode,
    } = command
    {
        return rebuild(database, schema, logical_mode).await;
    }
    let url = std::env::var("DATABASE_URL").map_err(|_| "DATABASE_URL is required")?;
    let mut options = PgConnectOptions::from_str(&url)
        .map_err(|_| "invalid database configuration")?
        .disable_statement_logging();
    if !matches!(
        command,
        Command::Setup
            | Command::Replay { .. }
            | Command::ArchivePage { .. }
            | Command::ExpireArchives { .. }
    ) {
        options = options.options([("default_transaction_read_only", "on")]);
    }
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .acquire_timeout(Duration::from_secs(2))
        .connect_with(options)
        .await
        .map_err(|_| "database unavailable")?;
    let store = Store::new(pool.clone());
    let result = match command {
        Command::Check => {
            if !store.is_available().await {
                return Err("database unavailable");
            }
            // Check the versioned schema without applying migrations.
            let applied: i64 =
                sqlx::query_scalar("SELECT count(*) FROM _sqlx_migrations WHERE success=true")
                    .fetch_one(&pool)
                    .await
                    .map_err(|_| "schema unavailable")?;
            let read_only: bool =
                sqlx::query_scalar("SELECT current_setting('transaction_read_only')='on'")
                    .fetch_one(&pool)
                    .await
                    .map_err(|_| "database unavailable")?;
            Ok(
                serde_json::json!({"database":"available","applied_migrations":applied,"read_only":read_only}),
            )
        }
        Command::Setup => store
            .migrate()
            .await
            .map(|()| serde_json::json!({"database":"available","schema":"ready"}))
            .map_err(|_| "schema setup failed"),
        Command::Stats(tenant) => serde_json::to_value(
            store
                .statistics(&tenant)
                .await
                .map_err(|_| "statistics unavailable")?,
        )
        .map_err(|_| "response unavailable"),
        Command::Inspect(tenant, job) => {
            let view = store
                .inspect(&tenant, job)
                .await
                .map_err(|_| "inspection unavailable")?
                .ok_or("job not found")?;
            Ok(
                serde_json::json!({"id":view.id,"message_id":view.message_id,"status":format!("{:?}",view.status).to_lowercase(),"attempts":view.attempts}),
            )
        }
        Command::Failures(tenant, job, after) => serde_json::to_value(
            store
                .dead_letter_history(
                    &tenant,
                    &DeadLetterHistoryQuery {
                        after,
                        limit: 50,
                        job_id: Some(job),
                        failure_group: None,
                    },
                )
                .await
                .map_err(|_| "dead-letter history unavailable")?,
        )
        .map_err(|_| "response unavailable"),
        Command::FailureSummary(ref tenant, after)
        | Command::ArchivedSummary(ref tenant, after) => serde_json::to_value(
            store
                .summarize_dead_letters_in(
                    tenant,
                    &DeadLetterSelection {
                        after,
                        ..DeadLetterSelection::default()
                    },
                    if matches!(command, Command::ArchivedSummary(..)) {
                        DeadLetterArchiveFilter::Archived
                    } else {
                        DeadLetterArchiveFilter::Active
                    },
                )
                .await
                .map_err(|_| "dead-letter summary unavailable")?,
        )
        .map_err(|_| "response unavailable"),
        Command::ArchivePage {
            tenant,
            group,
            actor,
            reason,
            action,
            after,
        } => {
            let archive = if action == DeadLetterAction::Restore {
                DeadLetterArchiveFilter::Archived
            } else {
                DeadLetterArchiveFilter::Active
            };
            let page = store
                .summarize_dead_letters_in(
                    &tenant,
                    &DeadLetterSelection {
                        after,
                        failure_group: Some(&group),
                        ..DeadLetterSelection::default()
                    },
                    archive,
                )
                .await
                .map_err(|_| "dead-letter summary unavailable")?;
            let result = page
                .apply(&tenant, action, &actor, &reason, chrono::Utc::now())
                .await
                .map_err(|_| "archive action unavailable")?;
            Ok(serde_json::json!({"result":result,"next_after":page.next_after}))
        }
        Command::ExpireArchives {
            tenant,
            before,
            limit,
            actor,
            reason,
        } => {
            let changed = store
                .expire_archived_dead_letters(&tenant, before, limit, &actor, &reason)
                .await
                .map_err(|_| "archive retention unavailable")?;
            Ok(serde_json::json!({"expired":changed}))
        }
        Command::Replay {
            tenant,
            job,
            actor,
            reason,
        } => {
            if !store
                .replay(&tenant, job, &actor, &reason, chrono::Utc::now())
                .await
                .map_err(|_| "replay unavailable")?
            {
                return Err("job is not replayable");
            }
            Ok(serde_json::json!({"replayed":true,"id":job}))
        }
        Command::Rebuild { .. } | Command::Schema(_) => unreachable!(),
    };
    pool.close().await;
    result
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::process::ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args == ["--help"] || args == ["-h"] {
        println!("{USAGE}");
        println!(
            "\nStorage rebuild uses RADDLE_REBUILD_DATABASE_URL and requires the target DATABASE, SCHEMA, and --confirm-rebuild.\n\
             It applies pending migrations, then clears that store's envelope data. Committed migrations remain if the clear fails.\n\
             Use --logical-deduplication-mode string for string comparison, or disabled to retain dormant claims. The default is hash."
        );
        return std::process::ExitCode::SUCCESS;
    }
    let command = match parse(&args) {
        Ok(command) => command,
        Err(error) => {
            eprintln!("{error}");
            return std::process::ExitCode::from(2);
        }
    };
    let schema_diff = matches!(&command, Command::Schema(schema::Command::Diff { .. }));
    let (budget, timeout_message) = match command {
        Command::Setup => (300, "operation timed out; schema setup may be incomplete"),
        Command::Schema(_) => (20, "schema operation timed out"),
        Command::Rebuild { .. } => (
            20,
            "rebuild timed out; migration or clear may have committed",
        ),
        Command::ArchivePage { .. } | Command::ExpireArchives { .. } => (
            20,
            "operation timed out; an archive action outcome may be uncertain",
        ),
        _ => (20, "operation timed out; a replay outcome may be uncertain"),
    };
    match tokio::time::timeout(Duration::from_secs(budget), execute(command)).await {
        Ok(Ok(value)) => {
            println!("{value}");
            if schema_diff && value["matches"].as_bool() == Some(false) {
                std::process::ExitCode::from(3)
            } else {
                std::process::ExitCode::SUCCESS
            }
        }
        Ok(Err(error)) => {
            eprintln!("{error}");
            std::process::ExitCode::FAILURE
        }
        Err(_) => {
            eprintln!("{timeout_message}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Command, parse, rebuild_options};

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn writes_require_explicit_confirmation_and_bounded_audit() {
        let id = "00000000-0000-0000-0000-000000000001";
        assert!(parse(&args(&["replay", "tenant", id, "actor", "reason"])).is_err());
        assert!(
            parse(&args(&[
                "replay",
                "tenant",
                id,
                "",
                "reason",
                "--confirm-replay"
            ]))
            .is_err()
        );
        assert!(
            parse(&args(&[
                "replay",
                "tenant",
                id,
                "actor",
                "reason",
                "--confirm-replay"
            ]))
            .is_ok()
        );
        assert!(parse(&args(&["inspect", "tenant", "invalid-id"])).is_err());
        assert_eq!(parse(&args(&["check"])), Ok(Command::Check));
        assert!(parse(&args(&["stats", "tenant", "extra"])).is_err());
    }

    #[test]
    fn rebuild_requires_explicit_confirmation_and_connection_coordinates() {
        assert!(parse(&args(&["storage", "rebuild", "test", "public"])).is_err());
        assert!(
            parse(&args(&[
                "storage",
                "rebuild",
                "test",
                "",
                "--confirm-rebuild"
            ]))
            .is_err()
        );
        for url in [
            "postgres:///test",
            "postgres://user@host/test",
            "postgres://host:5432/test",
            "postgres://user@host:5432/",
            "postgres://user@host:5432/other",
            "postgres://user@host:5432/test?host=other",
        ] {
            assert!(rebuild_options(url, "test").is_err(), "{url}");
        }
        assert!(rebuild_options("postgres://user@host:5432/test", "test").is_ok());
    }
}
