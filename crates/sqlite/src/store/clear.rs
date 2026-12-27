use std::path::Path;

use chrono::Utc;

use super::{Store, state::validate_tenant};
use crate::Error;

/// Committed row counts from one explicit tenant reset.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct ClearedCustody {
    /// Local, outgoing, booked and terminal envelope rows removed.
    pub deliveries: u64,
    /// Retained replay audits belonging to those deliveries.
    pub replay_records: u64,
}

impl Store {
    /// Removes all envelope custody and replay history for exactly one
    /// authorized tenant in an explicitly confirmed file. The application's
    /// tables, other tenants, quotas and migration history are retained.
    ///
    /// Stop admission and drain that tenant before calling. Returns an error
    /// while a current lease exists. The file must be a real existing path,
    /// not a temporary SQLite database. If a commit fails, recheck custody.
    pub async fn clear_tenant_custody(
        &self,
        expected_file: &Path,
        tenant: &str,
    ) -> Result<ClearedCustody, Error> {
        validate_tenant(tenant)?;
        if !expected_file.is_absolute() {
            return Err(Error::Invalid(
                "database confirmation requires an absolute file path",
            ));
        }
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let databases: Vec<(i64, String, String)> = sqlx::query_as("PRAGMA database_list")
            .fetch_all(&mut *tx)
            .await?;
        let main = databases
            .into_iter()
            .find(|(_, name, _)| name == "main")
            .map(|(_, _, file)| file)
            .filter(|file| !file.is_empty())
            .ok_or(Error::Invalid(
                "custody reset requires a file-backed database",
            ))?;
        let expected = expected_file.to_path_buf();
        let matches = tokio::task::spawn_blocking(move || {
            let expected = expected.canonicalize().ok()?;
            let opened = Path::new(&main).canonicalize().ok()?;
            Some(expected == opened)
        })
        .await
        .map_err(|_| Error::Invalid("cannot confirm database file"))?;
        if matches != Some(true) {
            return Err(Error::Invalid("database file confirmation does not match"));
        }

        let active: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM raddle_jobs
                           WHERE tenant=? AND status='active' AND (lease_until IS NULL OR lease_until>?))",
        ).bind(tenant).bind(Utc::now().timestamp_millis()).fetch_one(&mut *tx).await?;
        if active {
            return Err(Error::Invalid(
                "cannot clear tenant custody while deliveries are leased",
            ));
        }
        let replay_records = sqlx::query(
            "DELETE FROM raddle_replay_audit WHERE job_id IN (SELECT id FROM raddle_jobs WHERE tenant=?)",
        ).bind(tenant).execute(&mut *tx).await?.rows_affected();
        let deliveries = sqlx::query("DELETE FROM raddle_jobs WHERE tenant=?")
            .bind(tenant)
            .execute(&mut *tx)
            .await?
            .rows_affected();
        tx.commit().await?;
        Ok(ClearedCustody {
            deliveries,
            replay_records,
        })
    }
}
