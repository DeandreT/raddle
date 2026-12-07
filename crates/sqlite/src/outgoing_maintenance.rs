use chrono::Utc;
use sqlx::{QueryBuilder, Sqlite};
use uuid::Uuid;

use crate::{Error, Store};

const MAX_JOBS: usize = 256;

/// Committed changes from one SQLite outgoing operation.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct OutgoingMaintenance {
    /// Selected outgoing rows removed from custody.
    pub discarded: u64,
    /// Selected expired claims returned to the ordinary worker.
    pub released: u64,
}

impl Store {
    /// Discards selected ready or expired outgoing jobs and releases other
    /// selected expired claims in one SQLite writer transaction.
    ///
    /// Use internal job IDs and independently authorize the tenant and remote
    /// destination. Discard removes unaudited rows and ends duplicate protection.
    /// Live claims and replay-audited jobs selected for discard are preserved.
    /// Release retains all bytes and timing; ordinary reacquisition assigns a
    /// fresh generation and can repeat a prior publisher's uncertain send.
    pub async fn discard_and_release_outgoing(
        &self,
        tenant: &str,
        destination: &str,
        discard: &[Uuid],
        release: &[Uuid],
    ) -> Result<OutgoingMaintenance, Error> {
        validate(
            tenant,
            destination,
            discard.len().saturating_add(release.len()),
        )?;
        if discard.iter().any(|id| release.contains(id)) {
            return Err(Error::Invalid("overlapping outgoing selections"));
        }

        let mut scope = self.begin().await?;
        let now = Utc::now();
        let discarded = if discard.is_empty() {
            0
        } else {
            let mut sql = selection("DELETE FROM raddle_jobs", tenant, destination, discard);
            sql.push(" AND (status='ready' OR (status='active' AND lease_until<=")
                .push_bind(now.timestamp_millis())
                .push("))");
            preserve_replay_audit(&mut sql);
            sql.build()
                .execute(scope.connection())
                .await?
                .rows_affected()
        };
        let released = if release.is_empty() {
            0
        } else {
            let mut sql = selection(
                "UPDATE raddle_jobs SET status='ready',lease_until=NULL",
                tenant,
                destination,
                release,
            );
            sql.push(" AND status='active' AND lease_until<=")
                .push_bind(now.timestamp_millis());
            sql.build()
                .execute(scope.connection())
                .await?
                .rows_affected()
        };
        scope.commit(now).await?;
        Ok(OutgoingMaintenance {
            discarded,
            released,
        })
    }

    /// Deletes selected unowned outgoing rows without a replay audit. A
    /// one-element selection deletes one job; repeats return zero.
    ///
    /// This ends duplicate protection only for removed identities. The
    /// tenant and remote destination must already be authorized.
    pub async fn delete_outgoing(
        &self,
        tenant: &str,
        destination: &str,
        jobs: &[Uuid],
    ) -> Result<u64, Error> {
        validate(tenant, destination, jobs.len())?;
        if jobs.is_empty() {
            return Ok(0);
        }
        let mut scope = self.begin().await?;
        let mut sql = selection("DELETE FROM raddle_jobs", tenant, destination, jobs);
        sql.push(" AND status<>'active'");
        preserve_replay_audit(&mut sql);
        let deleted = sql
            .build()
            .execute(scope.connection())
            .await?
            .rows_affected();
        scope.commit(Utc::now()).await?;
        Ok(deleted)
    }
}

fn selection<'a>(
    prefix: &'static str,
    tenant: &'a str,
    destination: &'a str,
    jobs: &[Uuid],
) -> QueryBuilder<'a, Sqlite> {
    let mut sql = QueryBuilder::new(prefix);
    sql.push(" WHERE kind='remote' AND tenant=")
        .push_bind(tenant)
        .push(" AND destination=")
        .push_bind(destination)
        .push(" AND id IN (");
    let mut items = sql.separated(", ");
    for id in jobs {
        items.push_bind(id.to_string());
    }
    items.push_unseparated(")");
    sql
}

fn preserve_replay_audit(sql: &mut QueryBuilder<'_, Sqlite>) {
    sql.push(" AND NOT EXISTS(SELECT 1 FROM raddle_replay_audit a WHERE a.job_id=raddle_jobs.id)");
}

fn validate(tenant: &str, destination: &str, length: usize) -> Result<(), Error> {
    if tenant.is_empty()
        || tenant.len() > 128
        || tenant.chars().any(char::is_control)
        || length > MAX_JOBS
    {
        return Err(Error::Invalid("invalid outgoing selection"));
    }
    raddle::SubscriptionName::try_new(destination)
        .map_err(|_| Error::Invalid("invalid destination alias"))?;
    Ok(())
}
