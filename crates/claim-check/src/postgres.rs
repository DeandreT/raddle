use std::time::Duration;

use chrono::{DateTime, Utc};
use sqlx::PgPool;

use crate::{Authority, Error, Payload, Put, Store, Tenant, Token};

/// Claim-check bytes in a dedicated PostgreSQL table, using an application-owned SQLx pool.
#[derive(Clone)]
pub struct Postgres {
    pool: PgPool,
    authority: Authority,
    schema: String,
    table: String,
    timeout: Duration,
}

impl Postgres {
    /// Binds a pool and a validated schema/table identifier. Call `provision`
    /// explicitly or deploy the table out of band before allowing data operations.
    pub fn new(
        pool: PgPool,
        authority: Authority,
        schema: &str,
        table: &str,
        timeout: Duration,
    ) -> Result<Self, Error> {
        if !identifier(schema)
            || !identifier(table)
            || !(Duration::from_millis(1)..=Duration::from_secs(300)).contains(&timeout)
        {
            return Err(Error::Invalid);
        }
        Ok(Self {
            pool,
            authority,
            schema: schema.to_owned(),
            table: format!("\"{schema}\".\"{table}\""),
            timeout,
        })
    }

    /// Creates the configured schema, immutable payload table and sweep index.
    /// This short transaction is for administration and never enrolls business work.
    pub async fn provision(&self) -> Result<(), Error> {
        let run = async {
            let mut tx = self.pool.begin().await?;
            sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
                .bind(format!("raddle.claim-check.provision.{}", self.schema))
                .execute(&mut *tx)
                .await?;
            sqlx::query(&format!("CREATE SCHEMA IF NOT EXISTS \"{}\"", self.schema))
                .execute(&mut *tx)
                .await?;
            sqlx::query(&format!(
                "CREATE TABLE IF NOT EXISTS {} (
                namespace text NOT NULL, object_name text NOT NULL,
                expires_ms bigint NOT NULL, mime text NOT NULL, body bytea NOT NULL,
                PRIMARY KEY (namespace, object_name)
            )",
                self.table
            ))
            .execute(&mut *tx)
            .await?;
            let index_name = self.table.rsplit('.').next().unwrap_or(&self.table);
            let index_name = index_name.trim_matches('"');
            sqlx::query(&format!(
                "CREATE INDEX IF NOT EXISTS \"{index_name}_expiry\" ON {} (namespace, expires_ms, object_name)",
                self.table,
            )).execute(&mut *tx).await?;
            tx.commit().await
        };
        tokio::time::timeout(self.timeout, run)
            .await
            .map_err(|_| Error::Uncertain)?
            .map_err(sql_error)
    }

    /// Deletes at most `limit` expired objects in this tenant. Concurrent sweeps
    /// skip rows another transaction already owns. A database clock check
    /// guards against early deletion by a fast worker clock.
    pub async fn sweep(
        &self,
        tenant: &Tenant,
        cutoff: DateTime<Utc>,
        limit: u16,
    ) -> Result<u64, Error> {
        if !(1..=4096).contains(&limit) || cutoff > Utc::now() {
            return Err(Error::Invalid);
        }
        let statement = format!(
            "WITH expired AS (
                SELECT object_name FROM {table}
                WHERE namespace = $1 AND expires_ms < LEAST($2, floor(extract(epoch from statement_timestamp()) * 1000)::bigint)
                ORDER BY expires_ms, object_name FOR UPDATE SKIP LOCKED LIMIT $3
             )
             DELETE FROM {table} AS owned USING expired
             WHERE owned.namespace = $1 AND owned.object_name = expired.object_name",
            table = self.table,
        );
        let namespace = self.authority.namespace(tenant)?;
        let response = tokio::time::timeout(
            self.timeout,
            sqlx::query(&statement)
                .bind(namespace)
                .bind(cutoff.timestamp_millis())
                .bind(i64::from(limit))
                .execute(&self.pool),
        )
        .await
        .map_err(|_| Error::Uncertain)?
        .map_err(sql_error)?;
        Ok(response.rows_affected())
    }
}

impl Store for Postgres {
    async fn put(&self, tenant: &Tenant, put: Put<'_>) -> Result<Token, Error> {
        let (token, record) = self.authority.issue(tenant, put)?;
        let namespace = self.authority.namespace(tenant)?;
        let statement = format!(
            "INSERT INTO {} (namespace, object_name, expires_ms, mime, body)
             VALUES ($1, $2, $3, $4, $5) ON CONFLICT (namespace, object_name) DO NOTHING",
            self.table,
        );
        let result = tokio::time::timeout(
            self.timeout,
            sqlx::query(&statement)
                .bind(namespace)
                .bind(token.name(&record))
                .bind(record.expires)
                .bind(put.content_type)
                .bind(put.bytes)
                .execute(&self.pool),
        )
        .await
        .map_err(|_| Error::Uncertain)?
        .map_err(sql_error)?;
        if result.rows_affected() == 0 {
            self.load(tenant, &token).await?;
        }
        Ok(token)
    }

    async fn load(&self, tenant: &Tenant, token: &Token) -> Result<Payload, Error> {
        let record = self.authority.verify(tenant, token)?;
        let namespace = self.authority.namespace(tenant)?;
        // Apply size and metadata bounds on the server before fetching the BYTEA.
        let statement = format!(
            "SELECT CASE WHEN octet_length(body) = $3 AND mime = $4 AND expires_ms = $5
                    THEN body ELSE NULL END
             FROM {} WHERE namespace = $1 AND object_name = $2",
            self.table,
        );
        let response: Option<Option<Vec<u8>>> = tokio::time::timeout(
            self.timeout,
            sqlx::query_scalar(&statement)
                .bind(namespace)
                .bind(token.name(&record))
                .bind(record.length as i32)
                .bind(&record.content_type)
                .bind(record.expires)
                .fetch_optional(&self.pool),
        )
        .await
        .map_err(|_| Error::Uncertain)?
        .map_err(sql_error)?;
        let body = response
            .ok_or_else(|| record.missing())?
            .ok_or(Error::Corrupt)?;
        record.payload(body)
    }

    async fn delete(&self, tenant: &Tenant, token: &Token) -> Result<(), Error> {
        let record = self.authority.verify(tenant, token)?;
        let namespace = self.authority.namespace(tenant)?;
        let statement = format!(
            "DELETE FROM {} WHERE namespace = $1 AND object_name = $2",
            self.table
        );
        tokio::time::timeout(
            self.timeout,
            sqlx::query(&statement)
                .bind(namespace)
                .bind(token.name(&record))
                .execute(&self.pool),
        )
        .await
        .map_err(|_| Error::Uncertain)?
        .map_err(sql_error)?;
        Ok(())
    }
}

fn identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 48
        && value
            .as_bytes()
            .first()
            .is_some_and(|byte| byte.is_ascii_alphabetic() || *byte == b'_')
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

fn sql_error(error: sqlx::Error) -> Error {
    match error.as_database_error().and_then(|error| error.code()) {
        Some(code) if code == "42501" || code.starts_with("22") || code.starts_with("23") => {
            Error::Rejected
        }
        _ => Error::Uncertain,
    }
}
