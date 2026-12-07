use sha2::{Digest, Sha256};
use sqlx::{MySql, MySqlConnection, Row, pool::PoolConnection};
use uuid::Uuid;

use super::{Error, Listener, config::quote};

pub(super) struct Input {
    pub key: String,
    pub body: Option<Vec<u8>>,
    pub alias: Option<String>,
    pub diagnostic_time: Option<String>,
    pub oversized: bool,
}

impl Input {
    pub fn id(&self) -> Result<Uuid, &'static str> {
        let id = Uuid::parse_str(&self.key).map_err(|_| "invalid-identity")?;
        if id.is_nil() {
            return Err("invalid-identity");
        }
        Ok(id)
    }

    pub fn fingerprint(&self) -> [u8; 32] {
        let mut hash = Sha256::new();
        for field in [
            self.body.as_deref(),
            self.alias.as_deref().map(str::as_bytes),
        ] {
            match field {
                Some(value) => {
                    hash.update([1]);
                    hash.update((value.len() as u64).to_be_bytes());
                    hash.update(value);
                }
                None => hash.update([0]),
            }
        }
        hash.finalize().into()
    }
}

impl Listener {
    /// Checks that the configured source has a transactional provider-native shape.
    /// It never provisions or alters the source.
    pub async fn validate_source(&self) -> Result<(), Error> {
        self.bounded(async {
            let mut tx = self.store.pool.begin().await?;
            self.validate_on(&mut tx).await?;
            tx.commit().await?;
            Ok(())
        })
        .await
    }

    /// Explicitly creates the source table when control is enabled. The catalog
    /// must already exist. Existing tables are validated and are never altered.
    pub async fn provision_source(&self) -> Result<(), Error> {
        if !self.options.control_source {
            return Err(Error::Invalid("source control disabled"));
        }
        self.bounded(async {
            let c = &self.config;
            let alias = c
                .alias_column
                .as_deref()
                .map(|name| format!(", {} VARCHAR(255)", quote(name)))
                .unwrap_or_default();
            sqlx::query(&format!(
                "CREATE TABLE IF NOT EXISTS {} (
                    {} CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
                    {} LONGBLOB, {} DATETIME(6){alias}
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
                c.qualified(),
                quote(&c.id_column),
                quote(&c.body_column),
                quote(&c.timestamp_column)
            ))
            .execute(&self.store.pool)
            .await?;
            let mut tx = self.store.pool.begin().await?;
            self.validate_on(&mut tx).await?;
            tx.commit().await?;
            Ok(())
        })
        .await
    }

    pub(super) async fn bounded<T>(
        &self,
        work: impl Future<Output = Result<T, Error>>,
    ) -> Result<T, Error> {
        tokio::time::timeout(self.options.operation_timeout, work)
            .await
            .map_err(|_| Error::Timeout)?
    }

    pub(super) async fn lock(&self) -> Result<Option<PoolConnection<MySql>>, Error> {
        let mut connection = self.store.pool.acquire().await?;
        // Do not pool an interrupted transaction or leak a session-owned lock.
        connection.close_on_drop();
        let held: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(SHA2(?, 256), 0)")
            .bind(self.config.qualified())
            .fetch_one(&mut *connection)
            .await?;
        match held {
            Some(1) => Ok(Some(connection)),
            Some(0) => Ok(None),
            _ => Err(Error::Conflict),
        }
    }

    pub(super) async fn validate_on(&self, tx: &mut MySqlConnection) -> Result<(), Error> {
        let c = &self.config;
        // Referencing the table first holds its metadata lock until this row
        // transaction ends. A concurrent ALTER cannot switch it to a
        // nontransactional engine between validation and the source DELETE.
        sqlx::query(&format!("SELECT 1 FROM {} LIMIT 0", c.qualified()))
            .execute(&mut *tx)
            .await
            .map_err(|error| match &error {
                sqlx::Error::Database(e) if e.code().as_deref() == Some("42S02") => Error::Schema,
                _ => Error::Database(error),
            })?;
        let engine: Option<String> = sqlx::query_scalar(
            "SELECT ENGINE FROM information_schema.TABLES
             WHERE BINARY TABLE_SCHEMA=? AND BINARY TABLE_NAME=? AND ENGINE='InnoDB'",
        )
        .bind(&c.schema)
        .bind(&c.table)
        .fetch_optional(&mut *tx)
        .await?;
        if engine.is_none() {
            return Err(Error::Schema);
        }
        let fields = sqlx::query(
            "SELECT COLUMN_NAME, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH AS max_chars
               FROM information_schema.COLUMNS WHERE BINARY TABLE_SCHEMA=? AND BINARY TABLE_NAME=?",
        )
        .bind(&c.schema)
        .bind(&c.table)
        .fetch_all(&mut *tx)
        .await?;
        let mut expected = vec![
            (&c.id_column, "char"),
            (&c.body_column, "longblob"),
            (&c.timestamp_column, "datetime"),
        ];
        if let Some(alias) = &c.alias_column {
            expected.push((alias, "varchar"));
        }
        for (name, kind) in expected {
            let mut matched = false;
            for field in &fields {
                if field
                    .try_get::<String, _>("COLUMN_NAME")?
                    .eq_ignore_ascii_case(name)
                {
                    matched = field.try_get::<String, _>("DATA_TYPE")? == kind;
                    if kind == "char" {
                        matched &= field.try_get::<Option<u64>, _>("max_chars")? == Some(36);
                    }
                    break;
                }
            }
            if !matched {
                return Err(Error::Schema);
            }
        }
        let primary: Vec<String> = sqlx::query_scalar(
            "SELECT COLUMN_NAME FROM information_schema.KEY_COLUMN_USAGE
             WHERE BINARY TABLE_SCHEMA=? AND BINARY TABLE_NAME=? AND CONSTRAINT_NAME='PRIMARY'
             ORDER BY ORDINAL_POSITION",
        )
        .bind(&c.schema)
        .bind(&c.table)
        .fetch_all(tx)
        .await?;
        match primary.as_slice() {
            [key] if key.eq_ignore_ascii_case(&c.id_column) => Ok(()),
            _ => Err(Error::Schema),
        }
    }

    pub(super) async fn bind_source(&self, tx: &mut MySqlConnection) -> Result<u64, Error> {
        let c = &self.config;
        sqlx::query(
            "INSERT INTO raddle_mysql_external_sources
                (tenant,source_name,source_schema,source_table,definition) VALUES (?,?,?,?,?)
             ON DUPLICATE KEY UPDATE source_id=source_id",
        )
        .bind(c.tenant.as_bytes())
        .bind(c.source.as_bytes())
        .bind(c.schema.as_bytes())
        .bind(c.table.as_bytes())
        .bind(c.definition()?)
        .execute(&mut *tx)
        .await?;
        self.bound_source(tx).await?.ok_or(Error::Schema)
    }

    pub(super) async fn bound_source(
        &self,
        tx: &mut MySqlConnection,
    ) -> Result<Option<u64>, Error> {
        let c = &self.config;
        let row = sqlx::query(
            "SELECT source_id,source_schema,source_table,definition
             FROM raddle_mysql_external_sources WHERE tenant=? AND source_name=?",
        )
        .bind(c.tenant.as_bytes())
        .bind(c.source.as_bytes())
        .fetch_optional(tx)
        .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        if row.try_get::<&[u8], _>("source_schema")? != c.schema.as_bytes()
            || row.try_get::<&[u8], _>("source_table")? != c.table.as_bytes()
            || row.try_get::<&[u8], _>("definition")? != c.definition()?
        {
            return Err(Error::Schema);
        }
        Ok(Some(row.try_get("source_id")?))
    }

    pub(super) async fn lock_input(
        &self,
        tx: &mut MySqlConnection,
        key: &str,
    ) -> Result<Option<Input>, Error> {
        let c = &self.config;
        let body = quote(&c.body_column);
        let alias = c
            .alias_column
            .as_deref()
            .map(quote)
            .unwrap_or_else(|| "NULL".into());
        let time = quote(&c.timestamp_column);
        let sql = format!(
            "SELECT CASE WHEN OCTET_LENGTH({body}) <= ? THEN {body} END AS body,
                    CASE WHEN OCTET_LENGTH(CONVERT({alias} USING utf8mb4)) <= ?
                         THEN CAST(CONVERT({alias} USING utf8mb4) AS BINARY) END AS alias_value,
                    COALESCE(OCTET_LENGTH({body}),0) > ? OR
                        COALESCE(OCTET_LENGTH(CONVERT({alias} USING utf8mb4)),0) > ? AS oversized,
                    CAST({time} AS CHAR) AS diagnostic_time
              FROM {} WHERE {}=? FOR UPDATE SKIP LOCKED",
            c.qualified(),
            quote(&c.id_column)
        );
        let row = sqlx::query(&sql)
            .bind(self.options.body_bytes)
            .bind(self.options.alias_bytes)
            .bind(self.options.body_bytes)
            .bind(self.options.alias_bytes)
            .bind(key)
            .fetch_optional(tx)
            .await?;
        row.map(|row| {
            let alias: Option<Vec<u8>> = row.try_get("alias_value")?;
            Ok(Input {
                key: key.into(),
                body: row.try_get("body")?,
                alias: alias
                    .map(String::from_utf8)
                    .transpose()
                    .map_err(|_| Error::Schema)?,
                diagnostic_time: row.try_get("diagnostic_time")?,
                oversized: row.try_get("oversized")?,
            })
        })
        .transpose()
    }

    pub(super) async fn delete(&self, tx: &mut MySqlConnection, key: &str) -> Result<(), Error> {
        let result = sqlx::query(&format!(
            "DELETE FROM {} WHERE {}=?",
            self.config.qualified(),
            quote(&self.config.id_column)
        ))
        .bind(key)
        .execute(tx)
        .await?;
        if result.rows_affected() != 1 {
            return Err(Error::Conflict);
        }
        Ok(())
    }
}
