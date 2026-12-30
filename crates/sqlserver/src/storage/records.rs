use futures_util::io::{AsyncRead, AsyncWrite};
use raddle::wire::Envelope;
use serde::{Serialize, de::DeserializeOwned};
use uuid::Uuid;

use super::{Error, Scope, validate_key};

/// A document or saga's monotonically increasing version.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SagaVersion(i64);

impl SagaVersion {
    /// The value reported by the database.
    pub fn get(self) -> i64 {
        self.0
    }
}

/// A typed document or saga state and its optimistic concurrency token.
pub struct Document<T> {
    /// The decoded JSON value.
    pub value: T,
    /// The token to supply to a conditional update or completion.
    pub version: SagaVersion,
}

/// Original event at a contiguous stream revision.
pub struct Event {
    /// Revision within the named stream.
    pub revision: u64,
    /// Original native envelope.
    pub envelope: Envelope,
}

#[derive(Clone, Copy)]
enum Record {
    Document,
    Saga,
}

impl Record {
    fn names(self) -> (&'static str, &'static str, &'static str, &'static str) {
        match self {
            Self::Document => ("raddle_documents", "collection", "document_id", "document"),
            Self::Saga => ("raddle_sagas", "category", "saga_id", "state"),
        }
    }
}

impl<S> Scope<'_, S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    /// Reads a document from this tenant's collection.
    pub async fn load_document<T: DeserializeOwned>(
        &mut self,
        collection: &str,
        id: &str,
    ) -> Result<Option<Document<T>>, Error> {
        self.load_record(Record::Document, collection, id).await
    }

    /// Creates a document (`None`) or updates its exact version.
    pub async fn save_document<T: Serialize + Sync>(
        &mut self,
        collection: &str,
        id: &str,
        expected: Option<SagaVersion>,
        value: &T,
    ) -> Result<SagaVersion, Error> {
        self.save_record(Record::Document, collection, id, expected, value)
            .await
    }

    /// Reads the current state for an exact string saga identity.
    pub async fn load_saga<T: DeserializeOwned>(
        &mut self,
        category: &str,
        id: &str,
    ) -> Result<Option<Document<T>>, Error> {
        self.load_record(Record::Saga, category, id).await
    }

    /// Creates or conditionally updates a string saga.
    pub async fn save_saga<T: Serialize + Sync>(
        &mut self,
        category: &str,
        id: &str,
        expected: Option<SagaVersion>,
        value: &T,
    ) -> Result<SagaVersion, Error> {
        self.save_record(Record::Saga, category, id, expected, value)
            .await
    }

    /// Completes an exact version. The retained version fences old writers if
    /// the same string identity is later recreated.
    pub async fn complete_saga(
        &mut self,
        category: &str,
        id: &str,
        version: SagaVersion,
    ) -> Result<(), Error> {
        self.start_write();
        let result = self.complete_saga_inner(category, id, version).await;
        self.finish_write(result)
    }

    async fn complete_saga_inner(
        &mut self,
        category: &str,
        id: &str,
        version: SagaVersion,
    ) -> Result<(), Error> {
        validate_key(category)?;
        validate_key(id)?;
        let table = self.table("raddle_sagas");
        self.one(format!(
            "UPDATE {table} SET state=NULL,version=version+1 OUTPUT inserted.version
             WHERE tenant=@P1 AND category=@P2 AND saga_id=@P3 AND version=@P4 AND state IS NOT NULL"
        ), &[&self.tenant.as_bytes(), &category.as_bytes(), &id.as_bytes(), &version.0])
            .await?.ok_or(Error::Conflict)?;
        Ok(())
    }

    async fn load_record<T: DeserializeOwned>(
        &mut self,
        record: Record,
        category: &str,
        id: &str,
    ) -> Result<Option<Document<T>>, Error> {
        validate_key(category)?;
        validate_key(id)?;
        let (table, group, key, body) = record.names();
        let table = self.table(table);
        let row = self
            .one(
                format!(
                    "SELECT version,{body} FROM {table}
             WHERE tenant=@P1 AND {group}=@P2 AND {key}=@P3 AND {body} IS NOT NULL"
                ),
                &[
                    &self.tenant.as_bytes(),
                    &category.as_bytes(),
                    &id.as_bytes(),
                ],
            )
            .await?;
        row.map(|row| {
            let version = row.try_get::<i64, _>(0)?.ok_or(Error::Corrupt)?;
            let stored = row.try_get::<&str, _>(1)?.ok_or(Error::Corrupt)?;
            Ok(Document {
                value: serde_json::from_str(stored)?,
                version: SagaVersion(version),
            })
        })
        .transpose()
    }

    async fn save_record<T: Serialize + Sync>(
        &mut self,
        record: Record,
        category: &str,
        id: &str,
        expected: Option<SagaVersion>,
        value: &T,
    ) -> Result<SagaVersion, Error> {
        self.start_write();
        let result = self
            .save_record_inner(record, category, id, expected, value)
            .await;
        self.finish_write(result)
    }

    async fn save_record_inner<T: Serialize + Sync>(
        &mut self,
        record: Record,
        category: &str,
        id: &str,
        expected: Option<SagaVersion>,
        value: &T,
    ) -> Result<SagaVersion, Error> {
        validate_key(category)?;
        validate_key(id)?;
        let encoded = serde_json::to_value(value)?;
        if !(encoded.is_object() || encoded.is_array()) {
            return Err(Error::Invalid("record JSON must be an object or array"));
        }
        let encoded = serde_json::to_string(&encoded)?;
        let (table, group, key, body) = record.names();
        let table = self.table(table);
        let row = self
            .one(
                format!(
                    "UPDATE {table} WITH (UPDLOCK,HOLDLOCK)
             SET {body}=@P4,version=version+1 OUTPUT inserted.version
             WHERE tenant=@P1 AND {group}=@P2 AND {key}=@P3
               AND ((@P5 IS NULL AND {body} IS NULL) OR (version=@P5 AND {body} IS NOT NULL));"
                ),
                &[
                    &self.tenant.as_bytes(),
                    &category.as_bytes(),
                    &id.as_bytes(),
                    &encoded,
                    &expected.map(|version| version.0),
                ],
            )
            .await?;
        let row = if row.is_none() && expected.is_none() {
            self.one(
                format!(
                "INSERT INTO {table}(tenant,{group},{key},{body},version) OUTPUT inserted.version
                 SELECT @P1,@P2,@P3,@P4,1 WHERE NOT EXISTS (
                    SELECT 1 FROM {table} WITH (UPDLOCK,HOLDLOCK)
                    WHERE tenant=@P1 AND {group}=@P2 AND {key}=@P3);"
            ),
                &[
                    &self.tenant.as_bytes(),
                    &category.as_bytes(),
                    &id.as_bytes(),
                    &encoded,
                ],
            )
            .await?
        } else {
            row
        };
        Ok(SagaVersion(
            row.ok_or(Error::Conflict)?
                .try_get::<i64, _>(0)?
                .ok_or(Error::Corrupt)?,
        ))
    }

    /// Appends a bounded batch to the exact revision of one stream. Revision
    /// zero creates a new stream. The caller's business writes and outbox
    /// staging can use the same transaction.
    pub async fn append_events(
        &mut self,
        stream: Uuid,
        expected: u64,
        envelopes: &[Envelope],
    ) -> Result<u64, Error> {
        self.start_write();
        let result = self.append_events_inner(stream, expected, envelopes).await;
        self.finish_write(result)
    }

    async fn append_events_inner(
        &mut self,
        stream: Uuid,
        expected: u64,
        envelopes: &[Envelope],
    ) -> Result<u64, Error> {
        if stream.is_nil() || !(1..=256).contains(&envelopes.len()) {
            return Err(Error::Invalid("event stream or batch"));
        }
        let expected = i64::try_from(expected).map_err(|_| Error::Invalid("stream revision"))?;
        let next = expected
            .checked_add(envelopes.len() as i64)
            .ok_or(Error::Invalid("stream revision"))?;
        let frames = envelopes
            .iter()
            .map(|envelope| {
                envelope.validate(Default::default())?;
                envelope.to_vec()
            })
            .collect::<Result<Vec<_>, _>>()?;
        let head = self.table("raddle_event_streams");
        let table = self.table("raddle_events");
        let key = stream.as_bytes().as_slice();
        let row = if expected == 0 {
            self.one(format!(
                "INSERT INTO {head}(tenant,stream_id,revision) OUTPUT inserted.revision
                 SELECT @P1,@P2,@P3 WHERE NOT EXISTS (
                     SELECT 1 FROM {head} WITH (UPDLOCK,HOLDLOCK) WHERE tenant=@P1 AND stream_id=@P2);"
            ), &[&self.tenant.as_bytes(), &key, &next]).await?
        } else {
            self.one(
                format!(
                    "UPDATE {head} SET revision=@P3 OUTPUT inserted.revision
                 WHERE tenant=@P1 AND stream_id=@P2 AND revision=@P4;"
                ),
                &[&self.tenant.as_bytes(), &key, &next, &expected],
            )
            .await?
        };
        if row.is_none() {
            return Err(Error::Conflict);
        }
        let sql = format!(
            "INSERT INTO {table}(tenant,stream_id,revision,event_id,envelope) VALUES (@P1,@P2,@P3,@P4,@P5);"
        );
        for (index, (envelope, bytes)) in envelopes.iter().zip(frames).enumerate() {
            self.client
                .execute(
                    &sql,
                    &[
                        &self.tenant.as_bytes(),
                        &key,
                        &(expected + index as i64 + 1),
                        &envelope.id().as_bytes().as_slice(),
                        &bytes.as_slice(),
                    ],
                )
                .await?;
        }
        Ok(next as u64)
    }

    /// Reads a bounded page of original events after an exclusive revision.
    pub async fn events(
        &mut self,
        stream: Uuid,
        after: u64,
        limit: u32,
    ) -> Result<Vec<Event>, Error> {
        if stream.is_nil() || !(1..=256).contains(&limit) {
            return Err(Error::Invalid("event stream or page"));
        }
        let after = i64::try_from(after).map_err(|_| Error::Invalid("stream revision"))?;
        let table = self.table("raddle_events");
        let rows = self
            .client
            .query(
                format!(
                    "SELECT TOP (@P4) revision,event_id,envelope FROM {table}
             WHERE tenant=@P1 AND stream_id=@P2 AND revision>@P3 ORDER BY revision"
                ),
                &[
                    &self.tenant.as_bytes(),
                    &stream.as_bytes().as_slice(),
                    &after,
                    &(limit as i32),
                ],
            )
            .await?
            .into_first_result()
            .await?;
        rows.into_iter()
            .enumerate()
            .map(|(index, row)| {
                let revision = row.try_get::<i64, _>(0)?.ok_or(Error::Corrupt)?;
                let id = row.try_get::<&[u8], _>(1)?.ok_or(Error::Corrupt)?;
                let stored = row.try_get::<&[u8], _>(2)?.ok_or(Error::Corrupt)?;
                let envelope = Envelope::from_slice(stored, Default::default())?;
                if Some(revision) != after.checked_add(index as i64 + 1)
                    || envelope.id().as_bytes() != id
                {
                    return Err(Error::Corrupt);
                }
                Ok(Event {
                    revision: revision as u64,
                    envelope,
                })
            })
            .collect()
    }
}
