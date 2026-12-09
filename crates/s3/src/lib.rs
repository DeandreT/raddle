//! Explicit, tenant-scoped S3 document and saga mappings.

use std::{
    future::Future,
    io::{Read, Write},
    sync::Arc,
    time::Duration,
};

use aws_sdk_s3::{
    Client,
    config::retry::RetryConfig,
    error::{ProvideErrorMetadata, SdkError},
    primitives::ByteStream,
};
use flate2::{Compression, read::MultiGzDecoder, write::GzEncoder};
use raddle::SubscriptionName;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::io::AsyncReadExt;
use uuid::Uuid;

/// Redacted outcome of a single object operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// A supplied scope, setting, or revision is invalid for this operation.
    #[error("invalid S3 collection configuration or identity")]
    Invalid,
    /// The current object's ETag did not satisfy the condition.
    #[error("S3 saga revision conflict")]
    Conflict,
    /// The object could not be encoded or decoded within the configured limit.
    #[error("invalid or oversized S3 object content")]
    Content,
    /// S3 explicitly refused the request.
    #[error("S3 collection operation rejected")]
    Rejected,
    /// Completion was not confirmed. A write may have applied.
    #[error("S3 collection operation outcome uncertain")]
    Uncertain,
}

/// An application-owned connection to an existing general-purpose bucket.
#[derive(Clone)]
pub struct Bucket {
    client: Client,
    name: String,
    deadline: Duration,
    max_bytes: usize,
    scope: Arc<()>,
}

impl Bucket {
    /// Configures the deadline and maximum stored and decoded object length.
    /// The selected SDK client owns endpoints and credentials. Automatic
    /// retries are disabled so ambiguous writes are surfaced to the caller.
    pub fn new(
        client: Client,
        name: impl Into<String>,
        deadline: Duration,
        max_bytes: usize,
    ) -> Result<Self, Error> {
        let name = name.into();
        if !(3..=63).contains(&name.len())
            || !name.bytes().all(|byte| {
                byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'.')
            })
            || !(Duration::from_millis(1)..=Duration::from_secs(300)).contains(&deadline)
            || !(1..=16 * 1024 * 1024).contains(&max_bytes)
        {
            return Err(Error::Invalid);
        }
        let client = Client::from_conf(
            client
                .config()
                .to_builder()
                .retry_config(RetryConfig::disabled())
                .build(),
        );
        Ok(Self {
            client,
            name,
            deadline,
            max_bytes,
            scope: Arc::new(()),
        })
    }

    async fn within<T>(
        &self,
        operation: impl Future<Output = Result<T, Error>>,
    ) -> Result<T, Error> {
        tokio::time::timeout(self.deadline, operation)
            .await
            .map_err(|_| Error::Uncertain)?
    }
}

/// Encoding for writes. Reads detect the persisted encoding.
#[derive(Clone, Copy)]
pub enum Encoding {
    /// Uncompressed JSON.
    Json,
    /// Gzip-compressed JSON.
    Gzip,
}

/// Last-write-wins documents in a selected collection.
pub struct Documents<T>(Mapping<T>);

impl<T: Serialize + DeserializeOwned> Documents<T> {
    /// Maps a type and its identity to a stable collection name.
    pub fn new(
        bucket: Bucket,
        name: SubscriptionName,
        identity: fn(&T) -> &str,
        encoding: Encoding,
    ) -> Self {
        Self(Mapping {
            bucket,
            name,
            identity,
            encoding,
            kind: "documents",
        })
    }

    /// Reads an authorized tenant's document immediately.
    pub async fn load(&self, tenant: &str, id: &str) -> Result<Option<T>, Error> {
        let key = self.0.key(tenant, id)?;
        Ok(self.0.get(&key).await?.map(|(document, _)| document))
    }

    /// Replaces the document at its mapped identity immediately.
    pub async fn store(&self, tenant: &str, document: &T) -> Result<(), Error> {
        let key = self.0.key(tenant, (self.0.identity)(document))?;
        self.0.put(&key, document, Condition::None).await?;
        Ok(())
    }

    /// Removes the document; deleting an absent key succeeds.
    pub async fn delete(&self, tenant: &str, id: &str) -> Result<(), Error> {
        self.0.delete(&self.0.key(tenant, id)?, None).await
    }
}

/// Sagas stored with one conditional mutation per object operation.
pub struct Sagas<T>(Mapping<T>);

/// A read or write revision scoped to a single saga object.
pub struct Revision {
    scope: Arc<()>,
    key: String,
    etag: String,
}

impl<T: Serialize + DeserializeOwned> Sagas<T> {
    /// Maps a saga type and its identity to a stable collection name.
    pub fn new(
        bucket: Bucket,
        name: SubscriptionName,
        identity: fn(&T) -> &str,
        encoding: Encoding,
    ) -> Self {
        Self(Mapping {
            bucket,
            name,
            identity,
            encoding,
            kind: "sagas",
        })
    }

    /// Returns the stored saga and its current conditional revision.
    pub async fn load(&self, tenant: &str, id: &str) -> Result<Option<(T, Revision)>, Error> {
        let key = self.0.key(tenant, id)?;
        let Some((body, etag)) = self.0.get::<SagaBody<T>>(&key).await? else {
            return Ok(None);
        };
        Ok(Some((body.value, self.revision(key, etag)?)))
    }

    /// Creates a saga only when the mapped key is currently absent.
    pub async fn create(&self, tenant: &str, saga: &T) -> Result<Revision, Error> {
        let key = self.0.key(tenant, (self.0.identity)(saga))?;
        let tag = self
            .0
            .put(&key, &SagaBody::new(saga), Condition::Absent)
            .await?;
        self.revision(key, tag)
    }

    /// Replaces a saga only when the exact revision is still current.
    pub async fn update(
        &self,
        tenant: &str,
        saga: &T,
        expected: &Revision,
    ) -> Result<Revision, Error> {
        let key = self.0.key(tenant, (self.0.identity)(saga))?;
        self.require_revision(&key, expected)?;
        let tag = self
            .0
            .put(&key, &SagaBody::new(saga), Condition::Match(&expected.etag))
            .await?;
        self.revision(key, tag)
    }

    /// Conditionally deletes a saga. S3 treats an already absent key as success.
    pub async fn complete(&self, tenant: &str, id: &str, expected: &Revision) -> Result<(), Error> {
        let key = self.0.key(tenant, id)?;
        self.require_revision(&key, expected)?;
        self.0.delete(&key, Some(&expected.etag)).await
    }

    fn revision(&self, key: String, etag: Option<String>) -> Result<Revision, Error> {
        let etag = etag
            .filter(|tag| !tag.is_empty() && tag != "*")
            .ok_or(Error::Uncertain)?;
        Ok(Revision {
            scope: self.0.bucket.scope.clone(),
            key,
            etag,
        })
    }

    fn require_revision(&self, key: &str, revision: &Revision) -> Result<(), Error> {
        if key != revision.key || !Arc::ptr_eq(&self.0.bucket.scope, &revision.scope) {
            return Err(Error::Invalid);
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct SagaBody<T> {
    // Distinguishes consecutive writes and completion/recreation of identical
    // state even on buckets whose ETag is only a digest of the object body.
    generation: Uuid,
    value: T,
}

impl<T> SagaBody<T> {
    fn new(value: T) -> Self {
        Self {
            generation: Uuid::new_v4(),
            value,
        }
    }
}

struct Mapping<T> {
    bucket: Bucket,
    name: SubscriptionName,
    identity: fn(&T) -> &str,
    encoding: Encoding,
    kind: &'static str,
}

enum Condition<'a> {
    None,
    Absent,
    Match(&'a str),
}

impl<T> Mapping<T> {
    fn key(&self, tenant: &str, id: &str) -> Result<String, Error> {
        if !valid_segment(tenant, 128) || !valid_segment(id, 256) {
            return Err(Error::Invalid);
        }
        Ok(format!(
            "raddle/{}/v1/{}/{}/{}",
            self.kind,
            self.name.as_str(),
            hex::encode(tenant),
            hex::encode(id),
        ))
    }

    async fn get<D: DeserializeOwned>(
        &self,
        key: &str,
    ) -> Result<Option<(D, Option<String>)>, Error> {
        let bucket = &self.bucket;
        let stored = bucket
            .within(async {
                let object = match bucket
                    .client
                    .get_object()
                    .bucket(&bucket.name)
                    .key(key)
                    .send()
                    .await
                {
                    Ok(object) => object,
                    Err(SdkError::ServiceError(error)) if error.err().is_no_such_key() => {
                        return Ok(None);
                    }
                    Err(error) => return Err(classify(error)),
                };
                if object
                    .content_length()
                    .is_some_and(|size| size > bucket.max_bytes as i64)
                {
                    return Err(Error::Content);
                }
                let encoding = match object.content_encoding() {
                    None | Some("identity") => Encoding::Json,
                    Some("gzip") => Encoding::Gzip,
                    _ => return Err(Error::Content),
                };
                let etag = object.e_tag().map(str::to_owned);
                let mut bytes = Vec::new();
                object
                    .body
                    .into_async_read()
                    .take(bucket.max_bytes as u64 + 1)
                    .read_to_end(&mut bytes)
                    .await
                    .map_err(|_| Error::Uncertain)?;
                Ok(Some((bytes, encoding, etag)))
            })
            .await?;
        let Some((bytes, encoding, etag)) = stored else {
            return Ok(None);
        };
        if bytes.len() > bucket.max_bytes {
            return Err(Error::Content);
        }
        let bytes = match encoding {
            Encoding::Json => bytes,
            Encoding::Gzip => {
                let mut expanded = Vec::new();
                MultiGzDecoder::new(bytes.as_slice())
                    .take(bucket.max_bytes as u64 + 1)
                    .read_to_end(&mut expanded)
                    .map_err(|_| Error::Content)?;
                if expanded.len() > bucket.max_bytes {
                    return Err(Error::Content);
                }
                expanded
            }
        };
        let value = serde_json::from_slice(&bytes).map_err(|_| Error::Content)?;
        Ok(Some((value, etag)))
    }

    async fn put<D: Serialize>(
        &self,
        key: &str,
        value: &D,
        condition: Condition<'_>,
    ) -> Result<Option<String>, Error> {
        let bucket = &self.bucket;
        let bytes = encode(value, self.encoding, bucket.max_bytes)?;
        let mut request = bucket
            .client
            .put_object()
            .bucket(&bucket.name)
            .key(key)
            .content_type("application/json")
            .body(ByteStream::from(bytes));
        if matches!(self.encoding, Encoding::Gzip) {
            request = request.content_encoding("gzip");
        }
        request = match condition {
            Condition::None => request,
            Condition::Absent => request.if_none_match("*"),
            Condition::Match(tag) => request.if_match(tag),
        };
        let output = bucket
            .within(async { request.send().await.map_err(classify) })
            .await?;
        Ok(output.e_tag().map(str::to_owned))
    }

    async fn delete(&self, key: &str, expected: Option<&str>) -> Result<(), Error> {
        let bucket = &self.bucket;
        let request = bucket
            .client
            .delete_object()
            .bucket(&bucket.name)
            .key(key)
            .set_if_match(expected.map(str::to_owned));
        bucket
            .within(async { request.send().await.map_err(classify) })
            .await?;
        Ok(())
    }
}

fn valid_segment(value: &str, max: usize) -> bool {
    !value.trim().is_empty() && value.len() <= max && !value.chars().any(char::is_control)
}

fn encode<T: Serialize>(value: &T, encoding: Encoding, limit: usize) -> Result<Vec<u8>, Error> {
    let mut json = BoundedJson {
        bytes: Vec::new(),
        limit,
    };
    serde_json::to_writer(&mut json, value).map_err(|_| Error::Content)?;
    match encoding {
        Encoding::Json => Ok(json.bytes),
        Encoding::Gzip => {
            let mut gzip = GzEncoder::new(
                BoundedJson {
                    bytes: Vec::new(),
                    limit,
                },
                Compression::fast(),
            );
            gzip.write_all(&json.bytes).map_err(|_| Error::Content)?;
            Ok(gzip.finish().map_err(|_| Error::Content)?.bytes)
        }
    }
}

struct BoundedJson {
    bytes: Vec<u8>,
    limit: usize,
}

impl Write for BoundedJson {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > self.limit - self.bytes.len() {
            return Err(std::io::ErrorKind::FileTooLarge.into());
        }
        self.bytes.write(bytes)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn classify<E: ProvideErrorMetadata>(error: SdkError<E>) -> Error {
    match error {
        SdkError::ConstructionFailure(_) => Error::Invalid,
        SdkError::ServiceError(context) => {
            match (context.raw().status().as_u16(), context.err().code()) {
                (412, _) | (409, Some("ConditionalRequestConflict")) => Error::Conflict,
                (408 | 429 | 500..=599, _) => Error::Uncertain,
                (_, Some("RequestTimeout" | "SlowDown" | "ExpiredToken" | "Throttling")) => {
                    Error::Uncertain
                }
                (400..=499, _) => Error::Rejected,
                _ => Error::Uncertain,
            }
        }
        _ => Error::Uncertain,
    }
}
