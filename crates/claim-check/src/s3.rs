use std::future::Future;
use std::time::Duration;

use aws_sdk_s3::Client;
use aws_sdk_s3::config::retry::RetryConfig;
use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::primitives::ByteStream;
use chrono::{DateTime, Utc};
use tokio::io::AsyncReadExt;

use crate::token::expires;
use crate::{Authority, Error, Payload, Put, Store, Tenant, Token};

/// Immutable claim-check objects in a preprovisioned S3 bucket.
#[derive(Clone)]
pub struct S3 {
    client: Client,
    bucket: String,
    authority: Authority,
    timeout: Duration,
}

impl S3 {
    /// Binds a caller-configured SDK client to an existing general-purpose bucket.
    /// Endpoint, network, credential rotation and bucket policies are application-owned.
    pub fn new(
        client: Client,
        bucket: impl Into<String>,
        authority: Authority,
        timeout: Duration,
    ) -> Result<Self, Error> {
        let bucket = bucket.into();
        if !(3..=63).contains(&bucket.len())
            || !bucket.bytes().all(|byte| {
                byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'.')
            })
            || !(Duration::from_millis(1)..=Duration::from_secs(300)).contains(&timeout)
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
            bucket,
            authority,
            timeout,
        })
    }

    fn prefix(&self, tenant: &Tenant) -> Result<String, Error> {
        Ok(format!(
            "raddle/claim-v1/{}/",
            self.authority.namespace(tenant)?
        ))
    }

    async fn request<T, E: ProvideErrorMetadata>(
        &self,
        operation: impl Future<Output = Result<T, SdkError<E>>>,
    ) -> Result<T, Error> {
        tokio::time::timeout(self.timeout, operation)
            .await
            .map_err(|_| Error::Uncertain)?
            .map_err(classify)
    }

    /// Cleans one bounded native listing page for one trusted tenant.
    /// Persist or pass the returned cursor to continue the same scan. Configure
    /// previous-version cleanup separately on versioned buckets.
    pub async fn sweep(
        &self,
        tenant: &Tenant,
        cutoff: DateTime<Utc>,
        max_entries: u16,
        cursor: Option<&str>,
    ) -> Result<S3Sweep, Error> {
        if !(1..=1000).contains(&max_entries) || cutoff > Utc::now() {
            return Err(Error::Invalid);
        }
        let prefix = self.prefix(tenant)?;
        let output = self
            .request(
                self.client
                    .list_objects_v2()
                    .bucket(&self.bucket)
                    .prefix(&prefix)
                    .max_keys(i32::from(max_entries))
                    .set_continuation_token(cursor.map(str::to_owned))
                    .send(),
            )
            .await?;
        let cursor_next = output
            .next_continuation_token()
            .filter(|value| !value.is_empty());
        if output.contents().len() > usize::from(max_entries)
            || (output.is_truncated() == Some(true) && cursor_next.is_none())
            || cursor_next.is_some_and(|next| cursor == Some(next))
        {
            return Err(Error::Uncertain);
        }
        let mut removed = 0;
        for object in output.contents() {
            let Some(key) = object.key() else { continue };
            if key
                .strip_prefix(&prefix)
                .and_then(expires)
                .is_some_and(|expires| expires < cutoff.timestamp_millis())
            {
                self.request(
                    self.client
                        .delete_object()
                        .bucket(&self.bucket)
                        .key(key)
                        .send(),
                )
                .await?;
                removed += 1;
            }
        }
        Ok(S3Sweep {
            scanned: output.contents().len(),
            removed,
            cursor: cursor_next.map(str::to_owned),
        })
    }
}

/// One scanned S3 listing page.
#[derive(Clone, Eq, PartialEq)]
pub struct S3Sweep {
    /// Count of listing entries inspected, including skips.
    pub scanned: usize,
    /// Count of issued deletes with confirmed S3 acceptance.
    pub removed: usize,
    /// Native continuation token, absent at end of the listing.
    pub cursor: Option<String>,
}

impl Store for S3 {
    async fn put(&self, tenant: &Tenant, put: Put<'_>) -> Result<Token, Error> {
        let (token, record) = self.authority.issue(tenant, put)?;
        let key = self.prefix(tenant)? + &token.name(&record);
        let response = tokio::time::timeout(
            self.timeout,
            self.client
                .put_object()
                .bucket(&self.bucket)
                .key(key)
                .content_type(put.content_type)
                .if_none_match("*")
                .body(ByteStream::from(put.bytes.to_vec()))
                .send(),
        )
        .await
        .map_err(|_| Error::Uncertain)?;
        match response {
            Ok(_) => Ok(token),
            Err(SdkError::ServiceError(context)) if context.raw().status().as_u16() == 412 => {
                // A previous retry may have stored this stable object already.
                // Confirm the prior body rather than overwriting it.
                self.load(tenant, &token).await?;
                Ok(token)
            }
            Err(error) => Err(classify(error)),
        }
    }

    async fn load(&self, tenant: &Tenant, token: &Token) -> Result<Payload, Error> {
        let record = self.authority.verify(tenant, token)?;
        let key = self.prefix(tenant)? + &token.name(&record);
        let read = async {
            let output = self
                .client
                .get_object()
                .bucket(&self.bucket)
                .key(key)
                .send()
                .await
                .map_err(classify)?;
            if output.content_type() != Some(record.content_type.as_str())
                || output
                    .content_length()
                    .is_some_and(|len| len != record.length as i64)
            {
                return Err(Error::Corrupt);
            }
            let mut bytes = Vec::with_capacity(record.length);
            output
                .body
                .into_async_read()
                .take((record.length + 1) as u64)
                .read_to_end(&mut bytes)
                .await
                .map_err(|_| Error::Uncertain)?;
            record.payload(bytes)
        };
        tokio::time::timeout(self.timeout, read)
            .await
            .map_err(|_| Error::Uncertain)?
    }

    async fn delete(&self, tenant: &Tenant, token: &Token) -> Result<(), Error> {
        let record = self.authority.verify(tenant, token)?;
        let key = self.prefix(tenant)? + &token.name(&record);
        self.request(
            self.client
                .delete_object()
                .bucket(&self.bucket)
                .key(key)
                .send(),
        )
        .await?;
        Ok(())
    }
}

fn classify<E: ProvideErrorMetadata>(error: SdkError<E>) -> Error {
    match error {
        SdkError::ConstructionFailure(_) => Error::Invalid,
        SdkError::ServiceError(context) => {
            let status = context.raw().status().as_u16();
            match (context.err().code(), status) {
                (Some("NoSuchKey") | None, 404) => Error::Missing,
                (Some("RequestTimeout" | "SlowDown" | "Throttling"), _) | (_, 408 | 409 | 429) => {
                    Error::Uncertain
                }
                (_, 400..=499) => Error::Rejected,
                _ => Error::Uncertain,
            }
        }
        _ => Error::Uncertain,
    }
}
