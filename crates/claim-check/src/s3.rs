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
        let client = configured_client(client, &bucket, timeout)?;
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

#[cfg(feature = "message-data")]
/// A read-only foreign MessageData repository in one configured S3 bucket.
#[derive(Clone)]
pub struct SharedS3 {
    client: Client,
    bucket: String,
    prefix: String,
    timeout: Duration,
}

#[cfg(feature = "message-data")]
impl SharedS3 {
    /// Selects an existing bucket and trusted prefix. Use a tenant-specific
    /// bucket or prefix and read-only credentials. An empty prefix selects the
    /// bucket root; a nonempty prefix must end in `/`.
    pub fn new(
        client: Client,
        bucket: impl Into<String>,
        prefix: impl Into<String>,
        timeout: Duration,
    ) -> Result<Self, Error> {
        let bucket = bucket.into();
        let prefix = prefix.into();
        if prefix.len() > 1023
            || (!prefix.is_empty() && !prefix.ends_with('/'))
            || prefix.chars().any(char::is_control)
        {
            return Err(Error::Invalid);
        }
        let client = configured_client(client, &bucket, timeout)?;
        Ok(Self {
            client,
            bucket,
            prefix,
            timeout,
        })
    }

    /// Reads only a decoded `urn:file` reference, within the configured bucket
    /// and prefix. Neither address query data nor sender-supplied credentials
    /// are used. Both stored and expanded bytes must fit `max_bytes`.
    pub async fn load(
        &self,
        reference: &crate::message_data::Reference,
        max_bytes: usize,
    ) -> Result<Vec<u8>, Error> {
        crate::message_data::validate_limit(max_bytes)?;
        let suffix = reference.file_key().ok_or(Error::Rejected)?;
        if self.prefix.len() + suffix.len() > 1024 {
            return Err(Error::Rejected);
        }
        let key = format!("{}{suffix}", self.prefix);
        let stored = tokio::time::timeout(self.timeout, async {
            let object = self
                .client
                .get_object()
                .bucket(&self.bucket)
                .key(key)
                .send()
                .await
                .map_err(|error| match error {
                    SdkError::ServiceError(context) if context.err().is_no_such_key() => {
                        Error::Missing
                    }
                    error => classify(error),
                })?;
            if object
                .content_length()
                .is_some_and(|len| len > max_bytes as i64)
            {
                return Err(Error::Rejected);
            }
            let mut bytes = Vec::new();
            object
                .body
                .into_async_read()
                .take(max_bytes as u64 + 1)
                .read_to_end(&mut bytes)
                .await
                .map_err(|_| Error::Uncertain)?;
            Ok(bytes)
        })
        .await
        .map_err(|_| Error::Uncertain)??;
        reference.materialize(stored, max_bytes)
    }
}

fn configured_client(client: Client, bucket: &str, timeout: Duration) -> Result<Client, Error> {
    if !(3..=63).contains(&bucket.len())
        || !bucket.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'.')
        })
        || !(Duration::from_millis(1)..=Duration::from_secs(300)).contains(&timeout)
    {
        return Err(Error::Invalid);
    }
    Ok(Client::from_conf(
        client
            .config()
            .to_builder()
            .retry_config(RetryConfig::disabled())
            .build(),
    ))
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
            Err(SdkError::ServiceError(context))
                if context.raw().status().as_u16() == 412
                    && context.err().code() == Some("PreconditionFailed") =>
            {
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
                .map_err(|error| match error {
                    SdkError::ServiceError(context)
                        if context.raw().status().as_u16() == 404
                            && context.err().is_no_such_key() =>
                    {
                        record.missing()
                    }
                    error => classify(error),
                })?;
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
            classify_service(context.err().code(), status)
        }
        _ => Error::Uncertain,
    }
}

fn classify_service(code: Option<&str>, status: u16) -> Error {
    match (code, status) {
        (
            Some(
                "ExpiredToken"
                | "ExpiredTokenException"
                | "RequestTimeout"
                | "RequestTimeoutException"
                | "SlowDown"
                | "Throttling"
                | "ThrottlingException"
                | "RequestThrottled"
                | "TokenRefreshRequired",
            ),
            _,
        )
        | (_, 408 | 409 | 429) => Error::Uncertain,
        (_, 400..=499) => Error::Rejected,
        _ => Error::Uncertain,
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use aws_sdk_s3::config::{Credentials, Region};
    use chrono::TimeDelta;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;
    use tokio::task::JoinHandle;
    use uuid::Uuid;

    use super::*;

    async fn fixture(
        method: &'static str,
        status: &str,
        code: Option<&str>,
    ) -> (S3, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = listener.local_addr().unwrap();
        let body = code.map_or_else(String::new, |code| {
            format!("<Error><Code>{code}</Code></Error>")
        });
        let response = format!(
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\nContent-Type: application/xml\r\nConnection: close\r\n\r\n{body}",
            body.len(),
        );
        let request = tokio::spawn(async move {
            tokio::time::timeout(Duration::from_secs(5), async {
                let (socket, _) = listener.accept().await.unwrap();
                let mut socket = BufReader::new(socket);
                let mut line = String::new();
                socket.read_line(&mut line).await.unwrap();
                assert!(line.starts_with(method), "{line}");
                let mut signed = false;
                let mut length = 0;
                loop {
                    line.clear();
                    assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
                    let lower = line.to_ascii_lowercase();
                    signed |= lower.starts_with("authorization: aws4-hmac-sha256 ");
                    if let Some(value) = lower.strip_prefix("content-length:") {
                        length = value.trim().parse::<usize>().unwrap();
                    }
                    if line == "\r\n" {
                        break;
                    }
                }
                assert!(signed);
                assert!(length <= 32);
                let mut bytes = [0; 32];
                socket.read_exact(&mut bytes[..length]).await.unwrap();
                // Dropping the connection after receiving the body leaves the PUT outcome ambiguous.
                if !response.starts_with("HTTP/1.1 \r\n") {
                    socket
                        .get_mut()
                        .write_all(response.as_bytes())
                        .await
                        .unwrap();
                    socket.get_mut().shutdown().await.unwrap();
                }
            })
            .await
            .unwrap();
        });
        let client = Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version_latest()
                .force_path_style(true)
                .region(Region::new("us-east-1"))
                .credentials_provider(Credentials::new(
                    "fixture",
                    "fixture",
                    Some("temporary-fixture".into()),
                    None,
                    "loopback",
                ))
                .endpoint_url(format!("http://{endpoint}"))
                .build(),
        );
        let authority = Authority::new(Uuid::new_v4(), [1; 32], 1024).unwrap();
        (
            S3::new(client, "fixture-bucket", authority, Duration::from_secs(5)).unwrap(),
            request,
        )
    }

    #[tokio::test]
    async fn sdk_get_distinguishes_a_known_missing_key_from_permission_and_refresh() {
        for (status, code, expected) in [
            ("404 Not Found", Some("NoSuchKey"), Error::Missing),
            ("404 Not Found", Some("NoSuchBucket"), Error::Rejected),
            ("404 Not Found", None, Error::Rejected),
            ("403 Forbidden", Some("AccessDenied"), Error::Rejected),
            ("403 Forbidden", None, Error::Rejected),
            ("403 Forbidden", Some("ExpiredToken"), Error::Uncertain),
        ] {
            let (store, request) = fixture("GET /fixture-bucket/raddle/", status, code).await;
            let tenant = Tenant::new("fixture").unwrap();
            let (token, _) = store.authority.issue(&tenant, sample()).unwrap();
            assert_eq!(store.load(&tenant, &token).await.err(), Some(expected));
            request.await.unwrap();
        }
        let (store, request) = fixture(
            "GET /fixture-bucket/?list-type=2",
            "403 Forbidden",
            Some("AccessDenied"),
        )
        .await;
        let tenant = Tenant::new("fixture").unwrap();
        assert_eq!(
            store.sweep(&tenant, Utc::now(), 1, None).await.err(),
            Some(Error::Rejected)
        );
        request.await.unwrap();
    }

    #[tokio::test]
    async fn sdk_put_preserves_ambiguous_and_retryable_outcomes() {
        for (status, code, expected) in [
            ("400 Bad Request", Some("ExpiredToken"), Error::Uncertain),
            (
                "400 Bad Request",
                Some("ThrottlingException"),
                Error::Uncertain,
            ),
            (
                "503 Service Unavailable",
                Some("SlowDown"),
                Error::Uncertain,
            ),
            (
                "409 Conflict",
                Some("ConditionalRequestConflict"),
                Error::Uncertain,
            ),
            ("403 Forbidden", Some("AccessDenied"), Error::Rejected),
            ("", None, Error::Uncertain),
        ] {
            let (store, request) = fixture("PUT /fixture-bucket/raddle/", status, code).await;
            let tenant = Tenant::new("fixture").unwrap();
            assert_eq!(store.put(&tenant, sample()).await, Err(expected));
            request.await.unwrap();
        }
    }

    fn sample() -> Put<'static> {
        Put {
            id: Uuid::new_v4(),
            bytes: b"test",
            content_type: "application/octet-stream",
            retain_until: Utc::now() + TimeDelta::days(1),
        }
    }
}
