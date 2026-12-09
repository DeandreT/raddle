use std::{
    sync::Arc,
    time::{Duration, SystemTime},
};

use base64::{Engine, engine::general_purpose::STANDARD};
use hmac::{Hmac, Mac};
use reqwest::{
    Client, Method, Response, StatusCode,
    header::{
        AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, ETAG, HeaderMap, HeaderValue, IF_MATCH,
        IF_NONE_MATCH,
    },
};
use sha2::Sha256;
use url::{Host, Url};

use crate::Error;

/// An application-supplied credential. Debug output never exposes its material.
#[derive(Clone)]
pub struct Credentials(Arc<Credential>);

enum Credential {
    SharedKey { account: String, key: Vec<u8> },
    Bearer(HeaderValue),
}

impl Credentials {
    /// Supplies an Azure storage account name and Base64 shared key.
    pub fn shared_key(account: &str, key: &str) -> Result<Self, Error> {
        if !(3..=24).contains(&account.len()) || !account.bytes().all(lower_alphanumeric) {
            return Err(Error::Invalid);
        }
        if key.len() > 256 {
            return Err(Error::Invalid);
        }
        let key = STANDARD.decode(key).map_err(|_| Error::Invalid)?;
        if !(16..=128).contains(&key.len()) {
            return Err(Error::Invalid);
        }
        Ok(Self(Arc::new(Credential::SharedKey {
            account: account.into(),
            key,
        })))
    }

    /// Uses an application-obtained Azure Storage access token for this client.
    /// Replace the configured client when the token rotates.
    pub fn bearer(token: &str) -> Result<Self, Error> {
        if token.is_empty() || token.len() > 8192 {
            return Err(Error::Invalid);
        }
        let mut value =
            HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| Error::Invalid)?;
        value.set_sensitive(true);
        Ok(Self(Arc::new(Credential::Bearer(value))))
    }
}

/// The last confirmed Azure ETag of a blob.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Revision(HeaderValue);

/// Optional write fence for a block blob.
#[derive(Clone, Copy, Debug)]
pub enum Condition<'a> {
    /// Unconditional replacement.
    Any,
    /// Refuse to replace a blob that already exists.
    Absent,
    /// Replace only the supplied ETag.
    Match(&'a Revision),
}

/// Bounded bytes and assigned MIME type of one retrieved blob.
pub struct Blob {
    /// Exact stored bytes.
    pub bytes: Vec<u8>,
    /// HTTP content type.
    pub content_type: String,
    /// Read ETag for conditional changes.
    pub revision: Revision,
}

/// An existing Azure Blob account/container binding chosen by the application.
#[derive(Clone)]
pub struct Container {
    client: Client,
    url: Url,
    credentials: Credentials,
    max_bytes: usize,
}

impl Container {
    /// Selects a container and caps entire requests and blob sizes.
    pub fn new(
        endpoint: &str,
        container: &str,
        credentials: Credentials,
        timeout: Duration,
        max_bytes: usize,
    ) -> Result<Self, Error> {
        let mut url = Url::parse(endpoint).map_err(|_| Error::Invalid)?;
        let loopback = match url.host() {
            Some(Host::Ipv4(ip)) => ip.is_loopback(),
            Some(Host::Ipv6(ip)) => ip.is_loopback(),
            _ => false,
        };
        if !(url.scheme() == "https" || (url.scheme() == "http" && loopback))
            || url.host().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
            || !(3..=63).contains(&container.len())
            || !container
                .bytes()
                .all(|byte| lower_alphanumeric(byte) || byte == b'-')
            || container.starts_with('-')
            || container.ends_with('-')
            || container.contains("--")
            || !(Duration::from_millis(1)..=Duration::from_secs(300)).contains(&timeout)
            || !(1..=16 * 1024 * 1024).contains(&max_bytes)
        {
            return Err(Error::Invalid);
        }
        url.path_segments_mut()
            .map_err(|_| Error::Invalid)?
            .pop_if_empty()
            .push(container);
        let client = Client::builder()
            .timeout(timeout)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| Error::Invalid)?;
        Ok(Self {
            client,
            url,
            credentials,
            max_bytes,
        })
    }

    /// Explicit container provisioning. Ordinary reads and writes never call it.
    /// An existing container returns a conflict.
    pub async fn create_container(&self) -> Result<(), Error> {
        let mut url = self.url.clone();
        url.set_query(Some("restype=container"));
        let response = self
            .request(Method::PUT, url, HeaderMap::new(), None)
            .await?;
        if response.status().is_success() {
            Ok(())
        } else {
            Err(classify(&response))
        }
    }

    /// Reads one blob. Missing objects are distinct from missing containers.
    pub async fn get(&self, name: &str) -> Result<Option<Blob>, Error> {
        let mut response = self
            .request(Method::GET, self.blob_url(name)?, HeaderMap::new(), None)
            .await?;
        if !response.status().is_success() {
            return if error_code(&response) == Some("BlobNotFound") {
                Ok(None)
            } else {
                Err(classify(&response))
            };
        }
        let declared = response.content_length().ok_or(Error::Content)?;
        let length = usize::try_from(declared).map_err(|_| Error::Content)?;
        if length > self.max_bytes {
            return Err(Error::Content);
        }
        let mime = response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .ok_or(Error::Content)?
            .to_owned();
        let revision = revision(&response)?;
        let mut bytes = Vec::with_capacity(length);
        while let Some(chunk) = response.chunk().await.map_err(|_| Error::Uncertain)? {
            if chunk.len() > length - bytes.len() {
                return Err(Error::Content);
            }
            bytes.extend_from_slice(&chunk);
        }
        if bytes.len() != length {
            return Err(Error::Content);
        }
        Ok(Some(Blob {
            bytes,
            content_type: mime,
            revision,
        }))
    }

    /// Writes a block blob and returns its confirmed ETag.
    pub async fn put(
        &self,
        name: &str,
        data: &[u8],
        content_type: &str,
        condition: Condition<'_>,
    ) -> Result<Revision, Error> {
        if data.len() > self.max_bytes {
            return Err(Error::Content);
        }
        let mut headers = HeaderMap::new();
        headers.insert("x-ms-blob-type", HeaderValue::from_static("BlockBlob"));
        headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_str(content_type).map_err(|_| Error::Content)?,
        );
        headers.insert(CONTENT_LENGTH, HeaderValue::from(data.len()));
        match condition {
            Condition::Any => {}
            Condition::Absent => {
                headers.insert(IF_NONE_MATCH, HeaderValue::from_static("*"));
            }
            Condition::Match(tag) => {
                headers.insert(IF_MATCH, tag.0.clone());
            }
        }
        let response = self
            .request(Method::PUT, self.blob_url(name)?, headers, Some(data))
            .await?;
        if response.status().is_success() {
            revision(&response)
        } else {
            Err(classify(&response))
        }
    }

    /// Deletes a blob, optionally fenced by its ETag. A missing blob is a
    /// no-op for unconditional deletes; missing conditional deletes conflict.
    pub async fn delete(&self, name: &str, expected: Option<&Revision>) -> Result<bool, Error> {
        let mut headers = HeaderMap::new();
        if let Some(tag) = expected {
            headers.insert(IF_MATCH, tag.0.clone());
        }
        let response = self
            .request(Method::DELETE, self.blob_url(name)?, headers, None)
            .await?;
        if response.status().is_success() {
            Ok(true)
        } else if error_code(&response) == Some("BlobNotFound") {
            if expected.is_some() {
                Err(Error::Conflict)
            } else {
                Ok(false)
            }
        } else {
            Err(classify(&response))
        }
    }

    fn blob_url(&self, name: &str) -> Result<Url, Error> {
        if name.is_empty() || name.len() > 1024 || name.chars().any(char::is_control) {
            return Err(Error::Invalid);
        }
        let mut url = self.url.clone();
        let mut path = url.path_segments_mut().map_err(|_| Error::Invalid)?;
        for part in name.split('/') {
            if part.is_empty() || matches!(part, "." | "..") {
                return Err(Error::Invalid);
            }
            path.push(part);
        }
        drop(path);
        Ok(url)
    }

    async fn request(
        &self,
        method: Method,
        url: Url,
        mut headers: HeaderMap,
        bytes: Option<&[u8]>,
    ) -> Result<Response, Error> {
        headers.insert(
            "x-ms-date",
            HeaderValue::from_str(&httpdate::fmt_http_date(SystemTime::now()))
                .map_err(|_| Error::Invalid)?,
        );
        headers.insert("x-ms-version", HeaderValue::from_static("2021-12-02"));
        let auth = match self.credentials.0.as_ref() {
            Credential::Bearer(value) => value.clone(),
            Credential::SharedKey { account, key } => {
                signed(&method, &url, &headers, account, key)?
            }
        };
        headers.insert(AUTHORIZATION, auth);
        let request = self.client.request(method, url).headers(headers);
        let request = if let Some(bytes) = bytes {
            request.body(bytes.to_vec())
        } else {
            request
        };
        request.send().await.map_err(|_| Error::Uncertain)
    }
}

fn signed(
    method: &Method,
    url: &Url,
    headers: &HeaderMap,
    account: &str,
    key: &[u8],
) -> Result<HeaderValue, Error> {
    let mut canonical = format!("{method}\n");
    for name in [
        "content-encoding",
        "content-language",
        "content-length",
        "content-md5",
        "content-type",
        "date",
        "if-modified-since",
        "if-match",
        "if-none-match",
        "if-unmodified-since",
        "range",
    ] {
        let value = headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("");
        if name != "content-length" || value != "0" {
            canonical.push_str(value);
        }
        canonical.push('\n');
    }
    for name in ["x-ms-blob-type", "x-ms-date", "x-ms-version"] {
        if let Some(value) = headers.get(name) {
            canonical.push_str(name);
            canonical.push(':');
            canonical.push_str(value.to_str().map_err(|_| Error::Invalid)?);
            canonical.push('\n');
        }
    }
    canonical.push('/');
    canonical.push_str(account);
    canonical.push_str(url.path());
    if url.query().is_some() {
        // The fixed explicit container request is the only request with a query.
        canonical.push_str("\nrestype:container");
    }
    let mut mac = Hmac::<Sha256>::new_from_slice(key).map_err(|_| Error::Invalid)?;
    mac.update(canonical.as_bytes());
    let signature = STANDARD.encode(mac.finalize().into_bytes());
    let mut auth = HeaderValue::from_str(&format!("SharedKey {account}:{signature}"))
        .map_err(|_| Error::Invalid)?;
    auth.set_sensitive(true);
    Ok(auth)
}

fn lower_alphanumeric(byte: u8) -> bool {
    byte.is_ascii_lowercase() || byte.is_ascii_digit()
}

fn revision(response: &Response) -> Result<Revision, Error> {
    response
        .headers()
        .get(ETAG)
        .cloned()
        .map(Revision)
        .ok_or(Error::Uncertain)
}

fn error_code(response: &Response) -> Option<&str> {
    response
        .headers()
        .get("x-ms-error-code")
        .and_then(|value| value.to_str().ok())
}

fn classify(response: &Response) -> Error {
    match (response.status(), error_code(response)) {
        (_, Some("ContainerNotFound")) => Error::ContainerMissing,
        (StatusCode::PRECONDITION_FAILED, _)
        | (_, Some("BlobAlreadyExists" | "ContainerAlreadyExists")) => Error::Conflict,
        (StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_MANY_REQUESTS, _) => Error::Uncertain,
        (status, _) if status.is_server_error() => Error::Uncertain,
        _ => Error::Rejected,
    }
}
