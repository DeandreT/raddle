use std::time::Duration;

use reqwest::{
    Client, Method, Response, StatusCode,
    header::{AUTHORIZATION, CONTENT_TYPE, HeaderValue},
};
use url::{Host, Url};
use uuid::Uuid;

use crate::{Authority, Error, Payload, Put, Store, Tenant, Token, token::Record};

/// Immutable claim checks in an application-chosen Google Cloud Storage bucket.
#[derive(Clone)]
pub struct Gcs {
    client: Client,
    endpoint: Url,
    bucket: String,
    authorization: Option<HeaderValue>,
    authority: Authority,
}

impl Gcs {
    /// Selects a preprovisioned bucket and the application-managed OAuth token.
    /// An unauthenticated client is available only against literal loopback.
    /// Reconfigure the client when the token expires. Lifecycle rules are
    /// managed separately and must allow the application's replay window.
    pub fn new(
        endpoint: &str,
        bucket: &str,
        access_token: Option<&str>,
        authority: Authority,
        timeout: Duration,
    ) -> Result<Self, Error> {
        let endpoint = Url::parse(endpoint).map_err(|_| Error::Invalid)?;
        let loopback = match endpoint.host() {
            Some(Host::Ipv4(ip)) => ip.is_loopback(),
            Some(Host::Ipv6(ip)) => ip.is_loopback(),
            _ => false,
        };
        if !(endpoint.scheme() == "https" || (endpoint.scheme() == "http" && loopback))
            || endpoint.host().is_none()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
            || endpoint.path() != "/"
            || (!loopback && access_token.is_none())
            || !(3..=63).contains(&bucket.len())
            || !bucket.bytes().all(|b| {
                b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'.' | b'_')
            })
            || !(Duration::from_millis(1)..=Duration::from_secs(300)).contains(&timeout)
        {
            return Err(Error::Invalid);
        }
        let authorization = access_token
            .map(|token| {
                if token.is_empty() || token.len() > 8192 {
                    return Err(Error::Invalid);
                }
                let mut value = HeaderValue::from_str(&format!("Bearer {token}"))
                    .map_err(|_| Error::Invalid)?;
                value.set_sensitive(true);
                Ok(value)
            })
            .transpose()?;
        let client = Client::builder()
            .timeout(timeout)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| Error::Invalid)?;
        Ok(Self {
            client,
            endpoint,
            bucket: bucket.into(),
            authorization,
            authority,
        })
    }

    fn object_name(
        &self,
        tenant: &Tenant,
        token: &Token,
        record: &Record,
    ) -> Result<String, Error> {
        Ok(format!(
            "{}/{}",
            self.authority.namespace(tenant)?,
            token.name(record)
        ))
    }

    fn url(&self, object: Option<&str>) -> Result<Url, Error> {
        let mut url = self.endpoint.clone();
        let mut path = url.path_segments_mut().map_err(|_| Error::Invalid)?;
        path.pop_if_empty();
        if object.is_none() {
            path.push("upload");
        }
        path.extend(["storage", "v1", "b", &self.bucket, "o"]);
        if let Some(name) = object {
            path.push(name);
        }
        drop(path);
        Ok(url)
    }

    fn request(&self, method: Method, url: Url) -> reqwest::RequestBuilder {
        let request = self.client.request(method, url);
        match &self.authorization {
            Some(authorization) => request.header(AUTHORIZATION, authorization.clone()),
            None => request,
        }
    }

    async fn read(&self, name: &str, record: Record) -> Result<Payload, Error> {
        let mut url = self.url(Some(name))?;
        url.query_pairs_mut().append_pair("alt", "media");
        let mut response = self
            .request(Method::GET, url)
            .send()
            .await
            .map_err(|_| Error::Uncertain)?;
        if response.status() == StatusCode::NOT_FOUND {
            return Err(record.missing());
        }
        if !response.status().is_success() {
            return Err(classify(&response));
        }
        if response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            != Some(&record.content_type)
            || response
                .content_length()
                .is_some_and(|length| length != record.length as u64)
        {
            return Err(Error::Corrupt);
        }
        let mut bytes = Vec::with_capacity(record.length);
        while let Some(chunk) = response.chunk().await.map_err(|_| Error::Uncertain)? {
            if chunk.len() > record.length - bytes.len() {
                return Err(Error::Corrupt);
            }
            bytes.extend_from_slice(&chunk);
        }
        record.payload(bytes)
    }
}

impl Store for Gcs {
    async fn put(&self, tenant: &Tenant, put: Put<'_>) -> Result<Token, Error> {
        let (token, record) = self.authority.issue(tenant, put)?;
        let name = self.object_name(tenant, &token, &record)?;
        let mut url = self.url(None)?;
        url.query_pairs_mut().extend_pairs([
            ("uploadType", "multipart"),
            ("name", name.as_str()),
            ("ifGenerationMatch", "0"),
        ]);
        let boundary = format!("raddle-{}", Uuid::new_v4().simple());
        let metadata = serde_json::json!({ "contentType": put.content_type });
        let mut body =
            format!("--{boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n")
                .into_bytes();
        serde_json::to_writer(&mut body, &metadata).map_err(|_| Error::Invalid)?;
        body.extend_from_slice(
            format!(
                "\r\n--{boundary}\r\nContent-Type: {}\r\n\r\n",
                put.content_type
            )
            .as_bytes(),
        );
        body.extend_from_slice(put.bytes);
        body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
        let response = self
            .request(Method::POST, url)
            .header(
                CONTENT_TYPE,
                format!("multipart/related; boundary={boundary}"),
            )
            .body(body)
            .send()
            .await
            .map_err(|_| Error::Uncertain)?;
        match response.status() {
            status if status.is_success() => Ok(token),
            StatusCode::PRECONDITION_FAILED => {
                // A retried immutable insert is valid only if the original bytes are still present.
                self.read(&name, record).await?;
                Ok(token)
            }
            _ => Err(classify(&response)),
        }
    }

    async fn load(&self, tenant: &Tenant, token: &Token) -> Result<Payload, Error> {
        let record = self.authority.verify(tenant, token)?;
        self.read(&self.object_name(tenant, token, &record)?, record)
            .await
    }

    async fn delete(&self, tenant: &Tenant, token: &Token) -> Result<(), Error> {
        let record = self.authority.verify(tenant, token)?;
        let url = self.url(Some(&self.object_name(tenant, token, &record)?))?;
        let response = self
            .request(Method::DELETE, url)
            .send()
            .await
            .map_err(|_| Error::Uncertain)?;
        if response.status().is_success() || response.status() == StatusCode::NOT_FOUND {
            Ok(())
        } else {
            Err(classify(&response))
        }
    }
}

fn classify(response: &Response) -> Error {
    let status = response.status();
    if status.is_server_error()
        || matches!(
            status,
            StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_MANY_REQUESTS
        )
    {
        Error::Uncertain
    } else {
        Error::Rejected
    }
}
