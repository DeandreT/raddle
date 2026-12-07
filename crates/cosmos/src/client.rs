use std::{
    collections::BTreeSet,
    sync::Arc,
    time::{Duration, SystemTime},
};

use base64::{Engine, engine::general_purpose::STANDARD};
use hmac::{Hmac, Mac};
use reqwest::{
    Client, Method, RequestBuilder, Response, StatusCode,
    header::{AUTHORIZATION, CONTENT_TYPE, HeaderValue},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Map, Value, json};
use sha2::Sha256;
use url::{Host, Url, form_urlencoded};

use crate::Error;

const MAX_BODY: usize = 2 * 1024 * 1024;

/// Authentication material supplied by the owning application.
#[derive(Clone)]
pub struct Credentials(Arc<Credential>);

enum Credential {
    Master(Vec<u8>),
    Aad(HeaderValue),
}

impl Credentials {
    /// Supplies a Base64-encoded Cosmos DB account key.
    pub fn master_key(key: &str) -> Result<Self, Error> {
        if key.len() > 256 {
            return Err(Error::Invalid);
        }
        let key = STANDARD.decode(key).map_err(|_| Error::Invalid)?;
        if !(16..=128).contains(&key.len()) {
            return Err(Error::Invalid);
        }
        Ok(Self(Arc::new(Credential::Master(key))))
    }

    /// Uses an application-obtained access token. Recreate the client on rotation.
    pub fn access_token(token: &str) -> Result<Self, Error> {
        if token.is_empty() || token.len() > 8192 || token.chars().any(char::is_whitespace) {
            return Err(Error::Invalid);
        }
        let value = authorization(&format!("type=aad&ver=1.0&sig={token}"))?;
        Ok(Self(Arc::new(Credential::Aad(value))))
    }
}

/// Exact placement for a document under the configured container partition path.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Partition {
    /// Legacy documents without a `partitionKey` property.
    Undefined,
    /// One explicit string partition.
    Named(String),
}

impl Partition {
    fn validate(&self) -> Result<(), Error> {
        match self {
            Self::Undefined => Ok(()),
            Self::Named(value) if valid(value, 128) => Ok(()),
            _ => Err(Error::Invalid),
        }
    }

    fn header(&self) -> Result<String, Error> {
        self.validate()?;
        match self {
            Self::Undefined => Ok("[{}]".into()),
            Self::Named(key) => serde_json::to_string(&[key]).map_err(|_| Error::Invalid),
        }
    }
}

/// Stable item identity, always paired with its partition.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Key {
    id: String,
    partition: Partition,
}

impl Key {
    /// Validates an exact item address.
    pub fn new(id: &str, partition: Partition) -> Result<Self, Error> {
        if !valid(id, 240) || matches!(id, "." | "..") {
            return Err(Error::Invalid);
        }
        partition.validate()?;
        Ok(Self {
            id: id.into(),
            partition,
        })
    }

    /// Lowercase-field `id` value used in Cosmos.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Partition addressed by the point operation.
    pub fn partition(&self) -> &Partition {
        &self.partition
    }
}

/// Exact value and optimistic ETag at one item address.
pub struct Item<T> {
    pub(crate) key: Key,
    value: T,
    revision: String,
    binding: Url,
}

impl<T> Item<T> {
    /// Item location, including the observed partition.
    pub fn key(&self) -> &Key {
        &self.key
    }

    /// Value returned by the confirmed point read.
    pub fn value(&self) -> &T {
        &self.value
    }
}

/// One preconfigured Cosmos SQL API container (partition path `/partitionKey`).
#[derive(Clone)]
pub struct Store {
    client: Client,
    container: Url,
    resource: String,
    credentials: Credentials,
}

impl Store {
    /// Selects an existing container, without startup writes or cross-container fallback.
    pub fn new(
        endpoint: &str,
        database: &str,
        container: &str,
        credentials: Credentials,
        timeout: Duration,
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
            || url.path() != "/"
            || ![database, container]
                .into_iter()
                .all(|id| valid(id, 128) && !matches!(id, "." | ".."))
            || timeout.is_zero()
            || timeout > Duration::from_secs(120)
        {
            return Err(Error::Invalid);
        }
        url.path_segments_mut()
            .map_err(|_| Error::Invalid)?
            .pop_if_empty()
            .extend(["dbs", database, "colls", container]);
        let client = Client::builder()
            .timeout(timeout)
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()
            .map_err(|_| Error::Invalid)?;
        Ok(Self {
            client,
            container: url,
            resource: format!("dbs/{database}/colls/{container}"),
            credentials,
        })
    }

    /// Reads and validates one point item, including its partition and ETag.
    pub async fn load<T: DeserializeOwned>(&self, key: &Key) -> Result<Option<Item<T>>, Error> {
        let response = self
            .request(Method::GET, Some(key.id()), Some(key.partition()))?
            .send()
            .await
            .map_err(|_| Error::Uncertain)?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !response.status().is_success() {
            return Err(classify(response.status()));
        }
        let item = self.decode_item(decode(response).await?)?;
        if item.key != *key {
            return Err(Error::Content);
        }
        Ok(Some(item))
    }

    pub(crate) async fn query<T: DeserializeOwned>(
        &self,
        sql: &'static str,
        parameters: Value,
        partition: Option<&Partition>,
        limit: usize,
        continuation: Option<&str>,
    ) -> Result<(Vec<Item<T>>, Option<String>), Error> {
        let body = serde_json::to_vec(&json!({"query": sql, "parameters": parameters}))
            .map_err(|_| Error::Invalid)?;
        let request = self
            .request(Method::POST, None, partition)?
            .header(CONTENT_TYPE, "application/query+json")
            .header("x-ms-documentdb-isquery", "True")
            .header("x-ms-max-item-count", limit.to_string());
        let request = if partition.is_none() {
            request.header("x-ms-documentdb-query-enablecrosspartition", "True")
        } else {
            request
        };
        let request = if let Some(cursor) = continuation {
            if !(1..=8192).contains(&cursor.len()) {
                return Err(Error::Invalid);
            }
            let mut cursor = HeaderValue::from_str(cursor).map_err(|_| Error::Invalid)?;
            cursor.set_sensitive(true);
            request.header("x-ms-continuation", cursor)
        } else {
            request
        };
        let response = request
            .body(body)
            .send()
            .await
            .map_err(|_| Error::Uncertain)?;
        if !response.status().is_success() {
            return Err(classify(response.status()));
        }
        let cursor = response
            .headers()
            .get("x-ms-continuation")
            .map(|value| value.to_str().map_err(|_| Error::Content))
            .transpose()?
            .filter(|value| !value.is_empty());
        if cursor.is_some_and(|value| value.len() > 8192 || Some(value) == continuation) {
            return Err(Error::Content);
        }
        let cursor = cursor.map(str::to_owned);
        #[derive(Deserialize)]
        struct Results {
            #[serde(rename = "Documents")]
            documents: Vec<Map<String, Value>>,
        }
        let result: Results = decode(response).await?;
        if result.documents.len() > limit {
            return Err(Error::Content);
        }
        let items = result
            .documents
            .into_iter()
            .map(|document| self.decode_item(document))
            .collect::<Result<Vec<_>, _>>()?;
        Ok((items, cursor))
    }

    fn decode_item<T: DeserializeOwned>(
        &self,
        mut document: Map<String, Value>,
    ) -> Result<Item<T>, Error> {
        let partition = match document.get("partitionKey") {
            None => Partition::Undefined,
            Some(value) => Partition::Named(value.as_str().ok_or(Error::Content)?.into()),
        };
        let key = Key::new(
            document
                .get("id")
                .and_then(Value::as_str)
                .ok_or(Error::Content)?,
            partition,
        )
        .map_err(|_| Error::Content)?;
        let revision = document
            .remove("_etag")
            .and_then(|value| {
                value
                    .as_str()
                    .filter(|tag| {
                        tag.len() > 2
                            && tag.len() <= 128
                            && tag.starts_with('"')
                            && tag.ends_with('"')
                    })
                    .map(str::to_owned)
            })
            .ok_or(Error::Content)?;
        let value = serde_json::from_value(document.remove("value").ok_or(Error::Content)?)
            .map_err(|_| Error::Content)?;
        Ok(Item {
            key,
            value,
            revision,
            binding: self.container.clone(),
        })
    }

    /// Prepares an atomic batch for exactly one partition.
    pub fn batch(&self, partition: Partition) -> Result<Batch, Error> {
        partition.validate()?;
        Ok(Batch {
            store: self.clone(),
            partition,
            keys: BTreeSet::new(),
            operations: Vec::new(),
            failed: None,
        })
    }

    fn request(
        &self,
        method: Method,
        item: Option<&str>,
        partition: Option<&Partition>,
    ) -> Result<RequestBuilder, Error> {
        let mut url = self.container.clone();
        let mut path = url.path_segments_mut().map_err(|_| Error::Invalid)?;
        path.push("docs");
        if let Some(id) = item {
            path.push(id);
        }
        drop(path);
        let resource = item.map_or_else(
            || self.resource.clone(),
            |id| format!("{}/docs/{id}", self.resource),
        );
        let date = httpdate::fmt_http_date(SystemTime::now());
        let auth = match self.credentials.0.as_ref() {
            Credential::Aad(value) => value.clone(),
            Credential::Master(key) => {
                let bytes = format!(
                    "{}\ndocs\n{resource}\n{}\n\n",
                    method.as_str().to_ascii_lowercase(),
                    date.to_ascii_lowercase()
                );
                let mut mac = Hmac::<Sha256>::new_from_slice(key).map_err(|_| Error::Invalid)?;
                mac.update(bytes.as_bytes());
                authorization(&format!(
                    "type=master&ver=1.0&sig={}",
                    STANDARD.encode(mac.finalize().into_bytes())
                ))?
            }
        };
        let request = self
            .client
            .request(method, url)
            .header(AUTHORIZATION, auth)
            .header("x-ms-version", "2018-12-31")
            .header("x-ms-date", date);
        let request = if let Some(partition) = partition {
            request.header("x-ms-documentdb-partitionkey", partition.header()?)
        } else {
            request
        };
        Ok(request)
    }
}

/// An atomic transaction in one Cosmos container partition.
pub struct Batch {
    store: Store,
    partition: Partition,
    keys: BTreeSet<String>,
    operations: Vec<Operation>,
    failed: Option<Error>,
}

#[derive(Serialize)]
#[serde(tag = "operationType", rename_all_fields = "camelCase")]
enum Operation {
    Create {
        resource_body: Value,
    },
    Upsert {
        resource_body: Value,
    },
    Replace {
        id: String,
        if_match: String,
        resource_body: Value,
    },
    Delete {
        id: String,
        if_match: String,
    },
}

impl Batch {
    /// Stages a write requiring absence.
    pub fn create<T: Serialize>(&mut self, key: &Key, value: &T) -> Result<(), Error> {
        self.stage(key, |key| {
            Ok(Operation::Create {
                resource_body: document(key, value)?,
            })
        })
    }

    /// Stages a last-write-wins application document write.
    pub fn upsert<T: Serialize>(&mut self, key: &Key, value: &T) -> Result<(), Error> {
        self.stage(key, |key| {
            Ok(Operation::Upsert {
                resource_body: document(key, value)?,
            })
        })
    }

    /// Replaces an item only if it still holds the observed ETag.
    pub fn replace<T, U: Serialize>(&mut self, item: &Item<T>, value: &U) -> Result<(), Error> {
        self.check_item(item)?;
        self.stage(item.key(), |key| {
            Ok(Operation::Replace {
                id: key.id.clone(),
                if_match: item.revision.clone(),
                resource_body: document(key, value)?,
            })
        })
    }

    /// Deletes an item only if it still holds the observed ETag.
    pub fn delete<T>(&mut self, item: &Item<T>) -> Result<(), Error> {
        self.check_item(item)?;
        self.stage(item.key(), |key| {
            Ok(Operation::Delete {
                id: key.id.clone(),
                if_match: item.revision.clone(),
            })
        })
    }

    /// Commits the exact atomic batch. A refused operation invalidates the whole batch.
    pub async fn commit(self) -> Result<(), Error> {
        if let Some(error) = self.failed {
            return Err(error);
        }
        if self.operations.is_empty() {
            return Ok(());
        }
        let body = serde_json::to_vec(&self.operations).map_err(|_| Error::Content)?;
        if body.len() > MAX_BODY {
            return Err(Error::Content);
        }
        let response = self
            .store
            .request(Method::POST, None, Some(&self.partition))?
            .header("x-ms-cosmos-is-batch-request", "True")
            .header("x-ms-cosmos-batch-atomic", "true")
            .header("x-ms-cosmos-batch-ordered", "true")
            .header(CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
            .map_err(|_| Error::Uncertain)?;
        if !response.status().is_success() {
            return Err(classify(response.status()));
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct ResultRow {
            status_code: u16,
        }
        let rows: Vec<ResultRow> = decode(response).await.map_err(|_| Error::Uncertain)?;
        if rows.len() != self.operations.len() {
            return Err(Error::Uncertain);
        }
        let mut dependent_failure = false;
        for row in rows {
            let status = StatusCode::from_u16(row.status_code).map_err(|_| Error::Uncertain)?;
            if status == StatusCode::FAILED_DEPENDENCY {
                dependent_failure = true;
            } else if !status.is_success() {
                return Err(classify(status));
            }
        }
        if dependent_failure {
            return Err(Error::Rejected);
        }
        Ok(())
    }

    fn check_item<T>(&mut self, item: &Item<T>) -> Result<(), Error> {
        if self.store.container != item.binding {
            self.failed = Some(Error::Invalid);
            return Err(Error::Invalid);
        }
        Ok(())
    }

    pub(crate) fn require_store(&mut self, store: &Store) -> Result<(), Error> {
        if self.store.container != store.container {
            self.failed = Some(Error::Invalid);
            return Err(Error::Invalid);
        }
        Ok(())
    }

    fn stage(
        &mut self,
        key: &Key,
        op: impl FnOnce(&Key) -> Result<Operation, Error>,
    ) -> Result<(), Error> {
        if let Some(error) = self.failed {
            return Err(error);
        }
        let result = if key.partition != self.partition {
            Err(Error::CrossPartition)
        } else if self.operations.len() == 100 || !self.keys.insert(key.id.clone()) {
            Err(Error::Invalid)
        } else {
            op(key)
        };
        match result {
            Ok(operation) => {
                self.operations.push(operation);
                Ok(())
            }
            Err(error) => {
                self.failed = Some(error);
                Err(error)
            }
        }
    }
}

fn document<T: Serialize>(key: &Key, value: &T) -> Result<Value, Error> {
    let value = serde_json::to_value(value).map_err(|_| Error::Content)?;
    let mut document = json!({ "id": key.id, "value": value });
    if let Partition::Named(partition) = &key.partition {
        document["partitionKey"] = json!(partition);
    }
    Ok(document)
}

fn valid(value: &str, max: usize) -> bool {
    !value.is_empty()
        && value.len() <= max
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'))
}

fn authorization(value: &str) -> Result<HeaderValue, Error> {
    let encoded: String = form_urlencoded::byte_serialize(value.as_bytes()).collect();
    let mut value = HeaderValue::from_str(&encoded).map_err(|_| Error::Invalid)?;
    value.set_sensitive(true);
    Ok(value)
}

fn classify(status: StatusCode) -> Error {
    match status {
        StatusCode::CONFLICT | StatusCode::PRECONDITION_FAILED => Error::Conflict,
        StatusCode::TOO_MANY_REQUESTS => Error::Throttled,
        StatusCode::REQUEST_TIMEOUT => Error::Uncertain,
        status if status.is_server_error() => Error::Uncertain,
        _ => Error::Rejected,
    }
}

async fn decode<T: DeserializeOwned>(mut response: Response) -> Result<T, Error> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| Error::Uncertain)? {
        if chunk.len() > MAX_BODY - body.len() {
            return Err(Error::Content);
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).map_err(|_| Error::Content)
}
