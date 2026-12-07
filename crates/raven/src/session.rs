use std::{collections::BTreeMap, time::Duration};

use reqwest::{
    Client, Identity as Certificate, Method, Response, StatusCode, header::CONTENT_TYPE,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use url::{Host, Url};

use crate::{Error, Identity};

const MAX_BODY: usize = 2 * 1024 * 1024;
const MAX_COMMANDS: usize = 64;

/// A preprovisioned RavenDB database and an explicit application namespace.
#[derive(Clone)]
pub struct Store {
    client: Client,
    url: Url,
    application: String,
    pub(crate) identity: Identity,
}

impl Store {
    /// Selects an existing unsharded database, without automatic provisioning.
    /// HTTPS uses normal certificate verification; plaintext is loopback only.
    pub fn new(
        endpoint: &str,
        database: &str,
        application: &str,
        identity: Identity,
        timeout: Duration,
        certificate: Option<Certificate>,
    ) -> Result<Self, Error> {
        let mut url = Url::parse(endpoint).map_err(|_| Error::Invalid)?;
        let loopback = match url.host() {
            Some(Host::Ipv4(ip)) => ip.is_loopback(),
            Some(Host::Ipv6(ip)) => ip.is_loopback(),
            _ => false,
        };
        if !(url.scheme() == "https"
            || (url.scheme() == "http" && loopback && certificate.is_none()))
            || url.host().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
            || url.path() != "/"
            || !valid(database)
            || matches!(database, "." | "..")
            || database.contains(['/', '\\'])
            || !valid(application)
            || timeout.is_zero()
            || timeout > Duration::from_secs(120)
        {
            return Err(Error::Invalid);
        }
        url.path_segments_mut()
            .map_err(|_| Error::Invalid)?
            .pop_if_empty()
            .extend(["databases", database]);
        let builder = Client::builder()
            .timeout(timeout)
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never());
        let builder = if let Some(certificate) = certificate {
            builder.identity(certificate)
        } else {
            builder
        };
        let client = builder.build().map_err(|_| Error::Invalid)?;
        Ok(Self {
            client,
            url,
            application: application.into(),
            identity,
        })
    }

    /// Opens a local unit of work for one independently authorized tenant.
    pub fn session(&self, tenant: &str) -> Result<Session, Error> {
        if !valid(tenant) {
            return Err(Error::Invalid);
        }
        Ok(Session {
            store: self.clone(),
            tenant: tenant.into(),
            commands: BTreeMap::new(),
        })
    }

    #[cfg(feature = "host")]
    pub(crate) fn control_session(&self) -> Session {
        Session {
            store: self.clone(),
            tenant: String::new(),
            commands: BTreeMap::new(),
        }
    }

    pub(crate) fn resource(&self, segment: &str) -> Result<Url, Error> {
        let mut url = self.url.clone();
        url.path_segments_mut()
            .map_err(|_| Error::Invalid)?
            .push(segment);
        Ok(url)
    }

    pub(crate) async fn request(
        &self,
        method: Method,
        url: Url,
        body: Option<Vec<u8>>,
    ) -> Result<Response, Error> {
        let request = self.client.request(method, url);
        let request = if let Some(body) = body {
            request.header(CONTENT_TYPE, "application/json").body(body)
        } else {
            request
        };
        request.send().await.map_err(|_| Error::Uncertain)
    }
}

/// Value and optimistic change vector of a stored document.
pub struct Revision<T> {
    pub(crate) key: String,
    vector: String,
    binding: (Url, String, String),
    pub(crate) value: T,
}

impl<T> Revision<T> {
    /// Decoded application value accompanying the observed revision.
    pub fn value(&self) -> &T {
        &self.value
    }
}

/// An application document session. Only `commit` makes staged changes visible.
pub struct Session {
    pub(crate) store: Store,
    tenant: String,
    commands: BTreeMap<String, Command>,
}

#[derive(Serialize)]
#[serde(tag = "Type")]
enum Command {
    #[serde(rename = "PUT")]
    Put {
        #[serde(rename = "Id")]
        id: String,
        #[serde(rename = "ChangeVector")]
        vector: Option<String>,
        #[serde(rename = "Document")]
        document: Value,
    },
    #[serde(rename = "DELETE")]
    Delete {
        #[serde(rename = "Id")]
        id: String,
        #[serde(rename = "ChangeVector")]
        vector: Option<String>,
    },
}

impl Session {
    /// Reads the committed typed document at an explicit collection and identity.
    pub async fn load_document<T: DeserializeOwned>(
        &self,
        collection: &str,
        id: &str,
    ) -> Result<Option<Revision<T>>, Error> {
        self.get(self.key("document", &[collection, id])?).await
    }

    /// Stages a last-write-wins ordinary document upsert.
    pub fn store_document<T: Serialize>(
        &mut self,
        collection: &str,
        id: &str,
        value: &T,
    ) -> Result<(), Error> {
        let key = self.key("document", &[collection, id])?;
        self.put(key, "RaddleDocuments", None, value)
    }

    /// Stages an ordinary document deletion.
    pub fn delete_document(&mut self, collection: &str, id: &str) -> Result<(), Error> {
        let key = self.key("document", &[collection, id])?;
        self.delete(key, None)
    }

    /// Reads the current saga and its change vector.
    pub async fn load_saga<T: DeserializeOwned>(
        &self,
        collection: &str,
        id: &str,
    ) -> Result<Option<Revision<T>>, Error> {
        self.get(self.key("saga", &[collection, id])?).await
    }

    /// Stages a string-keyed saga start that requires no existing record.
    pub fn start_saga<T: Serialize>(
        &mut self,
        collection: &str,
        id: &str,
        value: &T,
    ) -> Result<(), Error> {
        let key = self.key("saga", &[collection, id])?;
        self.put(key, "RaddleSagas", Some(String::new()), value)
    }

    /// Stages saga state only if its observed revision is still current.
    pub fn update_saga<T: Serialize>(
        &mut self,
        saga: &Revision<T>,
        value: &T,
    ) -> Result<(), Error> {
        self.update(saga, "saga", "RaddleSagas", value)
    }

    /// Stages saga completion only if its observed revision is still current.
    pub fn complete_saga<T>(&mut self, saga: &Revision<T>) -> Result<(), Error> {
        self.validate_revision(saga, "saga")?;
        self.delete(saga.key.clone(), Some(saga.vector.clone()))
    }

    /// Commits all staged commands in one RavenDB single-node transaction.
    pub async fn commit(self) -> Result<(), Error> {
        if self.commands.is_empty() {
            return Ok(());
        }
        let count = self.commands.len();
        let commands: Vec<_> = self.commands.into_values().collect();
        let body =
            serde_json::to_vec(&json!({ "Commands": commands })).map_err(|_| Error::Content)?;
        if body.len() > MAX_BODY {
            return Err(Error::Content);
        }
        let mut url = self.store.resource("bulk_docs")?;
        url.query_pairs_mut()
            .append_pair("shardedBatchBehavior", "TransactionalSingleBucketOnly");
        let response = self.store.request(Method::POST, url, Some(body)).await?;
        if !response.status().is_success() {
            return Err(classify(response.status()));
        }
        #[derive(Deserialize)]
        struct Reply {
            #[serde(rename = "Results")]
            results: Vec<Value>,
        }
        let reply: Reply = decode(response).await.map_err(|_| Error::Uncertain)?;
        if reply.results.len() != count {
            return Err(Error::Uncertain);
        }
        Ok(())
    }

    pub(crate) fn key(&self, kind: &str, parts: &[&str]) -> Result<String, Error> {
        if !parts.iter().all(|part| valid(part)) {
            return Err(Error::Invalid);
        }
        let mut digest = Sha256::new();
        for part in [&self.store.application, &self.tenant]
            .into_iter()
            .map(String::as_str)
            .chain(parts.iter().copied())
        {
            digest.update((part.len() as u64).to_be_bytes());
            digest.update(part.as_bytes());
        }
        Ok(format!("raddle-{kind}/{:x}", digest.finalize()))
    }

    pub(crate) async fn get<T: DeserializeOwned>(
        &self,
        key: String,
    ) -> Result<Option<Revision<T>>, Error> {
        let mut url = self.store.resource("docs")?;
        url.query_pairs_mut().append_pair("id", &key);
        let response = self.store.request(Method::GET, url, None).await?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !response.status().is_success() {
            return Err(classify(response.status()));
        }
        let mut results: Results = decode(response).await?;
        if results.documents.len() > 1 {
            return Err(Error::Content);
        }
        let Some(document) = results.documents.pop().flatten() else {
            return Ok(None);
        };
        let record = self.decode_document(document)?;
        if record.key != key {
            return Err(Error::Content);
        }
        Ok(Some(record))
    }

    pub(crate) async fn query<T: DeserializeOwned>(
        &self,
        query: &'static str,
        arguments: Value,
        limit: usize,
    ) -> Result<Vec<Revision<T>>, Error> {
        let body = serde_json::to_vec(&json!({ "Query": query, "QueryParameters": arguments }))
            .map_err(|_| Error::Invalid)?;
        let response = self
            .store
            .request(Method::POST, self.store.resource("queries")?, Some(body))
            .await?;
        if !response.status().is_success() {
            return Err(classify(response.status()));
        }
        let results: Results = decode(response).await?;
        if results.documents.len() > limit {
            return Err(Error::Content);
        }
        results
            .documents
            .into_iter()
            .map(|document| self.decode_document(document.ok_or(Error::Content)?))
            .collect()
    }

    fn decode_document<T: DeserializeOwned>(
        &self,
        mut document: Value,
    ) -> Result<Revision<T>, Error> {
        let key = document["@metadata"]["@id"]
            .as_str()
            .filter(|key| !key.is_empty() && key.len() <= 128)
            .ok_or(Error::Content)?
            .to_owned();
        let vector = document["@metadata"]["@change-vector"]
            .as_str()
            .filter(|v| !v.is_empty() && v.len() <= 4096)
            .ok_or(Error::Content)?
            .to_owned();
        let value = document
            .as_object_mut()
            .and_then(|fields| fields.remove("value"))
            .ok_or(Error::Content)?;
        let value = serde_json::from_value(value).map_err(|_| Error::Content)?;
        Ok(Revision {
            key,
            vector,
            binding: self.binding(),
            value,
        })
    }

    pub(crate) fn put<T: Serialize>(
        &mut self,
        key: String,
        collection: &str,
        vector: Option<String>,
        value: &T,
    ) -> Result<(), Error> {
        let value = serde_json::to_value(value).map_err(|_| Error::Content)?;
        let document = json!({ "value": value, "@metadata": { "@collection": collection } });
        self.stage(
            key.clone(),
            Command::Put {
                id: key,
                vector,
                document,
            },
        )
    }

    pub(crate) fn update<T, U: Serialize>(
        &mut self,
        record: &Revision<T>,
        kind: &str,
        collection: &str,
        value: &U,
    ) -> Result<(), Error> {
        self.validate_revision(record, kind)?;
        self.put(
            record.key.clone(),
            collection,
            Some(record.vector.clone()),
            value,
        )
    }

    fn delete(&mut self, key: String, vector: Option<String>) -> Result<(), Error> {
        self.stage(key.clone(), Command::Delete { id: key, vector })
    }

    #[cfg(feature = "host")]
    pub(crate) fn delete_revision<T>(
        &mut self,
        record: &Revision<T>,
        kind: &str,
    ) -> Result<(), Error> {
        self.validate_revision(record, kind)?;
        self.delete(record.key.clone(), Some(record.vector.clone()))
    }

    fn binding(&self) -> (Url, String, String) {
        (
            self.store.url.clone(),
            self.store.application.clone(),
            self.tenant.clone(),
        )
    }

    fn validate_revision<T>(&self, record: &Revision<T>, kind: &str) -> Result<(), Error> {
        if self.binding() != record.binding || !record.key.starts_with(&format!("raddle-{kind}/")) {
            return Err(Error::Invalid);
        }
        Ok(())
    }

    fn stage(&mut self, key: String, command: Command) -> Result<(), Error> {
        if self.commands.len() == MAX_COMMANDS || self.commands.contains_key(&key) {
            return Err(Error::Invalid);
        }
        self.commands.insert(key, command);
        Ok(())
    }
}

fn valid(value: &str) -> bool {
    !value.is_empty() && value.len() <= 128 && !value.chars().any(char::is_control)
}

#[derive(Deserialize)]
struct Results {
    #[serde(rename = "Results")]
    documents: Vec<Option<Value>>,
}

pub(crate) fn classify(status: StatusCode) -> Error {
    match status {
        StatusCode::CONFLICT | StatusCode::PRECONDITION_FAILED => Error::Conflict,
        StatusCode::TOO_MANY_REQUESTS | StatusCode::REQUEST_TIMEOUT => Error::Uncertain,
        status if status.is_server_error() => Error::Uncertain,
        _ => Error::Rejected,
    }
}

pub(crate) async fn decode<T: DeserializeOwned>(mut response: Response) -> Result<T, Error> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| Error::Uncertain)? {
        if chunk.len() > MAX_BODY - body.len() {
            return Err(Error::Content);
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).map_err(|_| Error::Content)
}
