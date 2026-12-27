use std::collections::HashMap;
use std::time::Duration;

use async_nats::jetstream::Context;
use async_nats::jetstream::context::PublishErrorKind;
use async_nats::jetstream::message::PublishMessage;
use async_nats::jetstream::object_store::{
    Config, DeleteErrorKind, GetErrorKind, InfoErrorKind, List, ObjectInfo, ObjectOptions,
    ObjectStore,
};
use async_nats::jetstream::stream::{DiscardPolicy, LastRawMessageErrorKind, Stream};
use base64::{Engine, engine::general_purpose::URL_SAFE};
use chrono::{DateTime, Utc};
use futures_util::StreamExt;
use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;
use uuid::Uuid;

use crate::token::expires;
use crate::{Authority, Error, Payload, Put, Store, Tenant, Token};

const MIME: &str = "raddle-content-type";
const CHUNK_BYTES: usize = 128 * 1024;

/// Native JetStream Object Store claim-check storage.
#[derive(Clone)]
pub struct Nats {
    context: Context,
    stream: Stream,
    name: String,
    bucket: ObjectStore,
    authority: Authority,
    timeout: Duration,
    max_age: Duration,
}

impl Nats {
    /// Opens a preexisting bucket and reads its actual native TTL.
    pub async fn open(
        context: &Context,
        name: &str,
        authority: Authority,
        timeout: Duration,
    ) -> Result<Self, Error> {
        settings(name, timeout)?;
        tokio::time::timeout(timeout, async {
            let bucket = context
                .get_object_store(name)
                .await
                .map_err(|_| Error::Uncertain)?;
            let stream = context
                .get_stream(format!("OBJ_{name}"))
                .await
                .map_err(|_| Error::Uncertain)?;
            let config = &stream.cached_info().config;
            if config.discard != DiscardPolicy::New {
                return Err(Error::Rejected);
            }
            Ok(Self {
                context: context.clone(),
                name: name.to_owned(),
                max_age: config.max_age,
                stream,
                bucket,
                authority,
                timeout,
            })
        })
        .await
        .map_err(|_| Error::Uncertain)?
    }

    /// Explicitly creates a native bucket with the given storage, TTL and capacity.
    /// For an existing bucket use `open`; expiry is owned by the broker.
    pub async fn declare(
        context: &Context,
        config: Config,
        authority: Authority,
        timeout: Duration,
    ) -> Result<Self, Error> {
        settings(&config.bucket, timeout)?;
        let name = config.bucket.clone();
        tokio::time::timeout(timeout, context.create_object_store(config))
            .await
            .map_err(|_| Error::Uncertain)?
            .map_err(|_| Error::Uncertain)?;
        Self::open(context, &name, authority, timeout).await
    }

    /// Opens a native metadata listing for bounded cleanup of one trusted tenant.
    /// Keep the returned cursor to reach entries beyond the first step.
    pub async fn sweep(&self, tenant: &Tenant, cutoff: DateTime<Utc>) -> Result<NatsScan, Error> {
        if cutoff > Utc::now() {
            return Err(Error::Invalid);
        }
        let namespace = self.authority.namespace(tenant)? + "/";
        let entries = tokio::time::timeout(self.timeout, self.bucket.list())
            .await
            .map_err(|_| Error::Uncertain)?
            .map_err(|_| Error::Uncertain)?;
        Ok(NatsScan {
            store: self.clone(),
            entries: Some(entries),
            namespace,
            cutoff: cutoff.timestamp_millis(),
            pending_delete: None,
        })
    }

    async fn delete_object(&self, key: &str) -> Result<(), Error> {
        match self.bucket.delete(key).await {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == DeleteErrorKind::NotFound => Ok(()),
            Err(_) => Err(Error::Uncertain),
        }
    }

    fn metadata_subject(&self, key: &str) -> String {
        format!("$O.{}.M.{}", self.name, URL_SAFE.encode(key))
    }

    async fn write_immutable(
        &self,
        tenant: &Tenant,
        put: Put<'_>,
        token: Token,
        length: usize,
        key: String,
    ) -> Result<Token, Error> {
        let metadata = self.metadata_subject(&key);
        let previous = match self.stream.get_last_raw_message_by_subject(&metadata).await {
            Ok(message) => {
                let info: ObjectInfo =
                    serde_json::from_slice(&message.payload).map_err(|_| Error::Corrupt)?;
                if !info.deleted {
                    self.load(tenant, &token).await?;
                    return Ok(token);
                }
                message.sequence
            }
            Err(error) if error.kind() == LastRawMessageErrorKind::NoMessageFound => 0,
            Err(_) => return Err(Error::Uncertain),
        };
        if !self.max_age.is_zero()
            && (put.retain_until - Utc::now())
                .to_std()
                .is_ok_and(|remaining| remaining >= self.max_age)
        {
            return Err(Error::Rejected);
        }

        // Object Store's unconditional put can replace and purge a concurrent
        // writer's chunks. Publish native chunks under a unique subject and make
        // their metadata visible only if the observed object version is unchanged.
        let id = Uuid::new_v4().simple().to_string();
        let chunks = format!("$O.{}.C.{id}", self.name);
        let info = ObjectInfo {
            name: key,
            description: None,
            metadata: HashMap::from([(MIME.into(), put.content_type.to_owned())]),
            headers: None,
            options: Some(ObjectOptions {
                link: None,
                max_chunk_size: Some(CHUNK_BYTES),
            }),
            bucket: self.name.clone(),
            nuid: id,
            size: length,
            chunks: length.div_ceil(CHUNK_BYTES),
            modified: Some(async_nats::datetime::now()),
            digest: Some(format!(
                "SHA-256={}",
                URL_SAFE.encode(Sha256::digest(put.bytes))
            )),
            deleted: false,
        };
        let body = serde_json::to_vec(&info).map_err(|_| Error::Invalid)?;
        for chunk in put.bytes.chunks(CHUNK_BYTES) {
            let sent = self
                .context
                .publish(chunks.clone(), chunk.to_vec().into())
                .await;
            if let Ok(ack) = sent
                && ack.await.is_ok()
            {
                continue;
            }
            let _ = self.stream.purge().filter(&chunks).await;
            return Err(Error::Uncertain);
        }
        let message = PublishMessage::build()
            .payload(body.into())
            .expected_last_subject_sequence(previous)
            .header("Nats-Rollup", "sub");
        let ack = self
            .context
            .send_publish(metadata, message)
            .await
            .map_err(|_| Error::Uncertain)?;
        match ack.await {
            Ok(_) => Ok(token),
            Err(error) if error.kind() == PublishErrorKind::WrongLastSequence => {
                let _ = self.stream.purge().filter(&chunks).await;
                self.load(tenant, &token).await?;
                Ok(token)
            }
            // An ambiguous metadata acknowledgement may already have committed:
            // these chunks are potentially referenced and cannot be purged.
            Err(_) => Err(Error::Uncertain),
        }
    }
}

/// A native metadata listing retained across bounded cleanup steps.
pub struct NatsScan {
    store: Nats,
    entries: Option<List>,
    namespace: String,
    cutoff: i64,
    pending_delete: Option<String>,
}

impl NatsScan {
    /// Checks at most `max_scan` metadata records and deletes at most `max_delete` objects.
    pub async fn step(&mut self, max_scan: u16, max_delete: u16) -> Result<NatsSweep, Error> {
        if !(1..=4096).contains(&max_scan) || !(1..=max_scan).contains(&max_delete) {
            return Err(Error::Invalid);
        }
        tokio::time::timeout(self.store.timeout, async {
            let mut progress = NatsSweep {
                scanned: 0,
                removed: 0,
                complete: self.entries.is_none(),
            };
            let Some(entries) = &mut self.entries else {
                return Ok(progress);
            };
            loop {
                if let Some(key) = &self.pending_delete {
                    self.store.delete_object(key).await?;
                    self.pending_delete = None;
                    progress.removed += 1;
                }
                if progress.scanned == usize::from(max_scan)
                    || progress.removed == usize::from(max_delete)
                {
                    break;
                }
                let Some(entry) = entries.next().await else {
                    self.entries = None;
                    progress.complete = true;
                    break;
                };
                let entry = entry.map_err(|_| Error::Uncertain)?;
                progress.scanned += 1;
                if !entry.deleted
                    && entry
                        .name
                        .strip_prefix(&self.namespace)
                        .and_then(expires)
                        .is_some_and(|expires| expires < self.cutoff)
                {
                    self.pending_delete = Some(entry.name);
                }
            }
            Ok(progress)
        })
        .await
        .map_err(|_| Error::Uncertain)?
    }
}

/// Observed bounded metadata scan and removal counts.
#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub struct NatsSweep {
    /// Number of observed metadata records, including skips.
    pub scanned: usize,
    /// Number of expired payloads deleted.
    pub removed: usize,
    /// Reached the end of the initial metadata snapshot.
    pub complete: bool,
}

impl Store for Nats {
    async fn put(&self, tenant: &Tenant, put: Put<'_>) -> Result<Token, Error> {
        let (token, record) = self.authority.issue(tenant, put)?;
        let key = self.authority.namespace(tenant)? + "/" + &token.name(&record);
        tokio::time::timeout(
            self.timeout,
            self.write_immutable(tenant, put, token, record.length, key),
        )
        .await
        .map_err(|_| Error::Uncertain)?
    }

    async fn load(&self, tenant: &Tenant, token: &Token) -> Result<Payload, Error> {
        let record = self.authority.verify(tenant, token)?;
        let key = self.authority.namespace(tenant)? + "/" + &token.name(&record);
        tokio::time::timeout(self.timeout, async {
            let info = self.bucket.info(&key).await.map_err(|error| {
                if error.kind() == InfoErrorKind::NotFound {
                    record.missing()
                } else {
                    Error::Uncertain
                }
            })?;
            if info.deleted {
                return Err(record.missing());
            }
            if info.options.is_some_and(|options| options.link.is_some()) {
                return Err(Error::Corrupt);
            }
            let object = self.bucket.get(&key).await.map_err(|error| {
                if error.kind() == GetErrorKind::NotFound {
                    record.missing()
                } else {
                    Error::Uncertain
                }
            })?;
            let info = object.info();
            if info.name != key
                || info.size != record.length
                || info.metadata.get(MIME) != Some(&record.content_type)
            {
                return Err(Error::Corrupt);
            }
            let mut bytes = Vec::with_capacity(record.length);
            object
                .take((record.length + 1) as u64)
                .read_to_end(&mut bytes)
                .await
                .map_err(|error| match error.kind() {
                    // The Object Store reader verifies the JetStream digest before returning.
                    std::io::ErrorKind::InvalidData => Error::Corrupt,
                    _ => Error::Uncertain,
                })?;
            record.payload(bytes)
        })
        .await
        .map_err(|_| Error::Uncertain)?
    }

    async fn delete(&self, tenant: &Tenant, token: &Token) -> Result<(), Error> {
        let record = self.authority.verify(tenant, token)?;
        let key = self.authority.namespace(tenant)? + "/" + &token.name(&record);
        tokio::time::timeout(self.timeout, self.delete_object(&key))
            .await
            .map_err(|_| Error::Uncertain)?
    }
}

fn settings(name: &str, timeout: Duration) -> Result<(), Error> {
    if name.is_empty()
        || name.len() > 128
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
        || !(Duration::from_millis(1)..=Duration::from_secs(300)).contains(&timeout)
    {
        return Err(Error::Invalid);
    }
    Ok(())
}
