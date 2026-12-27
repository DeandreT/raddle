use std::{sync::Arc, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use raddle::wire::{Envelope, EnvelopeLimits};
use raddle_host::{Host, HostError, PollSettings, RestartPolicy};
use reqwest::{Method, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::sync::watch;
use url::Url;
use uuid::Uuid;

use crate::{
    Error, HandlerFuture, Revision, Session, Store,
    hosted::{failure, page_limit, settled},
    session::{classify, decode},
};

const COLLECTION: &str = "RaddleControl";

/// Native RavenDB control transport and leadership for one application node.
#[derive(Clone)]
pub struct ControlNode {
    store: Store,
    node: Uuid,
}

#[derive(Serialize, Deserialize)]
struct ControlDelivery {
    scope: String,
    node: Uuid,
    expires: DateTime<Utc>,
    bytes: String,
}

impl ControlNode {
    /// Binds a trusted node identity to the store's application namespace.
    pub fn new(store: Store, node: Uuid) -> Result<Self, Error> {
        if node.is_nil() {
            return Err(Error::Invalid);
        }
        Ok(Self { store, node })
    }

    /// Stages a control envelope for the named node. Success confirms document
    /// custody, not processing by the destination node.
    pub async fn send(&self, target: Uuid, envelope: &Envelope) -> Result<(), Error> {
        if target.is_nil() || envelope.id().is_nil() {
            return Err(Error::Invalid);
        }
        let mut session = self.store.control_session();
        let key = control_key(&session, target, envelope.id())?;
        let bytes = String::from_utf8(envelope.to_vec().map_err(|_| Error::Content)?)
            .map_err(|_| Error::Content)?;
        session.put(
            key,
            COLLECTION,
            Some(String::new()),
            &ControlDelivery {
                scope: session.key("control-scope", &[])?,
                node: target,
                expires: Utc::now() + TimeDelta::seconds(30),
                bytes,
            },
        )?;
        session.commit().await
    }

    /// Runs the node-addressed native listener in Balanced mode. Only the
    /// configured node's records are eligible. The handler's RavenDB writes
    /// and conditional removal of the control document commit together.
    pub fn register_listener<F>(
        &self,
        host: &mut Host,
        name: &str,
        settings: PollSettings,
        restart: RestartPolicy,
        handler: F,
    ) -> Result<(), HostError>
    where
        F: for<'a> Fn(Envelope, &'a mut Session) -> HandlerFuture<'a> + Send + Sync + 'static,
    {
        let limit = page_limit(settings)?;
        let node = self.clone();
        let handler = Arc::new(handler);
        host.cluster_service(name, restart, move |mut context| {
            let node = node.clone();
            let handler = Arc::clone(&handler);
            async move {
                let shutdown = context.shutdown();
                while !*shutdown.borrow() {
                    let session = node.store.control_session();
                    let scope = session.key("control-scope", &[]).map_err(failure)?;
                    let deliveries: Vec<Revision<ControlDelivery>> = session
                        .query(
                            "from RaddleControl where value.scope = $scope and value.node = $node
                             order by value.expires as string, id() as string limit 0, $limit",
                            json!({ "scope": scope, "node": node.node, "limit": limit }),
                            limit,
                        )
                        .await
                        .map_err(failure)?;
                    for delivery in deliveries {
                        if *shutdown.borrow() {
                            return Ok(());
                        }
                        let value = delivery.value();
                        let envelope =
                            Envelope::from_slice(value.bytes.as_bytes(), EnvelopeLimits::default())
                                .map_err(|_| failure(Error::Content))?;
                        if value.node != node.node
                            || value.scope != scope
                            || delivery.key
                                != control_key(&session, node.node, envelope.id())
                                    .map_err(failure)?
                        {
                            return Err(failure(Error::Content));
                        }
                        let mut receipt = node.store.control_session();
                        if value.expires > Utc::now() {
                            handler(envelope, &mut receipt).await.map_err(failure)?;
                        }
                        receipt
                            .delete_revision(&delivery, "control")
                            .map_err(failure)?;
                        settled(receipt.commit().await)?;
                    }
                    context.set_ready(true);
                    tokio::select! {
                        biased;
                        () = context.cancelled() => break,
                        () = tokio::time::sleep(settings.interval()) => {}
                    }
                }
                Ok(())
            }
        })
    }

    /// Registers an application-scoped compare-exchange lease in Balanced mode.
    /// Renewal and release use only the index obtained by this service lifetime.
    pub fn register_leadership(
        &self,
        host: &mut Host,
        name: &str,
        interval: Duration,
        duration: Duration,
        restart: RestartPolicy,
    ) -> Result<Leadership, HostError> {
        if interval < Duration::from_millis(1)
            || duration < interval.saturating_mul(4)
            || duration > Duration::from_secs(300)
        {
            return Err(HostError::Invalid(
                "invalid RavenDB leadership lease bounds",
            ));
        }
        let duration = TimeDelta::from_std(duration)
            .map_err(|_| HostError::Invalid("invalid RavenDB leadership lease duration"))?;
        let node = self.clone();
        let (sender, current) = watch::channel(None);
        host.cluster_service(name, restart, move |mut context| {
            let node = node.clone();
            let signal = LeaderSignal(sender.clone());
            async move {
                let key = node
                    .store
                    .control_session()
                    .key("leader", &[])
                    .map_err(failure)?;
                let shutdown = context.shutdown();
                let mut index = None;
                while !*shutdown.borrow() {
                    let now = Utc::now();
                    let expires = now + duration;
                    index = node
                        .try_acquire(&key, index, now, expires)
                        .await
                        .map_err(failure)?;
                    signal.0.send_replace(index.map(|_| expires));
                    context.set_ready(true);
                    tokio::select! {
                        biased;
                        () = context.cancelled() => break,
                        () = tokio::time::sleep(interval) => {}
                    }
                }
                signal.0.send_replace(None);
                if let Some(index) = index {
                    node.change(&key, index, None).await.map_err(failure)?;
                }
                Ok(())
            }
        })?;
        Ok(Leadership { current })
    }

    async fn try_acquire(
        &self,
        key: &str,
        index: Option<u64>,
        now: DateTime<Utc>,
        expires: DateTime<Utc>,
    ) -> Result<Option<u64>, Error> {
        let index = match index {
            Some(index) => index,
            None => match self.read_lease(key).await? {
                Some(record) if record.value.object.expires > now => return Ok(None),
                Some(record) => record.index,
                None => 0,
            },
        };
        self.change(
            key,
            index,
            Some(Lease {
                node: self.node,
                expires,
            }),
        )
        .await
    }

    async fn read_lease(&self, key: &str) -> Result<Option<LeaseRecord>, Error> {
        let response = self
            .store
            .request(Method::GET, self.lease_url(key)?, None)
            .await?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !response.status().is_success() {
            return Err(classify(response.status()));
        }
        let mut reply: LeaseResults = decode(response).await?;
        match reply.results.len() {
            0 => Ok(None),
            1 => {
                let record = reply.results.pop().ok_or(Error::Content)?;
                if record.key != key || record.index == 0 || record.value.object.node.is_nil() {
                    return Err(Error::Content);
                }
                Ok(Some(record))
            }
            _ => Err(Error::Content),
        }
    }

    async fn change(
        &self,
        key: &str,
        index: u64,
        lease: Option<Lease>,
    ) -> Result<Option<u64>, Error> {
        let mut url = self.lease_url(key)?;
        url.query_pairs_mut()
            .append_pair("index", &index.to_string());
        let (method, body) = match lease {
            Some(lease) => (
                Method::PUT,
                Some(serde_json::to_vec(&json!({ "Object": lease })).map_err(|_| Error::Invalid)?),
            ),
            None => (Method::DELETE, None),
        };
        let response = self.store.request(method, url, body).await?;
        if !response.status().is_success() {
            return Err(classify(response.status()));
        }
        let reply: LeaseChange = decode(response).await.map_err(|_| Error::Uncertain)?;
        if !reply.successful {
            return Ok(None);
        }
        if reply.index == 0 {
            return Err(Error::Uncertain);
        }
        Ok(Some(reply.index))
    }

    fn lease_url(&self, key: &str) -> Result<Url, Error> {
        let mut url = self.store.resource("cmpxchg")?;
        url.query_pairs_mut().append_pair("key", key);
        Ok(url)
    }
}

fn control_key(session: &Session, node: Uuid, message: Uuid) -> Result<String, Error> {
    session.key("control", &[&node.to_string(), &message.to_string()])
}

/// Local observation of a confirmed and unexpired leadership lease.
/// This observation does not fence external writes or establish Raven Raft health.
pub struct Leadership {
    current: watch::Receiver<Option<DateTime<Utc>>>,
}

impl Leadership {
    /// True while this hosted service observes its own confirmed lease.
    pub fn is_leader(&self) -> bool {
        self.current
            .borrow()
            .is_some_and(|expires| expires > Utc::now())
    }
}

struct LeaderSignal(watch::Sender<Option<DateTime<Utc>>>);

impl Drop for LeaderSignal {
    fn drop(&mut self) {
        self.0.send_replace(None);
    }
}

#[derive(Serialize, Deserialize)]
struct Lease {
    node: Uuid,
    expires: DateTime<Utc>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct LeaseResults {
    results: Vec<LeaseRecord>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct LeaseRecord {
    key: String,
    index: u64,
    value: LeaseValue,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct LeaseValue {
    object: Lease,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct LeaseChange {
    successful: bool,
    index: u64,
}
