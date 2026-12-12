use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use futures_util::future::join_all;
use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;
use raddle_host::{Host, HostError, RestartPolicy, ServiceFailure};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use tokio::time::{Instant, sleep_until};
use uuid::Uuid;

use super::{BatchReceipt, TransportClient, frame_envelopes, outcome};
use crate::transport::{MAX_BATCH_BYTES, MAX_BATCH_MEMBERS};

struct Pending {
    id: Uuid,
    frame: Vec<u8>,
    flush_at: Instant,
    reply: oneshot::Sender<BatchReceipt>,
    _permit: OwnedSemaphorePermit,
}

struct Lane {
    sender: mpsc::Sender<Pending>,
    capacity: Arc<Semaphore>,
    shutdown: watch::Receiver<bool>,
}

/// Volatile HTTP queue transport. Clones share one Host-owned buffer per alias.
/// Each scoped publish waits for its own identified custody receipt.
#[derive(Clone)]
pub struct BufferedTransport {
    client: TransportClient,
    lanes: Arc<OnceLock<BTreeMap<String, Lane>>>,
    delay: Duration,
}

impl TransportClient {
    /// Registers one non-restarting external service. Each destination admits
    /// `capacity` originals including in-flight requests, flushing at `members`
    /// or `delay` from the oldest admission. HTTP deadlines start at flush.
    /// Before startup, at capacity or after shutdown, sends fail transiently.
    /// Shutdown drains accepted work within the Host's shutdown budget.
    pub fn buffered(
        self,
        host: &mut Host,
        name: &str,
        capacity: usize,
        members: usize,
        delay: Duration,
    ) -> Result<BufferedTransport, HostError> {
        if !(1..=MAX_BATCH_MEMBERS).contains(&members)
            || !(members..=4096).contains(&capacity)
            || !(Duration::from_millis(1)..=Duration::from_secs(60)).contains(&delay)
        {
            return Err(HostError::Invalid("invalid HTTP buffer limits"));
        }
        let lanes = Arc::new(OnceLock::new());
        let service = Arc::clone(&lanes);
        let client = self.clone();
        host.external_service(name, RestartPolicy::NEVER, move |context| {
            let service = Arc::clone(&service);
            let client = client.clone();
            async move {
                let mut routes = BTreeMap::new();
                let mut workers = Vec::new();
                for (alias, endpoint) in client.endpoints.iter() {
                    let (sender, receiver) = mpsc::channel(capacity);
                    routes.insert(
                        alias.clone(),
                        Lane {
                            sender,
                            capacity: Arc::new(Semaphore::new(capacity)),
                            shutdown: context.shutdown(),
                        },
                    );
                    workers.push(run(
                        &client,
                        endpoint,
                        receiver,
                        members,
                        context.shutdown(),
                    ));
                }
                service.set(routes).map_err(|_| ServiceFailure::Permanent)?;
                context.set_ready(true);
                join_all(workers).await;
                Ok(())
            }
        })?;
        Ok(BufferedTransport {
            client: self,
            lanes,
            delay,
        })
    }
}

impl Transport for BufferedTransport {
    fn preflight_publish(
        &self,
        destination: &str,
        tenant: Option<&str>,
    ) -> Result<(), TransportError> {
        self.client.preflight_publish(destination, tenant)
    }

    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        Err(TransportError::Rejected)
    }

    async fn publish_scoped(
        &self,
        destination: &str,
        tenant: Option<&str>,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        self.preflight_publish(destination, tenant)?;
        let lane = self
            .lanes
            .get()
            .and_then(|routes| routes.get(destination))
            .ok_or(TransportError::Transient)?;
        if *lane.shutdown.borrow() {
            return Err(TransportError::Transient);
        }
        let permit = Arc::clone(&lane.capacity)
            .try_acquire_owned()
            .map_err(|_| TransportError::Transient)?;
        let frame = frame_envelopes([envelope]).map_err(|_| TransportError::Rejected)?;
        let (reply, receipt) = oneshot::channel();
        lane.sender
            .try_send(Pending {
                id: envelope.id(),
                frame,
                reply,
                flush_at: Instant::now() + self.delay,
                _permit: permit,
            })
            .map_err(|_| TransportError::Transient)?;
        outcome(receipt.await.map_err(|_| TransportError::Transient)?)
    }
}

async fn run(
    client: &TransportClient,
    endpoint: &super::BatchEndpoint,
    mut receiver: mpsc::Receiver<Pending>,
    members: usize,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut pending: Vec<Pending> = Vec::new();
    let mut ids = Vec::new();
    let mut bytes = Vec::new();
    let mut draining = *shutdown.borrow_and_update();
    if draining {
        receiver.close();
    }
    loop {
        let next = if draining {
            receiver.recv().await
        } else {
            tokio::select! {
                biased;
                _ = shutdown.changed() => {
                    receiver.close();
                    draining = true;
                    continue;
                }
                _ = async { sleep_until(pending[0].flush_at).await }, if !pending.is_empty() => None,
                item = receiver.recv() => item,
            }
        };
        // Split rather than poison a valid neighbor on a repeated UUID or byte limit.
        if let Some(mut item) = next {
            if ids.contains(&item.id) || bytes.len() + item.frame.len() > MAX_BATCH_BYTES {
                flush(client, endpoint, &mut pending, &mut ids, &mut bytes).await;
            }
            ids.push(item.id);
            bytes.append(&mut item.frame);
            pending.push(item);
            if pending.len() < members {
                continue;
            }
        } else if pending.is_empty() {
            return;
        }
        flush(client, endpoint, &mut pending, &mut ids, &mut bytes).await;
    }
}

async fn flush(
    client: &TransportClient,
    endpoint: &super::BatchEndpoint,
    pending: &mut Vec<Pending>,
    ids: &mut Vec<Uuid>,
    bytes: &mut Vec<u8>,
) {
    let receipts = client
        .submit(
            endpoint,
            std::mem::take(bytes),
            ids,
            Instant::now() + client.timeout,
        )
        .await;
    ids.clear();
    for (item, receipt) in pending.drain(..).zip(receipts) {
        drop(item._permit);
        let _ = item.reply.send(receipt);
    }
}
