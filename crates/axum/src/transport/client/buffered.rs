use std::sync::Arc;
use std::time::Duration;

use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;
use raddle_host::{Host, HostError, RestartPolicy, ServiceContext, ServiceFailure};
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio::time::{Instant, timeout_at};
use uuid::Uuid;

use super::super::{BatchReceipt, MAX_BATCH_BYTES, MAX_BATCH_MEMBERS, append_frame};
use super::{TransportClient, TransportClientError, publication_result};

/// Bounded collection policy for one configured HTTP destination.
#[derive(Clone, Copy, Debug)]
pub struct BufferedBatchSettings {
    /// Maximum envelopes waiting in the admission channel (1–64), in addition
    /// to the current batch and at most one member held for the next batch.
    pub capacity: usize,
    /// Flush as soon as this many envelopes are collected (1–64).
    pub max_members: usize,
    /// Maximum time to collect other envelopes once the first member is read.
    /// Must be positive and shorter than the client's publication deadline.
    pub linger: Duration,
}

/// Confirmed HTTP publication through a single host-owned batching service.
/// Clones share admission and accept only the selected alias and trusted tenant.
#[derive(Clone)]
pub struct BufferedTransport {
    client: TransportClient,
    destination: Arc<str>,
    sender: mpsc::Sender<Pending>,
}

/// Sole owner of the volatile outgoing queue; attach it to a [`Host`].
pub struct BufferedTransportRunner {
    client: TransportClient,
    destination: Arc<str>,
    receiver: mpsc::Receiver<Pending>,
    settings: BufferedBatchSettings,
}

struct Pending {
    id: Uuid,
    frame: Vec<u8>,
    receipt: oneshot::Sender<BatchReceipt>,
}

impl TransportClient {
    /// Buffers ordinary confirmed sends to one configured alias. The returned
    /// runner does no work until its host runs. Explicit `send_batch` and
    /// unbuffered publication on this client keep their existing behavior.
    pub fn buffered(
        &self,
        destination: &str,
        settings: BufferedBatchSettings,
    ) -> Result<(BufferedTransport, BufferedTransportRunner), TransportClientError> {
        if !self.endpoints.contains_key(destination)
            || !(1..=MAX_BATCH_MEMBERS).contains(&settings.capacity)
            || !(1..=MAX_BATCH_MEMBERS).contains(&settings.max_members)
            || settings.linger.is_zero()
            || settings.linger >= self.timeout
        {
            return Err(TransportClientError::Invalid);
        }
        let destination: Arc<str> = Arc::from(destination);
        let (sender, receiver) = mpsc::channel(settings.capacity);
        Ok((
            BufferedTransport {
                client: self.clone(),
                destination: Arc::clone(&destination),
                sender,
            },
            BufferedTransportRunner {
                client: self.clone(),
                destination,
                receiver,
                settings,
            },
        ))
    }
}

impl Transport for BufferedTransport {
    fn preflight_publish(
        &self,
        destination: &str,
        tenant: Option<&str>,
    ) -> Result<(), TransportError> {
        if destination != self.destination.as_ref() {
            return Err(TransportError::Rejected);
        }
        self.client.preflight_publish(destination, tenant)
    }

    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        Err(TransportError::Rejected)
    }

    /// Returns only after this envelope's receipt is known, or the client
    /// deadline expires. Full or stopped admission is transient. Once admitted,
    /// work belongs to the host and may finish after the caller stops waiting.
    async fn publish_scoped(
        &self,
        destination: &str,
        tenant: Option<&str>,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        let deadline = Instant::now() + self.client.timeout;
        self.preflight_publish(destination, tenant)?;
        let slot = self
            .sender
            .try_reserve()
            .map_err(|_| TransportError::Transient)?;
        let mut frame = Vec::new();
        append_frame(&mut frame, envelope).map_err(|_| TransportError::Rejected)?;
        let (receipt, reply) = oneshot::channel();
        slot.send(Pending {
            id: envelope.id(),
            frame,
            receipt,
        });
        match timeout_at(deadline, reply).await {
            Ok(Ok(receipt)) => publication_result(receipt),
            _ => Err(TransportError::Transient),
        }
    }
}

impl BufferedTransportRunner {
    /// Attaches a single-use service. Shutdown closes admission and drains
    /// accepted sends within the host's grace period.
    pub fn attach(self, host: &mut Host, name: &str) -> Result<(), HostError> {
        let runner = Arc::new(Mutex::new(Some(self)));
        host.service(name, RestartPolicy::NEVER, move |context| {
            let runner = Arc::clone(&runner);
            async move {
                let runner = runner
                    .lock()
                    .await
                    .take()
                    .ok_or(ServiceFailure::Permanent)?;
                runner.run(context).await;
                Ok(())
            }
        })
    }

    async fn run(self, mut context: ServiceContext) {
        let Self {
            client,
            destination,
            mut receiver,
            settings,
        } = self;
        let endpoint = &client.endpoints[destination.as_ref()];
        context.set_ready(true);
        let mut next = receive(&mut receiver, &mut context).await;
        while let Some(first) = next.take() {
            let flush_at = Instant::now() + settings.linger;
            let mut bytes = first.frame;
            let mut ids = vec![first.id];
            let mut replies = vec![first.receipt];
            while ids.len() < settings.max_members {
                let Ok(Some(item)) =
                    timeout_at(flush_at, receive(&mut receiver, &mut context)).await
                else {
                    break;
                };
                // Keep both occurrences of a repeated identity. The native
                // receipt contract identifies unique members within one POST.
                if bytes.len() + item.frame.len() > MAX_BATCH_BYTES || ids.contains(&item.id) {
                    next = Some(item);
                    break;
                }
                bytes.extend_from_slice(&item.frame);
                ids.push(item.id);
                replies.push(item.receipt);
            }

            let send = client.post_batch(endpoint, bytes, &ids, Instant::now() + client.timeout);
            tokio::pin!(send);
            let receipts = if receiver.is_closed() {
                send.await
            } else {
                tokio::select! {
                    biased;
                    () = context.cancelled() => {
                        receiver.close();
                        send.await
                    }
                    receipts = &mut send => receipts,
                }
            };
            for (reply, receipt) in replies.into_iter().zip(receipts) {
                let _ = reply.send(receipt);
            }
            if next.is_none() {
                next = receive(&mut receiver, &mut context).await;
            }
        }
        context.set_ready(false);
    }
}

async fn receive(
    receiver: &mut mpsc::Receiver<Pending>,
    context: &mut ServiceContext,
) -> Option<Pending> {
    if !receiver.is_closed() {
        tokio::select! {
            biased;
            () = context.cancelled() => receiver.close(),
            item = receiver.recv() => return item,
        }
    }
    receiver.recv().await
}
