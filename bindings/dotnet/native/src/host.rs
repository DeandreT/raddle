use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::thread::{self, JoinHandle};

use raddle::wire::Envelope;
use raddle_messaging::Cancellation;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

use crate::dispatch::{Dispatcher, Work};
use crate::wire::Message;
use crate::{Error, Result};

pub(crate) const DEFAULT_CONCURRENCY: usize = 32;

static HOSTS: LazyLock<Mutex<BTreeMap<i64, Arc<Host>>>> = LazyLock::new(Mutex::default);
static NEXT: AtomicI64 = AtomicI64::new(1);

// Hosts and operations share a non-recycling namespace, including across restarts.
fn allocate() -> Result<i64> {
    NEXT.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
        .map_err(|_| Error::Full)
}

pub(crate) fn create(config: &[u8]) -> Result<i64> {
    let id = allocate()?;
    let host = Arc::new(Host::new(config)?);
    HOSTS.lock().map_err(|_| Error::Internal)?.insert(id, host);
    Ok(id)
}

pub(crate) fn get(id: i64) -> Result<Arc<Host>> {
    HOSTS
        .lock()
        .map_err(|_| Error::Internal)?
        .get(&id)
        .cloned()
        .ok_or(Error::Stale)
}

pub(crate) fn close(id: i64) -> Result<()> {
    let host = get(id)?;
    host.stop()?;
    // Join outside the registry and operation locks. A second closer waits for
    // the same thread to finish. No user code is called by that thread.
    let mut worker = host.worker.lock().map_err(|_| Error::Internal)?;
    if let Some(thread) = worker.take() {
        thread.join().map_err(|_| Error::Internal)?;
    }
    if !host.slots.lock().map_err(|_| Error::Internal)?.is_empty() {
        return Err(Error::Busy);
    }
    HOSTS
        .lock()
        .map_err(|_| Error::Internal)?
        .remove(&id)
        .ok_or(Error::Stale)?;
    Ok(())
}

pub(crate) type Bytes = Arc<[u8]>;
pub(crate) type Completion = Result<Option<Envelope>>;
type Slots = BTreeMap<i64, Operation>;

struct Delivery {
    claim: i64,
    expires: Instant,
    bytes: Bytes,
    taken: bool,
    reply: oneshot::Sender<Completion>,
}

struct Operation {
    cancellation: Cancellation,
    delivery: Option<Delivery>,
    result: Option<Result<Bytes>>,
    released: bool,
}

impl Operation {
    fn cancelled(&self) -> bool {
        self.cancellation.is_cancelled()
            || self
                .delivery
                .as_ref()
                .is_some_and(|d| d.reply.is_closed() || Instant::now() >= d.expires)
    }

    fn caller(&mut self) -> Result<&mut Self> {
        if self.released {
            Err(Error::Stale)
        } else {
            Ok(self)
        }
    }
}

fn collect(slots: &mut Slots, id: i64) {
    if slots
        .get(&id)
        .is_some_and(|op| op.released && op.result.is_some() && op.delivery.is_none())
    {
        slots.remove(&id);
    }
}

#[derive(Clone, Default)]
pub(crate) struct Pump(Arc<Mutex<Slots>>);

impl Pump {
    pub fn offer(
        &self,
        id: i64,
        named: bool,
        bytes: Bytes,
        expires: Instant,
    ) -> Result<oneshot::Receiver<Completion>> {
        let mut slots = self.0.lock().map_err(|_| Error::Internal)?;
        let op = slots.get_mut(&id).ok_or(Error::Stale)?;
        if op.cancellation.is_cancelled() {
            return Err(Error::Cancelled);
        }
        // An inline deadline can close the preceding receiver before the
        // outer timer is polled. Never overwrite that claim or issue a late one.
        if Instant::now() >= expires || op.delivery.is_some() {
            return Err(Error::Timeout);
        }
        let (reply, receiver) = oneshot::channel();
        op.delivery = Some(Delivery {
            // Preserve the original single-handler ID. Each named subscription
            // has its own single-use claim, even in sequential inline fanout.
            claim: if named { allocate()? } else { id },
            expires,
            bytes,
            taken: false,
            reply,
        });
        Ok(receiver)
    }

    pub fn finish(&self, id: i64, result: Result<Bytes>) {
        if let Ok(mut slots) = self.0.lock()
            && let Some(op) = slots.get_mut(&id)
        {
            // A cancelled claimed delivery still belongs to the managed pump.
            // It must acknowledge exit even after the Rust future was dropped.
            if op.delivery.as_ref().is_some_and(|d| !d.taken) {
                op.delivery = None;
            }
            op.result = Some(if op.cancellation.is_cancelled() {
                Err(Error::Cancelled)
            } else {
                result
            });
            collect(&mut slots, id);
        }
    }
}

pub(crate) struct Host {
    capacity: usize,
    commands: Mutex<Option<mpsc::Sender<Work>>>,
    worker: Mutex<Option<JoinHandle<()>>>,
    slots: Arc<Mutex<Slots>>,
}

impl Host {
    fn new(config: &[u8]) -> Result<Self> {
        let pump = Pump::default();
        let config: crate::wire::Config =
            serde_json::from_slice(config).map_err(|_| Error::Invalid)?;
        let capacity = config.concurrency.unwrap_or(DEFAULT_CONCURRENCY);
        let dispatcher = Dispatcher::new(config, capacity, pump.clone())?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .map_err(|_| Error::Internal)?;
        let (tx, rx) = mpsc::channel(capacity);
        let worker = thread::Builder::new()
            .name("raddle-local".into())
            .spawn(move || runtime.block_on(dispatcher.run(rx)))
            .map_err(|_| Error::Internal)?;
        Ok(Self {
            capacity,
            commands: Mutex::new(Some(tx)),
            worker: Mutex::new(Some(worker)),
            slots: pump.0,
        })
    }

    pub fn submit(&self, bytes: &[u8]) -> Result<i64> {
        let (message, reply, publish) = Message::parse(bytes)?;
        let commands = self.commands.lock().map_err(|_| Error::Internal)?;
        let tx = commands.as_ref().ok_or(Error::Closed)?;
        let mut slots = self.slots.lock().map_err(|_| Error::Internal)?;
        if slots.len() >= self.capacity {
            return Err(Error::Full);
        }
        let id = allocate()?;
        let cancellation = Cancellation::new();
        tx.try_send(Work {
            id,
            message,
            reply,
            publish,
            cancel: cancellation.clone(),
        })
        .map_err(|_| Error::Internal)?;
        slots.insert(
            id,
            Operation {
                cancellation,
                result: None,
                delivery: None,
                released: false,
            },
        );
        Ok(id)
    }

    pub fn take(&self) -> Result<i64> {
        let commands = self.commands.lock().map_err(|_| Error::Internal)?;
        if commands.is_none() {
            return Err(Error::Closed);
        }
        let mut slots = self.slots.lock().map_err(|_| Error::Internal)?;
        for op in slots.values_mut() {
            if !op.cancelled()
                && let Some(d) = &mut op.delivery
                && !d.taken
            {
                d.taken = true;
                return Ok(d.claim);
            }
        }
        Err(Error::Pending)
    }

    pub fn delivery(&self, claim: i64) -> Result<Bytes> {
        let slots = self.slots.lock().map_err(|_| Error::Internal)?;
        let (op, delivery) = slots
            .values()
            .find_map(|op| {
                op.delivery
                    .as_ref()
                    .filter(|d| d.taken && d.claim == claim)
                    .map(|d| (op, d))
            })
            .ok_or(Error::Stale)?;
        if op.cancelled() {
            return Err(Error::Cancelled);
        }
        Ok(delivery.bytes.clone())
    }

    pub fn complete(&self, claim: i64, outcome: Completion) -> Result<()> {
        let mut slots = self.slots.lock().map_err(|_| Error::Internal)?;
        let (&id, op) = slots
            .iter_mut()
            .find(|(_, op)| {
                op.delivery
                    .as_ref()
                    .is_some_and(|d| d.taken && d.claim == claim)
            })
            .ok_or(Error::Stale)?;
        let cancelled = op.cancelled();
        let delivery = op.delivery.take_if(|d| d.taken).ok_or(Error::Stale)?;
        collect(&mut slots, id);
        if cancelled || delivery.reply.send(outcome).is_err() {
            return Err(Error::Cancelled);
        }
        Ok(())
    }

    pub fn result(&self, id: i64) -> Result<Bytes> {
        let mut slots = self.slots.lock().map_err(|_| Error::Internal)?;
        let op = slots.get_mut(&id).ok_or(Error::Stale)?.caller()?;
        op.result.clone().unwrap_or(Err(Error::Pending))
    }

    pub fn cancel(&self, id: i64, release: bool) -> Result<()> {
        let mut slots = self.slots.lock().map_err(|_| Error::Internal)?;
        let op = slots.get_mut(&id).ok_or(Error::Stale)?.caller()?;
        if op.result.is_none() {
            op.cancellation.cancel();
        }
        op.released = release;
        collect(&mut slots, id);
        Ok(())
    }

    pub fn stop(&self) -> Result<()> {
        let mut commands = self.commands.lock().map_err(|_| Error::Internal)?;
        let slots = self.slots.lock().map_err(|_| Error::Internal)?;
        commands.take();
        for op in slots.values() {
            if op.result.is_none() {
                op.cancellation.cancel();
            }
        }
        Ok(())
    }
}
