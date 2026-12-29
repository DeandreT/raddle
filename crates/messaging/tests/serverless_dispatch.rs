//! Required sends must reach an eligible destination.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use raddle::RuntimeBuilder;
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle_host::{Host, RuntimeMode};
use raddle_messaging::{BusBuilder, BusError, LocalQueue, QueueMode, QueueSettings, TrustedOrigin};
use raddle_postgres::{RetryPolicy, Store};
use serde::{Deserialize, Serialize};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use tokio::sync::{Notify, mpsc};

#[derive(Serialize, Deserialize)]
struct Order(u32);
impl WireMessage for Order {
    const NAME: &'static str = "test.serverless-order";
    const VERSION: u32 = 1;
}

fn origin() -> TrustedOrigin {
    TrustedOrigin::authenticated("tenant", "test", None).unwrap()
}

async fn closed_store() -> Store {
    let pool = PgPoolOptions::new().connect_lazy_with(PgConnectOptions::new());
    pool.close().await;
    Store::new(pool)
}

#[tokio::test]
async fn plain_serverless_refuses_local_custody_before_storage() {
    let mut builder = BusBuilder::serverless(RuntimeBuilder::default().build());
    builder.durable("orders", closed_store().await).unwrap();
    builder.route::<Order>("orders").unwrap();
    let bus = builder.build();
    assert!(matches!(
        bus.send_to("orders", &Order(1), origin()).await,
        Err(BusError::ServerlessDurabilityDisabled)
    ));
    assert!(matches!(
        bus.send(&Order(2), origin()).await,
        Err(BusError::ServerlessDurabilityDisabled)
    ));
    bus.publish(&Order(3), origin()).await.unwrap();

    let empty = BusBuilder::serverless(RuntimeBuilder::default().build()).build();
    assert!(matches!(
        empty.send(&Order(4), origin()).await,
        Err(BusError::NoRoute)
    ));
}

#[tokio::test]
async fn managed_and_outbox_sends_still_require_storage() {
    let host = Host::with_mode(RuntimeMode::ServerlessWithOutbox, Duration::from_secs(1)).unwrap();
    let mut outbox = BusBuilder::serverless_with_outbox(
        RuntimeBuilder::default().build(),
        &host.handle(),
        closed_store().await,
        RetryPolicy::default(),
    )
    .unwrap();
    outbox.serverless_local("orders").unwrap();
    let mut managed = BusBuilder::new(RuntimeBuilder::default().build());
    managed.durable("orders", closed_store().await).unwrap();
    for bus in [managed.build(), outbox.build()] {
        assert!(matches!(
            bus.send_to("orders", &Order(1), origin()).await,
            Err(BusError::Storage(_))
        ));
    }
}

struct Peer(mpsc::UnboundedSender<u32>, Arc<Notify>);

impl Transport for Peer {
    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        assert_eq!(destination, "peer");
        self.0.send(envelope.decode::<Order>().unwrap().0).unwrap();
        self.1.notified().await;
        Ok(())
    }
}

#[tokio::test]
async fn mixed_send_waits_for_remote_confirmation_only() {
    let mut builder = BusBuilder::serverless(RuntimeBuilder::default().build());
    let (queue, _runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap();
    builder.local("local", queue.clone()).unwrap();
    builder
        .handle::<Order, _, _>("local", |_, _| async { Ok(()) })
        .unwrap();
    builder.durable("orders", closed_store().await).unwrap();
    let (tx, mut rx) = mpsc::unbounded_channel();
    let confirm = Arc::new(Notify::new());
    builder.remote("peer", Peer(tx, confirm.clone())).unwrap();
    for alias in ["local", "orders", "peer"] {
        builder.route::<Order>(alias).unwrap();
    }
    let bus = builder.build();
    assert!(matches!(
        bus.send_to("local", &Order(1), origin()).await,
        Err(BusError::ServerlessDurabilityDisabled)
    ));
    let mut send = std::pin::pin!(bus.send(&Order(2), origin()));
    assert!(futures_util::poll!(&mut send).is_pending());
    assert_eq!(rx.try_recv().unwrap(), 2);
    confirm.notify_one();
    send.await.unwrap();
    assert!(rx.try_recv().is_err());
    assert_eq!(queue.snapshot().buffered, 0);
}
