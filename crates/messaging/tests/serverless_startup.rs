//! A serverless application can send without opening its managed listener.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::net::{Ipv4Addr, TcpListener};
use std::sync::Arc;
use std::time::Duration;

use raddle::RuntimeBuilder;
use raddle::wire::{Envelope, WireMessage};
use raddle_host::{Host, HostError, RestartPolicy, RuntimeMode};
use raddle_messaging::{BusBuilder, TrustedOrigin};
use raddle_postgres::{RetryPolicy, Store};
use raddle_tcp::{Consumer, Delivery, Endpoint, Limits, Peer, Publisher, Receiver};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;

const WAIT: Duration = Duration::from_secs(10);

#[derive(Serialize, Deserialize)]
struct Order(u8);
impl WireMessage for Order {
    const NAME: &'static str = "test.serverless-startup";
    const VERSION: u32 = 1;
}

struct Inbox(mpsc::UnboundedSender<u8>);
impl Consumer for Inbox {
    async fn accept(&self, _: Peer, envelope: Envelope) -> Delivery {
        self.0.send(envelope.decode::<Order>().unwrap().0).unwrap();
        Delivery::Accepted
    }
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn serverless_startup_opens_no_listener_and_confirms_manual_sends(pool: PgPool) {
    let receiver = Receiver::bind((Ipv4Addr::LOCALHOST, 0).into(), Limits::default())
        .await
        .unwrap();
    let address = receiver.local_addr().unwrap();
    let (tx, mut received) = mpsc::unbounded_channel();
    let stop = CancellationToken::new();
    let peer = tokio::spawn(receiver.run(Arc::new(Inbox(tx)), stop.clone()));

    for (mode, value) in [
        (RuntimeMode::Serverless, 1),
        (RuntimeMode::ServerlessWithOutbox, 2),
        (RuntimeMode::Solo, 3),
    ] {
        let mut host = Host::with_mode(mode, WAIT).unwrap();
        let handle = host.handle();
        // Keep the listener's connection probe independent of the sending socket.
        let probe = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        probe.set_nonblocking(true).unwrap();
        let target = probe.local_addr().unwrap();
        let admission =
            host.external_service("replies", RestartPolicy::NEVER, move |_| async move {
                TcpStream::connect(target).await.unwrap();
                Ok(())
            });
        if mode == RuntimeMode::Solo {
            admission.unwrap();
        } else {
            assert!(
                matches!(admission, Err(HostError::ModeDisallows { mode: refused, .. }) if refused == mode)
            );
            assert!(handle.snapshot().services.is_empty());
        }
        let runtime = RuntimeBuilder::default().build();
        let mut builder = match mode {
            RuntimeMode::Serverless => BusBuilder::serverless(runtime),
            RuntimeMode::ServerlessWithOutbox => BusBuilder::serverless_with_outbox(
                runtime,
                &handle,
                Store::new(pool.clone()),
                RetryPolicy::default(),
            )
            .unwrap(),
            _ => BusBuilder::new(runtime),
        };
        let endpoint = Endpoint::try_new(address.ip().to_string(), address.port()).unwrap();
        let publisher = Publisher::try_new(
            BTreeMap::from([("peer".into(), endpoint)]),
            Limits::default(),
        )
        .unwrap();
        builder.remote("peer", publisher).unwrap();
        let bus = builder.build();
        bus.check_node_broadcast_mode(mode).unwrap();
        host.service("application", RestartPolicy::NEVER, move |context| {
            let bus = bus.clone();
            async move {
                assert_eq!(context.mode(), mode);
                let origin = TrustedOrigin::authenticated("tenant", "caller", None).unwrap();
                bus.send_to("peer", &Order(value), origin).await.unwrap();
                Ok(())
            }
        })
        .unwrap();
        timeout(WAIT, host.run()).await.unwrap().unwrap();
        assert_eq!(received.try_recv().unwrap(), value);
        assert!(received.try_recv().is_err());
        if mode == RuntimeMode::Solo {
            probe.accept().unwrap();
        } else {
            assert_eq!(handle.snapshot().services.len(), 1);
        }
        assert_eq!(
            probe.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }
    stop.cancel();
    timeout(WAIT, peer).await.unwrap().unwrap().unwrap();
}
