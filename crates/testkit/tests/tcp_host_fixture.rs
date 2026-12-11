//! Native TCP transport caller of the public, test-owned host fixture.
#![allow(clippy::unwrap_used)]

use std::future::Future;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle_host::{Host, RestartPolicy, ServiceFailure};
use raddle_tcp::{Consumer, Delivery, Endpoint, Limits, Peer, Publisher, Receiver};
use raddle_testkit::host_fixture::{StateWaitError, wait_for_state, with_host};
use serde::{Deserialize, Serialize};
use tokio::net::TcpStream;
use tokio::sync::{Notify, mpsc, watch};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

#[derive(Serialize, Deserialize)]
struct Ping(u32);

impl WireMessage for Ping {
    const NAME: &'static str = "fixture.ping";
    const VERSION: u32 = 1;
}

struct Pings(mpsc::Sender<u32>);

impl Consumer for Pings {
    async fn accept(&self, _: Peer, envelope: Envelope) -> Delivery {
        let Ok(Ping(value)) = envelope.decode::<Ping>() else {
            return Delivery::Rejected;
        };
        match self.0.send(value).await {
            Ok(()) => Delivery::Accepted,
            Err(_) => Delivery::Retry,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Link {
    Starting,
    Listening(SocketAddr),
    Offline,
    Reconnected,
    Stopped,
}

#[tokio::test]
async fn hosted_tcp_reports_real_loss_reconnection_and_joined_stop() {
    let budget = Duration::from_secs(10);
    let deadline = Instant::now() + budget;
    let mut host = Host::new(Duration::from_secs(2)).unwrap();
    let handle = host.handle();
    let (states, mut observed) = watch::channel(Link::Starting);
    let (accepted, mut pings) = mpsc::channel(2);
    let interrupt = Arc::new(Notify::new());
    let restart = Arc::new(Notify::new());
    host.service("tcp-fixture", RestartPolicy::NEVER, {
        let interrupt = Arc::clone(&interrupt);
        let restart = Arc::clone(&restart);
        move |mut context| {
            let (interrupt, restart, states, accepted) = (
                Arc::clone(&interrupt),
                Arc::clone(&restart),
                states.clone(),
                accepted.clone(),
            );
            async move {
                let bind = (Ipv4Addr::LOCALHOST, 0).into();
                let listener = Receiver::bind(bind, Limits::default())
                    .await
                    .map_err(|_| ServiceFailure::Permanent)?;
                let address = listener
                    .local_addr()
                    .map_err(|_| ServiceFailure::Permanent)?;
                let consumer = Arc::new(Pings(accepted));
                context.set_ready(true);
                states.send_replace(Link::Listening(address));
                let reconnect = serve_until(listener, Arc::clone(&consumer), async {
                    tokio::select! {
                        () = context.cancelled() => false,
                        () = interrupt.notified() => true,
                    }
                })
                .await?;
                if !reconnect {
                    states.send_replace(Link::Stopped);
                    return Ok(());
                }

                context.set_ready(false);
                states.send_replace(Link::Offline);
                tokio::select! {
                    () = context.cancelled() => return Ok(()),
                    () = restart.notified() => {}
                }
                let listener = Receiver::bind(address, Limits::default())
                    .await
                    .map_err(|_| ServiceFailure::Permanent)?;
                context.set_ready(true);
                states.send_replace(Link::Reconnected);
                serve_until(listener, consumer, context.cancelled()).await?;
                states.send_replace(Link::Stopped);
                Ok(())
            }
        }
    })
    .unwrap();
    let mut readiness = observed.clone();
    let transitions = &mut observed;
    let observed_host = &handle;
    let address = with_host(
        host,
        budget,
        async {
            wait_for_state(&mut readiness, deadline, |state| {
                matches!(state, Link::Listening(_))
            })
            .await
        },
        |ready| async move {
            let Link::Listening(address) = ready else {
                unreachable!()
            };
            assert!(observed_host.snapshot().ready);
            let endpoint = Endpoint::try_new("127.0.0.1", address.port()).unwrap();
            let publish =
                Publisher::try_new([("pings".to_owned(), endpoint)].into(), Limits::default())
                    .unwrap();
            let first = Envelope::encode(&Ping(1)).unwrap();
            publish.publish("pings", &first).await.unwrap();
            assert_eq!(pings.recv().await, Some(1));

            interrupt.notify_one();
            wait_for_state(transitions, deadline, |state| *state == Link::Offline).await?;
            assert!(!observed_host.snapshot().ready);
            let retry = Envelope::encode(&Ping(2)).unwrap();
            assert_eq!(
                publish.publish("pings", &retry).await,
                Err(TransportError::Transient)
            );
            assert!(pings.try_recv().is_err());

            restart.notify_one();
            wait_for_state(transitions, deadline, |state| *state == Link::Reconnected).await?;
            assert!(observed_host.snapshot().ready);
            publish.publish("pings", &retry).await.unwrap();
            assert_eq!(pings.recv().await, Some(2));
            Ok::<_, StateWaitError<Link>>(address)
        },
    )
    .await
    .unwrap();
    assert_eq!(*observed.borrow(), Link::Stopped);
    assert!(!handle.snapshot().running);
    assert!(TcpStream::connect(address).await.is_err());
}

async fn serve_until<T>(
    listener: Receiver,
    consumer: Arc<Pings>,
    signal: impl Future<Output = T>,
) -> Result<T, ServiceFailure> {
    let stop = CancellationToken::new();
    let serving = listener.run(consumer, stop.clone());
    tokio::pin!(serving);
    let value = tokio::select! {
        _ = &mut serving => return Err(ServiceFailure::Transient),
        value = signal => value,
    };
    stop.cancel();
    serving.await.map_err(|_| ServiceFailure::Transient)?;
    Ok(value)
}
