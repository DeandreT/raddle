//! A registered bus handler returns a separate publication to its SignalR caller.
#![cfg(all(feature = "signalr-client", feature = "transport-messaging"))]
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use axum::{Extension, Router};
use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::wire::{Envelope, WireMessage};
use raddle_axum::signalr::{Hub, ReplyError, client::ClientEndpoint, respond_to_caller};
use raddle_host::{Host, RestartPolicy, ServiceFailure};
use raddle_messaging::{
    BusBuilder, LocalQueue, MessageBus, MessageContext, QueueError, QueueMode, QueueSettings,
    TrustedOrigin,
};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, Notify, mpsc};
use tokio::time::{sleep, timeout};

const WAIT: Duration = Duration::from_secs(15);

#[derive(Deserialize, Serialize)]
struct OrderRequest {
    number: u32,
}

impl WireMessage for OrderRequest {
    const NAME: &'static str = "order_request";
    const VERSION: u32 = 1;
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct OrderNotice {
    number: u32,
    text: String,
}

impl WireMessage for OrderNotice {
    const NAME: &'static str = "order_notice";
    const VERSION: u32 = 1;
}

fn client_bus() -> (MessageBus, mpsc::Receiver<(OrderNotice, MessageContext)>) {
    let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
    bus.local("notice", queue(QueueMode::Inline).0).unwrap();
    bus.route::<OrderNotice>("notice").unwrap();
    let (report, observed) = mpsc::channel(4);
    bus.handle("notice", move |message: OrderNotice, context| {
        let report = report.clone();
        async move {
            report
                .try_send((message, context))
                .map_err(|_| QueueError::Handler)
        }
    })
    .unwrap();
    (bus.build(), observed)
}

fn queue(mode: QueueMode) -> (LocalQueue, raddle_messaging::QueueRunner) {
    LocalQueue::new(QueueSettings {
        mode,
        capacity: 4,
        parallelism: 1,
    })
    .unwrap()
}

#[tokio::test]
async fn registered_handler_publishes_only_to_the_calling_connection() {
    caller_only_publication("ReceiveMessage").await;
}

#[tokio::test]
async fn configured_operation_routes_reply_only_to_the_calling_connection() {
    caller_only_publication("Orders.Ready").await;
}

async fn caller_only_publication(operation: &str) {
    timeout(WAIT, async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let hub = Hub::new("order-service")
            .unwrap()
            .with_publication_operation(operation)
            .unwrap();
        let server_origin =
            TrustedOrigin::authenticated("orders", "configured-hub", Some("operator".into()))
                .unwrap();
        let (requests, runner) = queue(QueueMode::Buffered);
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let reply_queued = Arc::new(Notify::new());
        let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
        bus.local("requests", requests).unwrap();
        bus.route::<OrderRequest>("requests").unwrap();
        bus.handle("requests", {
            let (entered, release) = (entered.clone(), release.clone());
            let reply_queued = reply_queued.clone();
            let origin = server_origin.clone();
            move |request: OrderRequest, context: MessageContext| {
                let (entered, release, origin) = (entered.clone(), release.clone(), origin.clone());
                let reply_queued = reply_queued.clone();
                async move {
                    assert_eq!(context.origin(), &origin);
                    entered.notify_one();
                    release.notified().await;
                    respond_to_caller(
                        &context,
                        &OrderNotice {
                            number: request.number,
                            text: "order ready".into(),
                        },
                    )
                    .map_err(|_| QueueError::Handler)?;
                    reply_queued.notify_one();
                    Ok(())
                }
            }
        })
        .unwrap();
        let router = Router::new().nest(
            "/orders",
            hub.router_with_ingress::<OrderRequest>(bus.build())
                .layer(Extension(server_origin.clone())),
        );
        let mut host = Host::new(Duration::from_secs(5)).unwrap();
        runner.attach(&mut host, "order-queue").unwrap();
        let listener = Mutex::new(Some(listener));
        host.service("signalr", RestartPolicy::NEVER, move |mut service| {
            let router = router.clone();
            let listener = listener.try_lock().unwrap().take().unwrap();
            async move {
                service.set_ready(true);
                axum::serve(listener, router)
                    .with_graceful_shutdown(async move { service.cancelled().await })
                    .await
                    .map_err(|_| ServiceFailure::Permanent)
            }
        })
        .unwrap();
        let shutdown = host.handle();
        let hosted = tokio::spawn(host.run());

        let (first_bus, mut first_seen) = client_bus();
        let (second_bus, mut second_seen) = client_bus();
        let first_origin = TrustedOrigin::authenticated("first", "orders", None).unwrap();
        let second_origin = TrustedOrigin::authenticated("second", "orders", None).unwrap();
        let endpoint = ClientEndpoint::new(&format!("http://{address}/orders"), "orders-app")
            .unwrap()
            .with_receive_operation(operation)
            .unwrap();
        // Same authorized endpoint, app-supplied server identity and hub
        // audience. Only the physical connections are distinct at the hub.
        let mut first = endpoint
            .connect_with_ingress::<OrderNotice>(first_bus, first_origin.clone())
            .await
            .unwrap();
        let mut second = endpoint
            .connect_with_ingress::<OrderNotice>(second_bus, second_origin.clone())
            .await
            .unwrap();

        let request = Envelope::encode(&OrderRequest { number: 42 }).unwrap();
        first.publish(&request).await.unwrap(); // Void method completion.
        entered.notified().await;
        assert!(first_seen.try_recv().is_err());
        println!("hub method completed with the registered handler still parked");
        release.notify_one();
        reply_queued.notified().await;
        assert!(first_seen.try_recv().is_err());
        println!("reply queue accepted the publication before the client drove receipt");
        first.receive().await.unwrap();
        let (notice, context) = first_seen.recv().await.unwrap();
        assert_eq!(
            notice,
            OrderNotice {
                number: 42,
                text: "order ready".into(),
            }
        );
        assert_eq!(context.origin(), &first_origin);
        assert_eq!(context.envelope().contract(), OrderNotice::NAME);
        assert_eq!(context.envelope().correlation_id(), Some(request.id()));
        assert_ne!(context.envelope().id(), request.id());
        assert!(matches!(
            respond_to_caller(&context, &notice),
            Err(ReplyError::NoCaller)
        ));

        let broadcast = Envelope::encode(&OrderNotice {
            number: 0,
            text: "both connections are live".into(),
        })
        .unwrap();
        {
            let neighbor = second.receive();
            tokio::pin!(neighbor);
            tokio::select! {
                result = &mut neighbor => panic!("other connection received the reply or closed: {result:?}"),
                () = sleep(Duration::from_millis(150)) => {}
            }
            assert_eq!(hub.publish(&broadcast).unwrap(), 2);
            neighbor.await.unwrap();
        }
        let (_, context) = second_seen.recv().await.unwrap();
        assert_eq!(context.origin(), &second_origin);
        assert_eq!(context.envelope().id(), broadcast.id());
        first.receive().await.unwrap();
        assert_eq!(
            first_seen.recv().await.unwrap().1.envelope().id(),
            broadcast.id()
        );
        println!("only the caller received the typed reply; both received the broadcast control");

        let local = MessageContext::new(server_origin, request, Utc::now());
        assert!(matches!(
            respond_to_caller(&local, &notice),
            Err(ReplyError::NoCaller)
        ));
        shutdown.shutdown();
        first.close().await.unwrap();
        second.close().await.unwrap();
        hosted.await.unwrap().unwrap();
        drop(TcpListener::bind(address).await.unwrap());
    })
    .await
    .unwrap();
}
