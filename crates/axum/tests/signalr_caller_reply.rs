//! Registered handlers send targeted SignalR publications on real sockets.
#![cfg(all(feature = "signalr-client", feature = "transport-messaging"))]
#![allow(clippy::unwrap_used)]

use std::collections::BTreeSet;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use axum::{Extension, Router};
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use raddle::RuntimeBuilder;
use raddle::wire::{Envelope, WireMessage};
use raddle_axum::signalr::{
    CoalescingError, CoalescingOptions, CoalescingWorker, ConnectionPublishError,
    ConnectionSelector, ConnectionTarget, GroupPublication, Hub, ReplyError, ReturnAudience,
    add_caller_to_group, calling_connection, calling_connection_selector,
    client::{Client, ClientEndpoint},
    remove_caller_from_group, respond_to_caller,
};
use raddle_host::{Host, RestartPolicy, ServiceFailure};
use raddle_messaging::{
    BusBuilder, LocalQueue, MessageBus, MessageContext, QueueError, QueueMode, QueueSettings,
    TrustedOrigin,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, Notify, mpsc};
use tokio::time::{Instant, sleep, timeout};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};
use uuid::Uuid;

#[path = "signalr_caller_reply/coalesced_operation.rs"]
mod coalesced_operation;
#[path = "signalr_caller_reply/post_flush.rs"]
mod post_flush;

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

fn register_hub(host: &mut Host, listener: TcpListener, router: Router) {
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
}

fn register_coalescer(host: &mut Host, worker: CoalescingWorker) {
    let worker = Mutex::new(Some(worker));
    host.service("coalescer", RestartPolicy::NEVER, move |mut service| {
        let worker = worker.try_lock().unwrap().take().unwrap();
        async move {
            service.set_ready(true);
            worker.run(service.cancelled()).await;
            Ok(())
        }
    })
    .unwrap();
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
        register_hub(&mut host, listener, router);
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

const ORDERS_GROUP: &str = "orders-editors";

#[derive(Deserialize, Serialize)]
enum MembershipChange {
    Join,
    Leave,
}

impl WireMessage for MembershipChange {
    const NAME: &'static str = "membership_change";
    const VERSION: u32 = 1;
}

struct RegisteredPeer {
    client: Client,
    seen: mpsc::Receiver<(OrderNotice, MessageContext)>,
    origin: TrustedOrigin,
}

impl RegisteredPeer {
    async fn connect(endpoint: &ClientEndpoint, identity: &str) -> Self {
        let (bus, seen) = client_bus();
        let origin = TrustedOrigin::authenticated("orders", identity, None).unwrap();
        let client = endpoint
            .connect_with_ingress::<OrderNotice>(bus, origin.clone())
            .await
            .unwrap();
        Self {
            client,
            seen,
            origin,
        }
    }

    async fn change_membership(&mut self, change: MembershipChange) {
        self.client
            .publish(&Envelope::encode(&change).unwrap())
            .await
            .unwrap();
    }

    async fn expect(&mut self, id: Uuid, number: u32, text: &str) {
        self.client.receive().await.unwrap();
        let (message, context) = self.seen.recv().await.unwrap();
        assert_eq!(context.envelope().id(), id);
        assert_eq!(context.origin(), &self.origin);
        assert_eq!(message.number, number);
        assert_eq!(message.text, text);
    }
}

async fn publish_group(
    bus: &MessageBus,
    reports: &mut mpsc::Receiver<GroupPublication>,
    number: u32,
    expected_members: usize,
) -> Uuid {
    let origin = TrustedOrigin::authenticated("orders", "registered-publisher", None).unwrap();
    let envelope = Envelope::encode(&OrderNotice {
        number,
        text: "group notice".into(),
    })
    .unwrap();
    let id = envelope.id();
    bus.dispatch(MessageContext::new(origin, envelope, Utc::now()), true)
        .await
        .unwrap();
    let report = reports.recv().await.unwrap();
    assert_eq!(report.queued, expected_members);
    assert_eq!(report.skipped, 0);
    id
}

#[tokio::test]
async fn group_publication_targets_only_enrolled_connections_and_respects_leave() {
    timeout(WAIT, async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let operation = "Orders.GroupNotice";
        let hub = Hub::new("order-service")
            .unwrap()
            .with_publication_operation(operation)
            .unwrap();
        let editors = TrustedOrigin::authenticated("orders", "editors-path", None).unwrap();
        let viewers = TrustedOrigin::authenticated("orders", "viewers-path", None).unwrap();
        let (memberships, mut membership_results) = mpsc::channel(4);
        let (published, mut reports) = mpsc::channel(4);
        let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
        bus.local("membership", queue(QueueMode::Inline).0).unwrap();
        bus.local("publish", queue(QueueMode::Inline).0).unwrap();
        bus.route::<MembershipChange>("membership").unwrap();
        bus.route::<OrderNotice>("publish").unwrap();
        bus.handle("membership", {
            let editors = editors.clone();
            move |change: MembershipChange, context: MessageContext| {
                let memberships = memberships.clone();
                let editors = editors.clone();
                async move {
                    let allowed = context.origin() == &editors;
                    if allowed {
                        match change {
                            MembershipChange::Join => add_caller_to_group(&context, ORDERS_GROUP),
                            MembershipChange::Leave => {
                                remove_caller_from_group(&context, ORDERS_GROUP)
                            }
                        }
                        .map_err(|_| QueueError::Handler)?;
                    }
                    memberships
                        .try_send(allowed)
                        .map_err(|_| QueueError::Handler)
                }
            }
        })
        .unwrap();
        bus.handle("publish", {
            let hub = hub.clone();
            move |_: OrderNotice, context: MessageContext| {
                let hub = hub.clone();
                let published = published.clone();
                async move {
                    assert_eq!(context.origin().source(), "registered-publisher");
                    let result = hub
                        .publish_to_group(ORDERS_GROUP, context.envelope())
                        .map_err(|_| QueueError::Handler)?;
                    published.try_send(result).map_err(|_| QueueError::Handler)
                }
            }
        })
        .unwrap();
        let bus = bus.build();
        let ingress = hub.router_with_ingress::<MembershipChange>(bus.clone());
        let router = Router::new()
            .nest("/editors", ingress.clone().layer(Extension(editors)))
            .nest("/viewers", ingress.layer(Extension(viewers)));
        let mut host = Host::new(Duration::from_secs(5)).unwrap();
        register_hub(&mut host, listener, router);
        let shutdown = host.handle();
        let hosted = tokio::spawn(host.run());

        // The fixture host supplies distinct trusted origins by endpoint. All
        // three connections share the very same Hub instance and broadcast.
        let edit = ClientEndpoint::new(&format!("http://{address}/editors"), "editors")
            .unwrap()
            .with_receive_operation(operation)
            .unwrap();
        let view = ClientEndpoint::new(&format!("http://{address}/viewers"), "viewers")
            .unwrap()
            .with_receive_operation(operation)
            .unwrap();
        let mut a = RegisteredPeer::connect(&edit, "editor-a").await;
        let mut b = RegisteredPeer::connect(&edit, "editor-b").await;
        let mut neighbor = RegisteredPeer::connect(&view, "viewer").await;
        for peer in [&mut a, &mut b] {
            peer.change_membership(MembershipChange::Join).await;
            assert!(membership_results.recv().await.unwrap());
        }
        // A legitimate viewer can call the endpoint but application policy
        // refuses enrollment despite the same typed request.
        neighbor.change_membership(MembershipChange::Join).await;
        assert!(!membership_results.recv().await.unwrap());

        let first = publish_group(&bus, &mut reports, 1, 2).await;
        a.expect(first, 1, "group notice").await;
        b.expect(first, 1, "group notice").await;
        println!("registered publisher queued the original envelope to two live group members");

        b.change_membership(MembershipChange::Leave).await;
        assert!(membership_results.recv().await.unwrap());
        let after_leave = publish_group(&bus, &mut reports, 2, 1).await;
        a.expect(after_leave, 2, "group notice").await;

        {
            let former_member = b.client.receive();
            let outside = neighbor.client.receive();
            tokio::pin!(former_member, outside);
            tokio::select! {
                result = &mut former_member => panic!("former member received a group publication or closed: {result:?}"),
                result = &mut outside => panic!("excluded client received a group publication or closed: {result:?}"),
                () = sleep(Duration::from_millis(150)) => {}
            }
            let control = Envelope::encode(&OrderNotice {
                number: 0,
                text: "broadcast control".into(),
            })
            .unwrap();
            assert_eq!(hub.publish(&control).unwrap(), 3);
            former_member.await.unwrap();
            outside.await.unwrap();
            for (_, context) in [b.seen.recv().await.unwrap(), neighbor.seen.recv().await.unwrap()] {
                assert_eq!(context.envelope().id(), control.id());
            }
            a.expect(control.id(), 0, "broadcast control").await;
        }
        println!("after leave only the retained member received the next publication; both excluded connections received the broadcast control");

        shutdown.shutdown();
        a.client.close().await.unwrap();
        b.client.close().await.unwrap();
        neighbor.client.close().await.unwrap();
        hosted.await.unwrap().unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn application_publishes_to_a_saved_connection_after_dispatch() {
    timeout(WAIT, async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let operation = "Orders.ConnectionNotice";
        let hub = Hub::new("order-service")
            .unwrap()
            .with_publication_operation(operation)
            .unwrap();
        let ingress_origin = TrustedOrigin::authenticated("orders", "configured-hub", None).unwrap();
        let app_origin = TrustedOrigin::authenticated("orders", "scheduled-notices", None).unwrap();
        let (capture, mut connections) = mpsc::channel(3);
        let (report, mut accepted) = mpsc::channel(2);
        let selected = Arc::new(OnceLock::<ConnectionTarget>::new());
        let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
        bus.local("register", queue(QueueMode::Inline).0).unwrap();
        bus.local("publish", queue(QueueMode::Inline).0).unwrap();
        bus.route::<OrderRequest>("register").unwrap();
        bus.route::<OrderNotice>("publish").unwrap();
        bus.handle("register", {
            let ingress_origin = ingress_origin.clone();
            move |_: OrderRequest, context: MessageContext| {
                let origin = ingress_origin.clone();
                let capture = capture.clone();
                async move {
                    assert_eq!(context.origin(), &origin);
                    capture
                        .try_send(calling_connection(&context).unwrap())
                        .map_err(|_| QueueError::Handler)
                }
            }
        })
        .unwrap();
        bus.handle("publish", {
            let selected = selected.clone();
            let app_origin = app_origin.clone();
            move |_: OrderNotice, context: MessageContext| {
                let selected = selected.clone();
                let report = report.clone();
                let origin = app_origin.clone();
                async move {
                    assert_eq!(context.origin(), &origin);
                    assert!(calling_connection(&context).is_none());
                    report
                        .try_send(selected.get().unwrap().publish(context.envelope()))
                        .map_err(|_| QueueError::Handler)
                }
            }
        })
        .unwrap();
        let bus = bus.build();
        let router = Router::new().nest(
            "/orders",
            hub.router_with_ingress::<OrderRequest>(bus.clone())
                .layer(Extension(ingress_origin)),
        );
        let mut host = Host::new(Duration::from_secs(5)).unwrap();
        register_hub(&mut host, listener, router);
        let shutdown = host.handle();
        let hosted = tokio::spawn(host.run());

        let endpoint = ClientEndpoint::new(&format!("http://{address}/orders"), "orders-app")
            .unwrap()
            .with_receive_operation(operation)
            .unwrap();
        let mut first = RegisteredPeer::connect(&endpoint, "first").await;
        let mut second = RegisteredPeer::connect(&endpoint, "second").await;
        let registration = Envelope::encode(&OrderRequest { number: 42 }).unwrap();
        first.client.publish(&registration).await.unwrap();
        let original = connections.recv().await.unwrap();
        assert!(selected.set(original.clone()).is_ok());
        second.client.publish(&registration).await.unwrap();
        let other = connections.recv().await.unwrap();

        // The void completions followed inline dispatch. The next publication
        // is a fresh application dispatch with no originating caller context.
        let notice = Envelope::encode(&OrderNotice {
            number: 1,
            text: "scheduled notice".into(),
        })
        .unwrap();
        bus.dispatch(MessageContext::new(app_origin.clone(), notice.clone(), Utc::now()), true)
            .await
            .unwrap();
        assert_eq!(accepted.recv().await.unwrap(), Ok(()));
        first.expect(notice.id(), 1, "scheduled notice").await;
        println!("saved target accepted a fresh bus publication; only its original socket received that ID");

        first.client.close().await.unwrap();
        original.closed().await;
        let mut replacement = RegisteredPeer::connect(&endpoint, "first").await;
        replacement.client.publish(&registration).await.unwrap();
        let new_socket = connections.recv().await.unwrap();
        bus.dispatch(MessageContext::new(app_origin, notice.clone(), Utc::now()), true)
            .await
            .unwrap();
        assert_eq!(
            accepted.recv().await.unwrap(),
            Err(ConnectionPublishError::Closed)
        );

        let control = Envelope::encode(&OrderNotice {
            number: 2,
            text: "connection control".into(),
        })
        .unwrap();
        other.publish(&control).unwrap();
        new_socket.publish(&control).unwrap();
        second.expect(control.id(), 2, "connection control").await;
        replacement.expect(control.id(), 2, "connection control").await;
        for peer in [&mut second, &mut replacement] {
            assert!(timeout(Duration::from_millis(150), peer.client.receive()).await.is_err());
        }
        println!("after socket closure the saved target refused the send; sibling and replacement received only their controls");

        shutdown.shutdown();
        hosted.await.unwrap().unwrap();
    })
    .await
    .unwrap();
}

type WireProbe = WebSocketStream<MaybeTlsStream<TcpStream>>;

async fn publication_record(probe: &mut WireProbe, operation: &str) -> Value {
    let text = probe.next().await.unwrap().unwrap().into_text().unwrap();
    let record: Value = serde_json::from_str(text.strip_suffix('\x1e').unwrap()).unwrap();
    assert_eq!(record["type"], 1);
    assert_eq!(record["target"], operation);
    assert!(record.get("invocationId").is_none());
    let arguments = record["arguments"].as_array().unwrap();
    assert_eq!(arguments.len(), 1);
    serde_json::from_str(arguments[0].as_str().unwrap()).unwrap()
}

async fn submit_notice(bus: &MessageBus, number: u32) -> Uuid {
    let envelope = Envelope::encode(&OrderNotice {
        number,
        text: format!("order {number}"),
    })
    .unwrap();
    let id = envelope.id();
    let origin = TrustedOrigin::authenticated("orders", "app-publisher", None).unwrap();
    bus.dispatch(MessageContext::new(origin, envelope, Utc::now()), true)
        .await
        .unwrap();
    id
}

fn expect_notices(peer: &mut RegisteredPeer, expected: &[(Uuid, u32)]) {
    for (id, number) in expected {
        let (message, context) = peer.seen.try_recv().unwrap();
        assert_eq!(context.envelope().id(), *id);
        assert_eq!(context.origin(), &peer.origin);
        assert_eq!(message.number, *number);
        assert_eq!(message.text, format!("order {number}"));
    }
    assert!(peer.seen.try_recv().is_err());
}

#[tokio::test]
async fn hosted_coalescing_flushes_real_batches_to_the_registered_client() {
    timeout(WAIT, async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let hub = Hub::new("order-service").unwrap();
        // The count and drain cases cannot be flushed by the timer.
        let (publisher, worker) = hub
            .coalesce_outgoing(CoalescingOptions {
                flush_interval: Duration::from_secs(60),
                max_batch_size: 3,
            })
            .unwrap();
        let editors = TrustedOrigin::authenticated("orders", "editors-path", None).unwrap();
        let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
        bus.local("membership", queue(QueueMode::Inline).0).unwrap();
        bus.local("publish", queue(QueueMode::Inline).0).unwrap();
        bus.route::<MembershipChange>("membership").unwrap();
        bus.route::<OrderNotice>("publish").unwrap();
        bus.handle("membership", {
            let editors = editors.clone();
            move |_: MembershipChange, context: MessageContext| {
                assert_eq!(context.origin(), &editors);
                async move {
                    add_caller_to_group(&context, ORDERS_GROUP).map_err(|_| QueueError::Handler)
                }
            }
        })
        .unwrap();
        bus.handle("publish", {
            let publisher = publisher.clone();
            move |notice: OrderNotice, context: MessageContext| {
                let publisher = publisher.clone();
                async move {
                    assert_eq!(context.origin().source(), "app-publisher");
                    let result = if notice.number < 10 {
                        publisher.publish(context.envelope())
                    } else {
                        publisher.publish_to_group(ORDERS_GROUP, context.envelope())
                    };
                    result.map_err(|_| QueueError::Handler)
                }
            }
        })
        .unwrap();
        let bus = bus.build();
        let router = Router::new()
            .nest(
                "/editors",
                hub.router_with_ingress::<MembershipChange>(bus.clone())
                    .layer(Extension(editors)),
            )
            .nest("/viewers", hub.router());
        let mut host = Host::new(Duration::from_secs(5)).unwrap();
        register_hub(&mut host, listener, router);
        register_coalescer(&mut host, worker);
        let shutdown = host.handle();
        let hosted = tokio::spawn(host.run());

        let edit = ClientEndpoint::new(&format!("http://{address}/editors"), "editor").unwrap();
        let view = ClientEndpoint::new(&format!("http://{address}/viewers"), "viewer").unwrap();
        let mut editor = RegisteredPeer::connect(&edit, "editor").await;
        let mut viewer = RegisteredPeer::connect(&view, "viewer").await;
        editor.change_membership(MembershipChange::Join).await;
        let (mut probe, _) = connect_async(format!("ws://{address}/viewers")).await.unwrap();
        probe
            .send(Message::Text("{\"protocol\":\"json\",\"version\":1}\x1e".into()))
            .await
            .unwrap();
        assert_eq!(probe.next().await.unwrap().unwrap().into_text().unwrap(), "{}\x1e");

        let first = submit_notice(&bus, 1).await;
        let group_first = submit_notice(&bus, 11).await;
        let second = submit_notice(&bus, 2).await;
        let group_second = submit_notice(&bus, 12).await;
        let group_third = submit_notice(&bus, 13).await;
        editor.client.receive().await.unwrap();
        expect_notices(
            &mut editor,
            &[(group_first, 11), (group_second, 12), (group_third, 13)],
        );
        println!("count flushed the group independently of the partial broadcast window");

        let third = submit_notice(&bus, 3).await;
        let broadcast = [(first, 1), (second, 2), (third, 3)];
        let batch = publication_record(&mut probe, "ReceiveCoalescedMessages").await;
        assert_eq!(batch["wolverineBatch"], true);
        let items = batch["items"].as_array().unwrap();
        assert_eq!(items.len(), broadcast.len());
        for (item, (id, number)) in items.iter().zip(broadcast) {
            let event: Value = serde_json::from_str(item.as_str().unwrap()).unwrap();
            assert_eq!(event["id"], id.to_string());
            assert_eq!(event["type"], OrderNotice::NAME);
            assert_eq!(event["data"]["number"], number);
            assert_eq!(event["data"]["text"], format!("order {number}"));
        }
        for peer in [&mut editor, &mut viewer] {
            peer.client.receive().await.unwrap();
            expect_notices(peer, &broadcast);
        }
        println!("wire probe received one type-1 batch of three CloudEvents strings; native clients dispatched the originals in order");

        let immediate = Envelope::encode(&OrderNotice {
            number: 0,
            text: "immediate".into(),
        })
        .unwrap();
        assert_eq!(hub.publish(&immediate).unwrap(), 3);
        let event = publication_record(&mut probe, "ReceiveMessage").await;
        assert_eq!(event["id"], immediate.id().to_string());
        editor.expect(immediate.id(), 0, "immediate").await;
        viewer.expect(immediate.id(), 0, "immediate").await;

        let single = submit_notice(&bus, 4).await;
        let tail_first = submit_notice(&bus, 14).await;
        let tail_second = submit_notice(&bus, 15).await;
        shutdown.shutdown();
        hosted.await.unwrap().unwrap();
        assert!(matches!(publisher.publish(&immediate), Err(CoalescingError::Closed)));
        let event = publication_record(&mut probe, "ReceiveMessage").await;
        assert_eq!(event["id"], single.to_string());
        viewer.expect(single, 4, "order 4").await;
        editor.client.receive().await.unwrap();
        editor.client.receive().await.unwrap();
        let mut tail = Vec::new();
        for _ in 0..3 {
            let (notice, context) = editor.seen.try_recv().unwrap();
            assert_eq!(context.origin(), &editor.origin);
            assert_eq!(notice.text, format!("order {}", notice.number));
            if notice.number == 4 {
                assert_eq!(context.envelope().id(), single);
            } else {
                tail.push((context.envelope().id(), notice.number));
            }
        }
        assert_eq!(tail, [(tail_first, 14), (tail_second, 15)]);
        assert!(editor.seen.try_recv().is_err());
        println!("clean host shutdown drained a partial group batch and a singleton on ReceiveMessage");

        editor.client.close().await.unwrap();
        viewer.client.close().await.unwrap();
        probe.close(None).await.unwrap();
        assert!(matches!(probe.next().await, Some(Ok(Message::Close(_)))));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn idle_connection_window_flushes_on_age_while_the_host_is_live() {
    timeout(WAIT, async {
        const INTERVAL: Duration = Duration::from_secs(1);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let hub = Hub::new("order-service").unwrap();
        let (publisher, worker) = hub
            .coalesce_outgoing(CoalescingOptions {
                flush_interval: INTERVAL,
                max_batch_size: 3,
            })
            .unwrap();
        let origin = TrustedOrigin::authenticated("orders", "configured-hub", None).unwrap();
        let (capture, mut targets) = mpsc::channel(2);
        let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
        bus.local("capture", queue(QueueMode::Inline).0).unwrap();
        bus.route::<OrderRequest>("capture").unwrap();
        bus.handle("capture", {
            let origin = origin.clone();
            move |_: OrderRequest, context: MessageContext| {
                assert_eq!(context.origin(), &origin);
                let capture = capture.clone();
                async move {
                    capture
                        .try_send(calling_connection(&context).unwrap())
                        .map_err(|_| QueueError::Handler)
                }
            }
        })
        .unwrap();
        let router = Router::new().nest(
            "/orders",
            hub.router_with_ingress::<OrderRequest>(bus.build())
                .layer(Extension(origin)),
        );
        let mut host = Host::new(Duration::from_secs(5)).unwrap();
        register_hub(&mut host, listener, router);
        register_coalescer(&mut host, worker);
        let shutdown = host.handle();
        let hosted = tokio::spawn(host.run());
        let endpoint =
            ClientEndpoint::new(&format!("http://{address}/orders"), "orders-app").unwrap();
        let mut chosen = RegisteredPeer::connect(&endpoint, "chosen").await;
        let mut sibling = RegisteredPeer::connect(&endpoint, "sibling").await;
        let registration = Envelope::encode(&OrderRequest { number: 1 }).unwrap();
        chosen.client.publish(&registration).await.unwrap();
        let target = targets.recv().await.unwrap();
        sibling.client.publish(&registration).await.unwrap();
        let other_target = targets.recv().await.unwrap();

        let originals = [1, 2].map(|number| {
            Envelope::encode(&OrderNotice {
                number,
                text: format!("order {number}"),
            })
            .unwrap()
        });
        // Both synchronous admissions occur before the current-thread runtime
        // can drive the worker. Neither count nor byte/window limits can flush.
        let admitted = Instant::now();
        for envelope in &originals {
            publisher.publish_to_connection(&target, envelope).unwrap();
        }
        assert!(chosen.seen.try_recv().is_err());
        println!("admitted two originals to one connection with count limit three");

        let control = Envelope::encode(&OrderNotice {
            number: 0,
            text: "sibling control".into(),
        })
        .unwrap();
        {
            let sibling_receive = sibling.client.receive();
            tokio::pin!(sibling_receive);
            tokio::select! {
                biased;
                unexpected = &mut sibling_receive => panic!("sibling received a batch or closed: {unexpected:?}"),
                received = chosen.client.receive() => received.unwrap(),
            }
            // There is only a lower bound, no precise wake-up expectation.
            assert!(admitted.elapsed() >= INTERVAL);
            assert!(!hosted.is_finished());
            expect_notices(&mut chosen, &[(originals[0].id(), 1), (originals[1].id(), 2)]);
            other_target.publish(&control).unwrap();
            sibling_receive.await.unwrap();
        }
        let (notice, context) = sibling.seen.try_recv().unwrap();
        assert_eq!(notice.text, "sibling control");
        assert_eq!(context.envelope().id(), control.id());
        assert_eq!(context.origin(), &sibling.origin);
        assert!(sibling.seen.try_recv().is_err());
        println!("age alone flushed both originals in one native receive; the sibling saw only its own control");

        chosen.client.close().await.unwrap();
        sibling.client.close().await.unwrap();
        shutdown.shutdown();
        hosted.await.unwrap().unwrap();
    })
    .await
    .unwrap();
}

#[derive(Deserialize, Serialize)]
struct ContinueOrder {
    recipient: ConnectionSelector,
    number: u32,
}

impl WireMessage for ContinueOrder {
    const NAME: &'static str = "continue_order";
    const VERSION: u32 = 1;
}

#[tokio::test]
async fn serialized_continuation_selects_the_original_live_connection() {
    timeout(WAIT, async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let operation = "Orders.ContinuationNotice";
        let hub = Hub::new("order-service")
            .unwrap()
            .with_publication_operation(operation)
            .unwrap();
        let ingress = TrustedOrigin::authenticated("orders", "configured-hub", None).unwrap();
        let workflow = TrustedOrigin::authenticated("orders", "order-workflow", None).unwrap();
        let (stage, mut staged) = mpsc::channel::<Vec<u8>>(2);
        let (results, mut published) = mpsc::channel(2);
        let (continuations, runner) = queue(QueueMode::Buffered);
        let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
        bus.local("start", queue(QueueMode::Inline).0).unwrap();
        bus.local("continue", continuations).unwrap();
        bus.route::<OrderRequest>("start").unwrap();
        bus.route::<ContinueOrder>("continue").unwrap();
        bus.handle("start", {
            let ingress = ingress.clone();
            move |request: OrderRequest, context: MessageContext| {
                assert_eq!(context.origin(), &ingress);
                let stage = stage.clone();
                async move {
                    let next = Envelope::encode(&ContinueOrder {
                        recipient: calling_connection_selector(&context).unwrap(),
                        number: request.number,
                    })
                    .unwrap();
                    let next = context.outgoing(next, &BTreeSet::new()).unwrap();
                    stage.try_send(next.to_vec().unwrap()).map_err(|_| QueueError::Handler)
                }
            }
        })
        .unwrap();
        bus.handle("continue", {
            let hub = hub.clone().with_publication_operation("Orders.Other").unwrap();
            let workflow = workflow.clone();
            move |next: ContinueOrder, context: MessageContext| {
                assert_eq!(context.origin(), &workflow);
                assert!(calling_connection(&context).is_none());
                assert!(calling_connection_selector(&context).is_none());
                let hub = hub.clone();
                let results = results.clone();
                async move {
                    let reply = Envelope::encode(&OrderNotice {
                        number: next.number,
                        text: "continued order".into(),
                    })
                    .unwrap();
                    let reply = context.outgoing(reply, &BTreeSet::new()).unwrap();
                    let result = hub.resolve_connection(next.recipient)
                        .and_then(|target| target.publish(&reply))
                        .map(|()| reply.id());
                    results.try_send(result).map_err(|_| QueueError::Handler)
                }
            }
        })
        .unwrap();
        let bus = bus.build();
        let router = Router::new().nest(
            "/orders",
            hub.router_with_ingress::<OrderRequest>(bus.clone()).layer(Extension(ingress)),
        );
        let mut host = Host::new(Duration::from_secs(5)).unwrap();
        register_hub(&mut host, listener, router);
        runner.attach(&mut host, "continuation-queue").unwrap();
        let shutdown = host.handle();
        let hosted = tokio::spawn(host.run());
        let endpoint = ClientEndpoint::new(&format!("http://{address}/orders"), "orders-app")
            .unwrap()
            .with_receive_operation(operation)
            .unwrap();
        let mut caller = RegisteredPeer::connect(&endpoint, "caller").await;
        let mut sibling = RegisteredPeer::connect(&endpoint, "sibling").await;

        let start = Envelope::encode(&OrderRequest { number: 42 }).unwrap();
        caller.client.publish(&start).await.unwrap();
        // Inline ingress has already returned. Only canonical bytes crossed
        // this boundary; no context, sender, or target is supplied to the bus.
        let bytes = staged.recv().await.unwrap();
        let next = Envelope::from_slice(&bytes, Default::default()).unwrap();
        assert_eq!(next.causation_id(), Some(start.id()));
        bus.dispatch(MessageContext::new(workflow.clone(), next, Utc::now()), true)
            .await
            .unwrap();
        let reply = published.recv().await.unwrap().unwrap();
        caller.expect(reply, 42, "continued order").await;
        println!("decoded server-owned continuation routed the typed reply after the original dispatch ended");

        let pending = Envelope::encode(&OrderRequest { number: 43 }).unwrap();
        caller.client.publish(&pending).await.unwrap();
        let pending_bytes = staged.recv().await.unwrap();
        let pending = Envelope::from_slice(&pending_bytes, Default::default()).unwrap();
        // Used only to observe the original socket closing; the workflow
        // handler resolves from the decoded selector on every attempt.
        let original = hub.resolve_connection(pending.decode::<ContinueOrder>().unwrap().recipient).unwrap();
        caller.client.close().await.unwrap();
        original.closed().await;
        drop(original);
        let mut replacement = RegisteredPeer::connect(&endpoint, "caller").await;
        bus.dispatch(MessageContext::new(workflow, pending, Utc::now()), true)
            .await
            .unwrap();
        assert_eq!(published.recv().await.unwrap(), Err(ConnectionPublishError::Closed));

        let control = Envelope::encode(&OrderNotice {
            number: 0,
            text: "live control".into(),
        })
        .unwrap();
        assert_eq!(hub.publish(&control).unwrap(), 2);
        for peer in [&mut sibling, &mut replacement] {
            peer.expect(control.id(), 0, "live control").await;
        }
        // Keep both receives driven long enough to detect an extra frame
        // behind the control. Cancelling these receives closes the clients.
        let observe = async {
            tokio::select! {
                r = sibling.client.receive() => panic!("sibling received extra work or closed: {r:?}"),
                r = replacement.client.receive() => panic!("replacement received extra work or closed: {r:?}"),
            }
        };
        assert!(timeout(Duration::from_millis(150), observe).await.is_err());
        println!("a decoded stale selector returned Closed; the live sibling and replacement saw only the control");
        shutdown.shutdown();
        hosted.await.unwrap().unwrap();
    })
    .await
    .unwrap();
}

#[derive(Deserialize, Serialize)]
struct CalculateOrder(u32);

impl WireMessage for CalculateOrder {
    const NAME: &'static str = "calculate_order";
    const VERSION: u32 = 1;
}

#[tokio::test]
async fn plain_buffered_returns_inherit_the_calling_connection_unless_overridden() {
    timeout(WAIT, async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let operation = "Orders.Calculated";
        let hub = Hub::new("order-service")
            .unwrap()
            .with_publication_operation(operation)
            .unwrap();
        let ingress = TrustedOrigin::authenticated("orders", "configured-hub", None).unwrap();
        let membership = TrustedOrigin::authenticated("orders", "member-endpoint", None).unwrap();
        let (math, runner) = queue(QueueMode::Buffered);
        math.pause().unwrap();
        let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
        bus.local("start", queue(QueueMode::Inline).0).unwrap();
        bus.local("math", math.clone()).unwrap();
        bus.local("publish", queue(QueueMode::Inline).0).unwrap();
        bus.route::<OrderRequest>("start").unwrap();
        bus.route::<MembershipChange>("start").unwrap();
        bus.route::<CalculateOrder>("math").unwrap();
        bus.route::<OrderNotice>("publish").unwrap();
        bus.handle("start", {
            let membership = membership.clone();
            move |_: MembershipChange, context: MessageContext| {
                assert_eq!(context.origin(), &membership);
                async move {
                    add_caller_to_group(&context, ORDERS_GROUP).map_err(|_| QueueError::Handler)
                }
            }
        })
        .unwrap();
        bus.handle_returning("start", |request: OrderRequest, _| async move {
            Ok(CalculateOrder(request.number))
        })
        .unwrap();
        bus.handle_returning("math", {
            let ingress = ingress.clone();
            move |work: CalculateOrder, context: MessageContext| {
                assert_eq!(context.origin(), &ingress);
                assert!(calling_connection(&context).is_none());
                assert!(calling_connection_selector(&context).is_none());
                async move {
                    Ok(OrderNotice {
                        number: work.0 * 2,
                        text: "calculated order".into(),
                    })
                }
            }
        })
        .unwrap();
        hub.register_return_publication(
            &mut bus,
            "publish",
            |notice: &OrderNotice, origin| {
                assert_eq!(origin.source(), "configured-hub");
                if notice.number == 14 {
                    ReturnAudience::Group(ORDERS_GROUP.into())
                } else {
                    ReturnAudience::InheritedConnection
                }
            },
        )
        .unwrap();
        let bus = bus.build();
        let router = Router::new()
            .nest(
                "/orders",
                hub.router_with_returning_ingress::<OrderRequest>(bus.clone())
                    .layer(Extension(ingress.clone())),
            )
            .nest(
                "/members",
                hub.router_with_ingress::<MembershipChange>(bus.clone())
                    .layer(Extension(membership)),
            );
        let mut host = Host::new(Duration::from_secs(5)).unwrap();
        register_hub(&mut host, listener, router);
        runner.attach(&mut host, "order-math").unwrap();
        let shutdown = host.handle();
        let hosted = tokio::spawn(host.run());
        let source = ClientEndpoint::new(&format!("http://{address}/orders"), "caller")
            .unwrap()
            .with_receive_operation(operation)
            .unwrap();
        let member = ClientEndpoint::new(&format!("http://{address}/members"), "member")
            .unwrap()
            .with_receive_operation(operation)
            .unwrap();
        let mut caller = RegisteredPeer::connect(&source, "caller").await;
        let mut sibling = RegisteredPeer::connect(&member, "sibling").await;
        sibling.change_membership(MembershipChange::Join).await;

        let first = Envelope::encode(&OrderRequest { number: 5 }).unwrap();
        caller.client.publish(&first).await.unwrap();
        // Void completion followed the inline return's buffered admission,
        // but the child cannot start until its host-owned queue resumes.
        assert_eq!(math.snapshot().buffered, 1);
        assert_eq!(math.snapshot().active, 0);
        assert_eq!(math.snapshot().completed, 0);
        math.resume();
        caller.client.receive().await.unwrap();
        let (notice, context) = caller.seen.try_recv().unwrap();
        assert_eq!(notice.number, 10);
        assert_eq!(notice.text, "calculated order");
        assert_eq!(context.origin(), &caller.origin);
        assert_eq!(context.envelope().correlation_id(), Some(first.id()));
        assert_ne!(context.envelope().id(), first.id());
        println!("after ingress completed, the buffered handler's plain return reached only the inherited caller");

        let second = Envelope::encode(&OrderRequest { number: 7 }).unwrap();
        caller.client.publish(&second).await.unwrap();
        sibling.client.receive().await.unwrap();
        let (notice, context) = sibling.seen.try_recv().unwrap();
        assert_eq!(notice.number, 14);
        assert_eq!(notice.text, "calculated order");
        assert_eq!(context.origin(), &sibling.origin);
        assert_eq!(context.envelope().correlation_id(), Some(second.id()));
        println!("the registered route's explicit group took precedence over the inherited caller");

        let unbound = OrderNotice {
            number: 99,
            text: "no inherited connection".into(),
        };
        assert!(matches!(
            bus.publish(&unbound, ingress).await,
            Err(raddle_messaging::BusError::Queue(QueueError::Handler))
        ));

        let control = Envelope::encode(&OrderNotice {
            number: 0,
            text: "live control".into(),
        })
        .unwrap();
        assert_eq!(hub.publish(&control).unwrap(), 2);
        for peer in [&mut caller, &mut sibling] {
            peer.expect(control.id(), 0, "live control").await;
        }
        let observe = async {
            tokio::select! {
                r = caller.client.receive() => panic!("caller received extra work or closed: {r:?}"),
                r = sibling.client.receive() => panic!("sibling received extra work or closed: {r:?}"),
            }
        };
        assert!(timeout(Duration::from_millis(150), observe).await.is_err());
        shutdown.shutdown();
        hosted.await.unwrap().unwrap();
    })
    .await
    .unwrap();
}
