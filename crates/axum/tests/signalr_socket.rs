//! An independent Rust client drives the SignalR wire contract over real sockets.
#![cfg(all(feature = "signalr", feature = "transport-messaging"))]
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use axum::extract::Request;
use axum::http::{HeaderValue, header};
use axum::middleware::{Next, from_fn};
use axum::{Extension, Router};
use chrono::{DateTime, Utc};
use futures_util::{SinkExt, StreamExt};
use raddle::RuntimeBuilder;
use raddle::wire::{Envelope, WireMessage};
use raddle_axum::signalr::Hub;
use raddle_messaging::{
    BusBuilder, LocalQueue, MessageBus, MessageContext, QueueError, QueueMode, QueueSettings,
    TrustedOrigin,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::{Error, Message};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(15);
type Peer = WebSocketStream<MaybeTlsStream<TcpStream>>;

#[derive(Deserialize, Serialize)]
struct OrderNotice {
    text: String,
}

impl WireMessage for OrderNotice {
    const NAME: &'static str = "order_notice";
    const VERSION: u32 = 1;
}

async fn connect(url: &str) -> Peer {
    let (peer, _) = connect_async(url).await.unwrap();
    hub_handshake(peer).await
}

async fn hub_handshake(mut peer: Peer) -> Peer {
    // These are the public SignalR records, independent of the server module.
    peer.send(Message::Text(
        "{\"protocol\":\"json\",\"version\":1}\x1e".into(),
    ))
    .await
    .unwrap();
    assert_eq!(
        peer.next().await.unwrap().unwrap().into_text().unwrap(),
        "{}\x1e"
    );
    peer
}

async fn notice(peer: &mut Peer) -> Value {
    notice_on(peer, "ReceiveMessage").await
}

async fn notice_on(peer: &mut Peer, operation: &str) -> Value {
    let frame = peer.next().await.unwrap().unwrap().into_text().unwrap();
    let record = frame.strip_suffix('\x1e').unwrap();
    let invocation: Value = serde_json::from_str(record).unwrap();
    assert_eq!(invocation["type"], 1);
    assert_eq!(invocation["target"], operation);
    assert!(invocation.get("invocationId").is_none());
    let arguments = invocation["arguments"].as_array().unwrap();
    assert_eq!(arguments.len(), 1);
    serde_json::from_str(arguments[0].as_str().unwrap()).unwrap()
}

async fn close(mut peer: Peer) {
    peer.close(None).await.unwrap();
    assert!(matches!(peer.next().await, Some(Ok(Message::Close(_)))));
}

#[cfg(feature = "signalr-client")]
#[tokio::test]
async fn registered_signalr_publishers_refuse_protected_payloads_without_sending() {
    use raddle_axum::signalr::Error as PublishError;
    use raddle_axum::signalr::client::{ClientEndpoint, ClientError};

    timeout(WAIT, async {
        let hub = Hub::new("fixture-orders").unwrap();
        let router = Router::new().nest("/orders", hub.clone().router());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let server = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async {
                    let _ = stopped.await;
                })
                .await
        });
        let mut peer = connect(&format!("ws://{address}/orders")).await;
        let endpoint =
            ClientEndpoint::new(&format!("http://{address}/orders"), "fixture-client").unwrap();
        let mut client = endpoint.connect().await.unwrap();
        let ordinary = Envelope::encode(&OrderNotice {
            text: "clear notice".into(),
        })
        .unwrap();
        let protected = Envelope::from_parts(
            ordinary.metadata(),
            json!({"format":"raddle-aes-fixture","ciphertext":"not application data"}),
            Default::default(),
        )
        .unwrap();
        assert!(matches!(
            hub.publish(&protected),
            Err(PublishError::Unsupported)
        ));
        assert!(matches!(
            client.publish(&protected).await,
            Err(ClientError::Envelope(PublishError::Unsupported))
        ));
        // The baseline has no native dispatch representation to silently drop.
        let mut grouped = serde_json::to_value(&ordinary).unwrap();
        grouped["dispatch"] = json!({"group":"orders"});
        assert!(
            Envelope::from_slice(&serde_json::to_vec(&grouped).unwrap(), Default::default())
                .is_err()
        );

        assert_eq!(hub.publish(&ordinary).unwrap(), 2);
        let event = notice(&mut peer).await;
        assert_eq!(event["data"], json!({"text":"clear notice"}));
        client.close().await.unwrap();
        close(peer).await;
        stop.send(()).unwrap();
        server.await.unwrap().unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn configured_publish_reaches_only_the_selected_signalr_audience() {
    timeout(WAIT, async {
        let orders = Hub::new("order-service").unwrap();
        let other = Hub::new("other-service").unwrap();
        let router = Router::new()
            .nest("/api/orders", orders.router())
            .nest("/api/other", other.router());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let server = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async {
                    let _ = stopped.await;
                })
                .await
        });

        let mut first = connect(&format!("ws://{address}/api/orders")).await;
        let mut second = connect(&format!("ws://{address}/api/orders")).await;
        let mut neighbor = connect(&format!("ws://{address}/api/other")).await;

        let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
        let (queue, _runner) = LocalQueue::new(QueueSettings {
            mode: QueueMode::Inline,
            capacity: 4,
            parallelism: 1,
        })
        .unwrap();
        bus.local("orders-hub", queue).unwrap();
        bus.route::<OrderNotice>("orders-hub").unwrap();
        bus.handle("orders-hub", move |_: OrderNotice, context| {
            let orders = orders.clone();
            async move {
                orders
                    .publish(context.envelope())
                    .map_err(|_| QueueError::Handler)?;
                Ok(())
            }
        })
        .unwrap();
        let bus = bus.build();
        let origin = TrustedOrigin::authenticated("application", "orders", None).unwrap();
        let correlation = Uuid::new_v4();
        let envelope = Envelope::encode(&OrderNotice {
            text: "café \u{1e} ready".into(),
        })
        .unwrap()
        .correlated(correlation, Uuid::new_v4())
        .unwrap()
        .with_header("topic".into(), "wrong_operation".into())
        .unwrap()
        .with_header("saga-id".into(), "Group=other".into())
        .unwrap();
        bus.dispatch(
            MessageContext::new(origin, envelope.clone(), Utc::now()),
            true,
        )
        .await
        .unwrap();

        let sentinel = Envelope::encode(&OrderNotice {
            text: "neighbor".into(),
        })
        .unwrap();
        assert_eq!(other.publish(&sentinel).unwrap(), 1);
        let neighboring_event = notice(&mut neighbor).await;
        assert_eq!(neighboring_event["id"], sentinel.id().to_string());
        assert_eq!(neighboring_event["source"], "other-service");

        let event = notice(&mut first).await;
        assert_eq!(notice(&mut second).await, event);
        assert_eq!(event["id"], envelope.id().to_string());
        assert_eq!(event["type"], "order_notice");
        assert_eq!(event["source"], "order-service");
        assert_eq!(event["specversion"], "1.0");
        assert_eq!(event["datacontenttype"], "application/json; charset=utf-8");
        assert_eq!(event["traceid"], correlation.to_string());
        assert_eq!(event["data"], json!({"text": "café \u{1e} ready"}));
        assert!(event.get("topic").is_none());
        assert!(event.get("saga-id").is_none());
        let _: DateTime<Utc> = serde_json::from_value(event["time"].clone()).unwrap();

        // Stop accepting connections while the independent peers close their
        // existing upgrades. Join both the host and all close handshakes.
        stop.send(()).unwrap();
        let ((), (), (), joined) =
            tokio::join!(close(first), close(second), close(neighbor), server);
        joined.unwrap().unwrap();
        drop(TcpListener::bind(address).await.unwrap());
    })
    .await
    .unwrap();
}

async fn invoke_receive_message(peer: &mut Peer, invocation_id: &str, event: Value) {
    let frame = json!({
        "type": 1,
        "invocationId": invocation_id,
        "target": "ReceiveMessage",
        "arguments": [event.to_string()],
    });
    peer.send(Message::Text(format!("{frame}\x1e").into()))
        .await
        .unwrap();
    let frame = peer.next().await.unwrap().unwrap().into_text().unwrap();
    let completion: Value = serde_json::from_str(frame.strip_suffix('\x1e').unwrap()).unwrap();
    // The wire invocation ID correlates a void completion, not an application receipt.
    assert_eq!(
        completion,
        json!({"type": 3, "invocationId": invocation_id})
    );
}

#[tokio::test]
async fn configured_receive_message_dispatches_the_typed_body_with_host_origin() {
    timeout(WAIT, async {
        let (ingress, mut messages) = orders_ingress();
        let origin = TrustedOrigin::authenticated("verified", "test-host", None).unwrap();
        let router = Router::new()
            .nest("/without-origin", ingress.clone())
            .nest("/orders", ingress.layer(Extension(origin.clone())));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let server = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async {
                    let _ = stopped.await;
                })
                .await
        });

        let Err(Error::Http(refused)) =
            connect_async(format!("ws://{address}/without-origin")).await
        else {
            panic!("expected the host-origin check to reject the upgrade");
        };
        assert_eq!(refused.status().as_u16(), 401);
        let mut peer = connect(&format!("ws://{address}/orders")).await;
        let id = Uuid::new_v4();
        let correlation = Uuid::new_v4();
        let instant = "2026-12-03T16:00:00Z".parse::<DateTime<Utc>>().unwrap();
        invoke_receive_message(
            &mut peer,
            "identify-1",
            json!({
                "specversion": "1.0",
                "type": "order_notice",
                "data": {"text": "café \u{1e} ready"},
                "id": id,
                "time": instant,
                "traceid": correlation,
                "tenantid": "claimed-tenant",
                "source": "claimed-source",
            }),
        )
        .await;
        let (message, context) = messages.recv().await.unwrap();
        assert_eq!(message.text, "café \u{1e} ready");
        assert_eq!(context.envelope().id(), id);
        assert_eq!(context.envelope().version(), 1);
        assert_eq!(context.envelope().contract(), "order_notice");
        assert_eq!(context.envelope().created_at(), instant);
        assert_eq!(context.envelope().correlation_id(), Some(correlation));
        assert_eq!(context.origin(), &origin);

        invoke_receive_message(
            &mut peer,
            "ignored-contract",
            json!({"type": "unconfigured", "data": {"text": "do not dispatch"}}),
        )
        .await;
        assert!(messages.try_recv().is_err());

        // The pinned sample sends only type and data.
        invoke_receive_message(
            &mut peer,
            "minimal-event",
            json!({"type": "order_notice", "data": {"text": "from sample"}}),
        )
        .await;
        let (message, context) = messages.recv().await.unwrap();
        assert_eq!(message.text, "from sample");
        assert!(!context.envelope().id().is_nil());
        assert_ne!(context.envelope().id(), id);
        assert_eq!(context.origin(), &origin);

        close(peer).await;
        #[cfg(feature = "signalr-client")]
        {
            use raddle_axum::signalr::{MAX_CLIENT_INVOCATION_BYTES, client::ClientEndpoint};

            // Exercise the shared size profile through the actual public pair.
            // Leave room in the encoded record for the hub and CloudEvents JSON.
            let text = "a".repeat(MAX_CLIENT_INVOCATION_BYTES - 512);
            let envelope = Envelope::encode(&OrderNotice { text: text.clone() }).unwrap();
            let endpoint =
                ClientEndpoint::new(&format!("http://{address}/orders"), "test-client").unwrap();
            let mut client = endpoint.connect().await.unwrap();
            client.publish(&envelope).await.unwrap();
            let (message, context) = messages.recv().await.unwrap();
            assert_eq!(message.text, text);
            assert_eq!(context.envelope().id(), envelope.id());
            assert_eq!(context.origin(), &origin);
            client.close().await.unwrap();
        }
        stop.send(()).unwrap();
        server.await.unwrap().unwrap();
        drop(TcpListener::bind(address).await.unwrap());
    })
    .await
    .unwrap();
}

fn orders_ingress() -> (Router, mpsc::Receiver<(OrderNotice, MessageContext)>) {
    let hub = Hub::new("order-service").unwrap();
    let (bus, messages) = orders_bus();
    (hub.router_with_ingress::<OrderNotice>(bus), messages)
}

fn orders_bus() -> (MessageBus, mpsc::Receiver<(OrderNotice, MessageContext)>) {
    let (seen, messages) = mpsc::channel(4);
    let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
    let (queue, _runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 4,
        parallelism: 1,
    })
    .unwrap();
    bus.local("orders", queue).unwrap();
    bus.route::<OrderNotice>("orders").unwrap();
    bus.handle("orders", move |message: OrderNotice, context| {
        let seen = seen.clone();
        async move {
            seen.try_send((message, context))
                .map_err(|_| QueueError::Handler)
        }
    })
    .unwrap();
    (bus.build(), messages)
}

#[cfg(feature = "signalr-client")]
#[tokio::test]
async fn configured_publication_operation_reaches_only_its_registered_handler() {
    use raddle_axum::signalr::{
        Error as SignalRError,
        client::{ClientEndpoint, ClientError},
    };

    const SPECIAL: &str = "ReceivePriorityOrder";
    timeout(WAIT, async {
        let hub = Hub::new("order-service").unwrap();
        let priority = hub.clone().with_publication_operation(SPECIAL).unwrap();
        assert!(matches!(
            hub.clone()
                .with_publication_operation("receivecoalescedmessages"),
            Err(SignalRError::InvalidPublicationOperation)
        ));
        let (ingress, mut hub_received) = orders_bus();
        let hub_origin = TrustedOrigin::authenticated("orders", "registered-hub", None).unwrap();
        let router = Router::new().nest(
            "/orders",
            hub.router_with_ingress::<OrderNotice>(ingress)
                .layer(Extension(hub_origin.clone())),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let server = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async {
                    let _ = stopped.await;
                })
                .await
        });
        let endpoint = ClientEndpoint::new(&format!("http://{address}/orders"), "client").unwrap();
        assert!(matches!(
            endpoint
                .clone()
                .with_receive_operation("ReceiveCoalescedMessages"),
            Err(ClientError::Envelope(
                SignalRError::InvalidPublicationOperation
            ))
        ));
        let priority_endpoint = endpoint.clone().with_receive_operation(SPECIAL).unwrap();
        let (priority_bus, mut priority_messages) = orders_bus();
        let (default_bus, mut default_messages) = orders_bus();
        let priority_origin = TrustedOrigin::authenticated("orders", "priority", None).unwrap();
        let default_origin = TrustedOrigin::authenticated("orders", "default", None).unwrap();
        let mut priority_client = priority_endpoint
            .connect_with_ingress::<OrderNotice>(priority_bus, priority_origin.clone())
            .await
            .unwrap();
        let mut default_client = endpoint
            .connect_with_ingress::<OrderNotice>(default_bus, default_origin.clone())
            .await
            .unwrap();
        let mut wire = connect(&format!("ws://{address}/orders")).await;

        let outbound = Envelope::encode(&OrderNotice {
            text: "client still calls ReceiveMessage".into(),
        })
        .unwrap();
        priority_client.publish(&outbound).await.unwrap();
        let (message, context) = hub_received.try_recv().unwrap();
        assert_eq!(message.text, "client still calls ReceiveMessage");
        assert_eq!(context.envelope().id(), outbound.id());
        assert_eq!(context.origin(), &hub_origin);

        for (publisher, operation, body) in [
            (&hub, "ReceiveMessage", "ordinary order"),
            (&priority, SPECIAL, "priority order"),
            (&hub, "ReceiveMessage", "ordinary control"),
        ] {
            let envelope = Envelope::encode(&OrderNotice { text: body.into() })
                .unwrap()
                .with_header("topic".into(), "untrusted-operation".into())
                .unwrap();
            assert_eq!(publisher.publish(&envelope).unwrap(), 3);
            let event = notice_on(&mut wire, operation).await;
            assert_eq!(event["id"], envelope.id().to_string());
            assert_eq!(event["data"], json!({"text": body}));
            assert!(event.get("topic").is_none());
            let (client, messages, origin) = if operation == SPECIAL {
                (
                    &mut priority_client,
                    &mut priority_messages,
                    &priority_origin,
                )
            } else {
                (&mut default_client, &mut default_messages, &default_origin)
            };
            client.receive().await.unwrap();
            let (message, context) = messages.try_recv().unwrap();
            assert_eq!(message.text, body);
            assert_eq!(context.envelope().id(), envelope.id());
            assert_eq!(context.origin(), origin);
            println!(
                "{operation}: {} reached only its matching registered handler",
                envelope.id()
            );
        }
        assert!(priority_messages.try_recv().is_err());
        assert!(default_messages.try_recv().is_err());

        let ((), priority_closed, default_closed) =
            tokio::join!(close(wire), priority_client.close(), default_client.close());
        priority_closed.unwrap();
        default_closed.unwrap();
        stop.send(()).unwrap();
        server.await.unwrap().unwrap();
        drop(TcpListener::bind(address).await.unwrap());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn negotiated_websocket_delivers_receive_message_under_host_origin() {
    timeout(WAIT, async {
        let (ingress, mut messages) = orders_ingress();
        let router = Router::new()
            .nest("/api/orders", ingress.clone())
            .nest("/api/neighbor", ingress)
            .layer(from_fn(|mut request: Request, next: Next| async move {
                // The fixture host maps known credentials to verified identities.
                let subject = match request.headers().get(header::AUTHORIZATION) {
                    Some(value) if value == "Bearer orders-peer" => Some("orders-peer"),
                    Some(value) if value == "Bearer other-peer" => Some("other-peer"),
                    _ => None,
                };
                if let Some(subject) = subject {
                    request
                        .extensions_mut()
                        .insert(TrustedOrigin::authenticated("verified", subject, None).unwrap());
                }
                next.run(request).await
            }));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel();
        let server = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(async {
                    let _ = stopped.await;
                })
                .await
        });

        let hub_url = reqwest::Url::parse(&format!("http://{address}/api/orders")).unwrap();
        let mut negotiate_url = hub_url.clone();
        negotiate_url.set_path(&format!("{}/negotiate", hub_url.path()));
        negotiate_url
            .query_pairs_mut()
            .append_pair("negotiateVersion", "1");
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let refused = client.post(negotiate_url.clone()).send().await.unwrap();
        assert_eq!(refused.status().as_u16(), 401);
        let response = client
            .post(negotiate_url)
            .bearer_auth("orders-peer")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status().as_u16(), 200);
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        let response: Value = response.json().await.unwrap();
        assert_eq!(response["negotiateVersion"], 1);
        assert_eq!(
            response["availableTransports"],
            json!([{"transport": "WebSockets", "transferFormats": ["Text"]}])
        );
        let connection_id = response["connectionId"].as_str().unwrap();
        let token = response["connectionToken"].as_str().unwrap();
        assert!(!connection_id.is_empty());
        assert!(!token.is_empty());
        assert_ne!(token, connection_id);

        let mut socket_url = hub_url;
        socket_url.set_scheme("ws").unwrap();
        socket_url.query_pairs_mut().append_pair("id", token);
        let create_request = |url: &reqwest::Url, auth: &'static str| {
            let mut request = url.as_str().into_client_request().unwrap();
            request
                .headers_mut()
                .insert(header::AUTHORIZATION, HeaderValue::from_static(auth));
            request
        };
        let mut neighbor_url = socket_url.clone();
        neighbor_url.set_path("/api/neighbor");
        for request in [
            create_request(&neighbor_url, "Bearer orders-peer"),
            create_request(&socket_url, "Bearer other-peer"),
        ] {
            let Err(Error::Http(refused)) = connect_async(request).await else {
                panic!("expected scoped connection token to be refused");
            };
            assert_eq!(refused.status().as_u16(), 404);
        }

        let (peer, _) = connect_async(create_request(&socket_url, "Bearer orders-peer"))
            .await
            .unwrap();
        let mut peer = hub_handshake(peer).await;
        let id = Uuid::new_v4();
        invoke_receive_message(
            &mut peer,
            "negotiated-invocation",
            json!({
                "id": id,
                "type": "order_notice",
                "data": {"text": "negotiated hello"},
                "tenantid": "claimed-tenant",
            }),
        )
        .await;
        let (message, context) = messages.recv().await.unwrap();
        assert_eq!(message.text, "negotiated hello");
        assert_eq!(context.envelope().id(), id);
        assert_eq!(context.envelope().contract(), "order_notice");
        assert_eq!(
            context.origin(),
            &TrustedOrigin::authenticated("verified", "orders-peer", None).unwrap()
        );
        let Err(Error::Http(refused)) =
            connect_async(create_request(&socket_url, "Bearer orders-peer")).await
        else {
            panic!("expected a used connection token to be refused");
        };
        assert_eq!(refused.status().as_u16(), 404);

        close(peer).await;
        stop.send(()).unwrap();
        server.await.unwrap().unwrap();
        drop(TcpListener::bind(address).await.unwrap());
    })
    .await
    .unwrap();
}
