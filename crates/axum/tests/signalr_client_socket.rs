//! The Raddle client talks to an independent implementation of the public wire records.
#![cfg(feature = "signalr-client")]
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use raddle::wire::{Envelope, WireMessage};
use raddle_axum::signalr::{
    Error, MAX_CLIENT_INVOCATION_BYTES,
    client::{ClientEndpoint, ClientError},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::time::timeout;
use uuid::Uuid;

const HUB_PATH: &str = "/fixture/remote-messages";
const TOKEN: &str = "independent+connection/token=";

#[derive(Deserialize, Serialize)]
struct OrderNotice {
    text: String,
}

impl WireMessage for OrderNotice {
    const NAME: &'static str = "order_notice";
    const VERSION: u32 = 1;
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct NegotiateQuery {
    negotiate_version: u32,
}

async fn negotiate(Query(query): Query<NegotiateQuery>) -> Json<Value> {
    assert_eq!(query.negotiate_version, 1);
    Json(json!({
        "negotiateVersion": 1,
        "connectionId": "public-fixture-id",
        "connectionToken": TOKEN,
        "availableTransports": [{"transport": "WebSockets", "transferFormats": ["Text"]}],
    }))
}

#[derive(Deserialize)]
struct UpgradeQuery {
    id: String,
}

type Observation = (Value, oneshot::Sender<()>, oneshot::Receiver<()>);

async fn upgrade(
    Query(query): Query<UpgradeQuery>,
    State(observed): State<tokio::sync::mpsc::Sender<Observation>>,
    socket: WebSocketUpgrade,
) -> impl IntoResponse {
    assert_eq!(query.id, TOKEN);
    socket.on_upgrade(move |socket| serve(socket, observed))
}

async fn serve(mut socket: WebSocket, observed: tokio::sync::mpsc::Sender<Observation>) {
    let handshake = text_record(&mut socket).await;
    assert_eq!(handshake, json!({"protocol": "json", "version": 1}));
    socket.send(Message::Text("{}\x1e".into())).await.unwrap();

    let invocation = text_record(&mut socket).await;
    assert_eq!(invocation["type"], 1);
    assert_eq!(invocation["target"], "ReceiveMessage");
    let invocation_id = invocation["invocationId"].as_str().unwrap();
    assert!(!invocation_id.is_empty());
    let arguments = invocation["arguments"].as_array().unwrap();
    assert_eq!(arguments.len(), 1);
    let event = serde_json::from_str(arguments[0].as_str().unwrap()).unwrap();

    let (release, wait) = oneshot::channel();
    let (closed, closure) = oneshot::channel();
    observed.send((event, release, closure)).await.unwrap();
    wait.await.unwrap();
    // A co-located hub ping and an unrelated completion are not success.
    // Only the type-3 record carrying this wire invocation ID completes it.
    let completion = json!({"type": 3, "invocationId": invocation_id});
    let batch = format!(
        "{{\"type\":6}}\x1e{{\"type\":3,\"invocationId\":\"other\",\"error\":\"unrelated\"}}\x1e{completion}\x1e"
    );
    socket.send(Message::Text(batch.into())).await.unwrap();
    assert!(matches!(socket.recv().await, Some(Ok(Message::Close(_)))));
    closed.send(()).unwrap();
}

async fn text_record(socket: &mut WebSocket) -> Value {
    let message = socket.recv().await.unwrap().unwrap();
    let Message::Text(text) = message else {
        panic!("expected a SignalR text record");
    };
    serde_json::from_str(text.strip_suffix('\x1e').unwrap()).unwrap()
}

#[tokio::test]
async fn registered_client_publishes_typed_envelope_to_the_configured_hub() {
    timeout(Duration::from_secs(15), async {
        let (observed, mut events) = tokio::sync::mpsc::channel(1);
        let router = Router::new()
            .route(HUB_PATH, get(upgrade))
            .route(&format!("{HUB_PATH}/negotiate"), post(negotiate))
            .with_state(observed);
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

        let endpoint =
            ClientEndpoint::new(&format!("http://{address}{HUB_PATH}"), "orders-application")
                .unwrap();
        let mut client = endpoint.connect().await.unwrap();
        let oversized = Envelope::encode(&OrderNotice {
            text: "x".repeat(MAX_CLIENT_INVOCATION_BYTES),
        })
        .unwrap();
        assert!(matches!(
            client.publish(&oversized).await,
            Err(ClientError::Envelope(Error::FrameTooLarge))
        ));
        let correlation = Uuid::new_v4();
        let envelope = Envelope::encode(&OrderNotice {
            text: "café \u{1e} ready".into(),
        })
        .unwrap()
        .correlated(correlation, Uuid::new_v4())
        .unwrap()
        .with_header("topic".into(), "untrusted-operation".into())
        .unwrap()
        .with_header("source".into(), "untrusted-source".into())
        .unwrap();
        let closure = {
            let publication = client.publish(&envelope);
            tokio::pin!(publication);
            let (event, release, closure) = tokio::select! {
                biased;
                result = &mut publication => panic!("published without hub completion: {result:?}"),
                seen = events.recv() => seen.unwrap(),
            };
            assert_eq!(event["id"], envelope.id().to_string());
            assert_eq!(event["type"], "order_notice");
            assert_eq!(event["source"], "orders-application");
            assert_eq!(event["specversion"], "1.0");
            assert_eq!(event["datacontenttype"], "application/json; charset=utf-8");
            assert_eq!(event["traceid"], correlation.to_string());
            assert_eq!(event["data"], json!({"text": "café \u{1e} ready"}));
            assert!(event.get("topic").is_none());
            release.send(()).unwrap();
            publication.await.unwrap();
            closure
        };
        client.close().await.unwrap();
        closure.await.unwrap();
        stop.send(()).unwrap();
        server.await.unwrap().unwrap();
        drop(TcpListener::bind(address).await.unwrap());
    })
    .await
    .unwrap();
}

#[cfg(feature = "transport-messaging")]
mod receive {
    use super::*;
    use chrono::{DateTime, Utc};
    use raddle::RuntimeBuilder;
    use raddle_messaging::{
        BusBuilder, LocalQueue, MessageContext, QueueError, QueueMode, QueueSettings, TrustedOrigin,
    };
    use tokio::sync::mpsc;

    const SENT_AT: &str = "2026-12-03T17:00:00Z";
    const CORRELATION: Uuid = Uuid::from_u128(0x7869);
    const INITIAL: Uuid = Uuid::from_u128(0x123);
    const INTERLEAVED: Uuid = Uuid::from_u128(0x234);
    const AFTER_COMPLETION: Uuid = Uuid::from_u128(0x345);

    type CompletionGate = (oneshot::Sender<()>, oneshot::Receiver<()>);

    async fn duplex_upgrade(
        Query(query): Query<UpgradeQuery>,
        State(gate): State<mpsc::Sender<CompletionGate>>,
        socket: WebSocketUpgrade,
    ) -> impl IntoResponse {
        assert_eq!(query.id, TOKEN);
        socket.on_upgrade(move |socket| serve_duplex(socket, gate))
    }

    fn publication(contract: &str, id: Uuid, body: &str) -> String {
        let event = json!({
            "specversion": "1.0",
            "id": id,
            "type": contract,
            "time": SENT_AT,
            "traceid": CORRELATION,
            "source": "claimed-source",
            "tenantid": "claimed-tenant",
            "topic": "claimed-route",
            "extra": "not projected",
            "datacontenttype": "application/json; charset=utf-8",
            "data": {"text": body},
        });
        let invocation = json!({
            "type": 1,
            "target": "ReceiveMessage",
            "arguments": [event.to_string()],
        });
        format!("{invocation}\x1e")
    }

    async fn serve_duplex(mut socket: WebSocket, gate: mpsc::Sender<CompletionGate>) {
        assert_eq!(
            text_record(&mut socket).await,
            json!({"protocol": "json", "version": 1})
        );
        let unregistered = publication("unregistered", Uuid::from_u128(1), "ignore");
        let initial = publication("order_notice", INITIAL, "first café \u{1e}");
        socket
            .send(Message::Text(
                format!("{{}}\x1e{unregistered}{initial}").into(),
            ))
            .await
            .unwrap();

        let invoke = text_record(&mut socket).await;
        assert_eq!(invoke["target"], "ReceiveMessage");
        assert_eq!(invoke["type"], 1);
        let invocation_id = invoke["invocationId"].as_str().unwrap();
        let event: Value = serde_json::from_str(invoke["arguments"][0].as_str().unwrap()).unwrap();
        assert_eq!(event["data"], json!({"text": "outbound report"}));
        let frame = publication("order_notice", INTERLEAVED, "while publishing");
        socket.send(Message::Text(frame.into())).await.unwrap();

        let (release, wait) = oneshot::channel();
        let (closed, closure) = oneshot::channel();
        gate.send((release, closure)).await.unwrap();
        wait.await.unwrap();
        let completion = json!({"type": 3, "invocationId": invocation_id});
        let trailing = publication("order_notice", AFTER_COMPLETION, "after completion");
        socket
            .send(Message::Text(format!("{completion}\x1e{trailing}").into()))
            .await
            .unwrap();
        assert!(matches!(socket.recv().await, Some(Ok(Message::Close(_)))));
        closed.send(()).unwrap();
    }

    fn assert_delivery(
        (message, context): (OrderNotice, MessageContext),
        id: Uuid,
        text: &str,
        origin: &TrustedOrigin,
    ) {
        assert_eq!(message.text, text);
        assert_eq!(context.origin(), origin);
        let envelope = context.envelope();
        assert_eq!(envelope.id(), id);
        assert_eq!(envelope.contract(), OrderNotice::NAME);
        assert_eq!(envelope.version(), OrderNotice::VERSION);
        assert_eq!(
            envelope.created_at(),
            SENT_AT.parse::<DateTime<Utc>>().unwrap()
        );
        assert_eq!(envelope.correlation_id(), Some(CORRELATION));
        assert!(envelope.headers().is_empty());
    }

    #[tokio::test]
    async fn registered_client_dispatches_hub_publications_separately_from_publish_completion() {
        timeout(Duration::from_secs(15), async {
            let (gate, mut completion_gate) = mpsc::channel(1);
            let router = Router::new()
                .route(HUB_PATH, get(duplex_upgrade))
                .route(&format!("{HUB_PATH}/negotiate"), post(negotiate))
                .with_state(gate);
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

            let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
            let (queue, _runner) = LocalQueue::new(QueueSettings {
                mode: QueueMode::Inline,
                capacity: 4,
                parallelism: 1,
            })
            .unwrap();
            let (observe, mut deliveries) = mpsc::channel(4);
            bus.local("hub-orders", queue).unwrap();
            bus.route::<OrderNotice>("hub-orders").unwrap();
            bus.handle("hub-orders", move |message: OrderNotice, context| {
                let observe = observe.clone();
                async move {
                    observe
                        .try_send((message, context))
                        .map_err(|_| QueueError::Handler)
                }
            })
            .unwrap();
            let origin = TrustedOrigin::authenticated("host-tenant", "configured-hub", None).unwrap();
            let endpoint =
                ClientEndpoint::new(&format!("http://{address}{HUB_PATH}"), "orders-application")
                    .unwrap();
            let mut client = endpoint
                .connect_with_ingress::<OrderNotice>(bus.build(), origin.clone())
                .await
                .unwrap();
            client.receive().await.unwrap();
            assert_delivery(deliveries.recv().await.unwrap(), INITIAL, "first café \u{1e}", &origin);

            let outbound = Envelope::encode(&OrderNotice {
                text: "outbound report".into(),
            })
            .unwrap();
            let closure = {
                let publication = client.publish(&outbound);
                tokio::pin!(publication);
                let delivery = tokio::select! {
                    biased;
                    result = &mut publication => panic!("completed without hub completion: {result:?}"),
                    seen = deliveries.recv() => seen.unwrap(),
                };
                assert_delivery(delivery, INTERLEAVED, "while publishing", &origin);
                let (complete, closure) = completion_gate.recv().await.unwrap();
                complete.send(()).unwrap();
                publication.await.unwrap();
                closure
            };

            client.receive().await.unwrap();
            assert_delivery(deliveries.recv().await.unwrap(), AFTER_COMPLETION, "after completion", &origin);
            assert!(deliveries.try_recv().is_err());
            stop.send(()).unwrap();
            let (client_closed, peer_closed, joined) = tokio::join!(client.close(), closure, server);
            client_closed.unwrap();
            peer_closed.unwrap();
            joined.unwrap().unwrap();
            drop(TcpListener::bind(address).await.unwrap());
        })
        .await
        .unwrap();
    }
}
