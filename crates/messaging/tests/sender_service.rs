//! The socket peer is configured independently of the diagnostic service label.
#![allow(clippy::unwrap_used)]

use std::{collections::BTreeMap, net::Ipv4Addr, sync::Arc};

use raddle::{
    RuntimeBuilder,
    transport::{Transport, TransportError},
    wire::{Envelope, WireMessage},
};
use raddle_messaging::{
    BusBuilder, LocalQueue, MessageContext, ObservedOperation, QueueError, QueueMode,
    QueueSettings, ReceivingEndpoint, TrustedOrigin,
};
use raddle_tcp::{Consumer, Delivery, Endpoint, Limits, Peer, Publisher, Receiver};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const RPC: [&str; 3] = [
    "raddle-reply-to",
    "raddle-request-token",
    "raddle-reply-mode",
];
const RESPONSE: [&str; 2] = ["raddle-response-to", "raddle-required-response"];

#[test]
fn custom_allowlist_does_not_transfer_response_authority() {
    let mut parent = Envelope::encode(&Begin).unwrap();
    let names = RPC
        .into_iter()
        .chain(RESPONSE)
        .chain(["trace"])
        .map(str::to_owned)
        .collect::<std::collections::BTreeSet<_>>();
    for name in &names {
        parent = parent.with_header(name.clone(), "original".into()).unwrap();
    }
    let ctx = MessageContext::new(
        TrustedOrigin::authenticated("tenant", "caller", None).unwrap(),
        parent,
        chrono::Utc::now(),
    );
    let child = ctx
        .outgoing(Envelope::encode(&Executed(1)).unwrap(), &names)
        .unwrap();
    assert_eq!(
        child.headers(),
        &BTreeMap::from([("trace".into(), "original".into())])
    );
    assert_eq!(ctx.envelope().headers().len(), names.len());
}

#[derive(Serialize, Deserialize)]
struct Begin;
impl WireMessage for Begin {
    const NAME: &'static str = "test.begin-conversation";
    const VERSION: u32 = 1;
}

#[derive(Serialize, Deserialize)]
struct Executed(u8);
impl WireMessage for Executed {
    const NAME: &'static str = "test.executed";
    const VERSION: u32 = 1;
}

struct Ingress(ReceivingEndpoint);

#[tokio::test]
async fn grouped_fanout_checks_the_final_sender_label_before_any_delivery() {
    use raddle::grouping::{DispatchOptions, GroupId};
    use raddle::wire::EnvelopeLimits;
    use raddle_messaging::BusError;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Limited {
        max_headers: usize,
        checked: mpsc::UnboundedSender<Envelope>,
        sent: mpsc::UnboundedSender<Envelope>,
    }
    impl Limited {
        fn validate(&self, envelope: &Envelope) -> Result<(), TransportError> {
            envelope
                .validate(EnvelopeLimits {
                    max_headers: self.max_headers,
                    ..Default::default()
                })
                .map_err(|_| TransportError::Rejected)
        }
    }
    impl Transport for Limited {
        fn preflight_dispatch(&self, _: &str, envelope: &Envelope) -> Result<(), TransportError> {
            self.checked.send(envelope.clone()).unwrap();
            self.validate(envelope)
        }
        async fn publish(&self, _: &str, envelope: &Envelope) -> Result<(), TransportError> {
            self.sent.send(envelope.clone()).unwrap();
            self.validate(envelope)
        }
    }

    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.sender_service("orders").unwrap();
    let mut records = Vec::new();
    for (name, max_headers) in [("capable", 2), ("limited", 1)] {
        let (checked, checks) = mpsc::unbounded_channel();
        let (sent, sends) = mpsc::unbounded_channel();
        builder
            .remote(
                name,
                Limited {
                    max_headers,
                    checked,
                    sent,
                },
            )
            .unwrap();
        builder.route::<Executed>(name).unwrap();
        records.push((checks, sends));
    }
    let calls = Arc::new(AtomicUsize::new(0));
    builder
        .subscriber_header_rule("limited", {
            let calls = calls.clone();
            move |_| {
                Ok(if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    BTreeMap::from([("trace".into(), Some("first".into()))])
                } else {
                    BTreeMap::new()
                })
            }
        })
        .unwrap();
    let (local, _runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap();
    builder.local("local", local).unwrap();
    builder
        .handle("local", |_: Executed, ctx| async move {
            assert_eq!(ctx.origin().tenant(), "tenant");
            assert_eq!(ctx.sender_service(), None);
            Ok(())
        })
        .unwrap();
    let bus = builder.build();
    let origin = || TrustedOrigin::authenticated("tenant", "caller", None).unwrap();
    let options = || DispatchOptions {
        group: Some(GroupId::new("group")),
        partition_key: None,
    };
    assert!(matches!(
        bus.publish_with_options(&Executed(1), origin(), options())
            .await,
        Err(BusError::Invalid(
            "native dispatch unsupported by destination"
        ))
    ));
    for (checks, sends) in &mut records {
        let checked = checks.try_recv().unwrap();
        assert_eq!(checked.headers()["raddle-sender-service"], "orders");
        assert!(sends.try_recv().is_err());
    }
    bus.publish_with_options(&Executed(2), origin(), options())
        .await
        .unwrap();
    for (checks, sends) in &mut records {
        let checked = checks.try_recv().unwrap();
        let sent = sends.try_recv().unwrap();
        assert_eq!(checked.to_vec().unwrap(), sent.to_vec().unwrap());
        assert!(sent.dispatch().unwrap().is_resolved());
        assert_eq!(sent.headers()["raddle-sender-service"], "orders");
        assert!(checks.try_recv().is_err());
        assert!(sends.try_recv().is_err());
    }
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    bus.send_to("limited", &Executed(3), origin())
        .await
        .unwrap();
    let (checks, sends) = &mut records[1];
    assert!(checks.try_recv().is_err());
    let direct = sends.try_recv().unwrap();
    assert_eq!(direct.headers()["raddle-sender-service"], "orders");
    assert!(direct.dispatch().is_none());
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    bus.send_to("local", &Executed(4), origin()).await.unwrap();
}

struct Capture(mpsc::UnboundedSender<Envelope>);

#[tokio::test]
async fn ordinary_label_overflow_still_delivers_to_the_local_sibling_once() {
    use raddle::wire::{EnvelopeLimits, WireError};
    use raddle_messaging::BusError;

    let (remote, mut sent) = mpsc::unbounded_channel();
    let (local, mut handled) = mpsc::unbounded_channel();
    let (queue, _runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.sender_service("orders").unwrap();
    builder.remote("full", Capture(remote)).unwrap();
    builder
        .subscriber_header_rule("full", |_| {
            Ok((0..EnvelopeLimits::default().max_headers)
                .map(|i| (format!("h-{i}"), Some("value".into())))
                .collect())
        })
        .unwrap();
    builder.local("local", queue).unwrap();
    builder
        .handle("local", move |Executed(value), ctx| {
            assert_eq!(ctx.origin().tenant(), "tenant");
            assert!(ctx.envelope().headers().is_empty());
            local.send(value).unwrap();
            async { Ok(()) }
        })
        .unwrap();
    builder.route::<Executed>("full").unwrap();
    builder.route::<Executed>("local").unwrap();
    let bus = builder.build();
    let origin = TrustedOrigin::authenticated("tenant", "caller", None).unwrap();
    assert!(matches!(
        bus.publish(&Executed(9), origin).await,
        Err(BusError::Wire(WireError::Invalid("too many headers")))
    ));
    assert_eq!(handled.try_recv().unwrap(), 9);
    assert!(handled.try_recv().is_err());
    assert!(sent.try_recv().is_err());
}

impl Transport for Capture {
    async fn publish(&self, _: &str, envelope: &Envelope) -> Result<(), TransportError> {
        self.0
            .send(envelope.clone())
            .map_err(|_| TransportError::Transient)
    }
}

#[tokio::test]
async fn contextual_children_keep_the_conversation_but_use_the_current_service() {
    let (sent, mut received) = mpsc::unbounded_channel();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.sender_service("orders").unwrap();
    assert!(builder.sender_service("  ").is_err());
    builder.remote("events", Capture(sent)).unwrap();
    builder.route::<Executed>("events").unwrap();
    builder.propagate_header("trace").unwrap();
    builder.propagate_header("raddle-request-token").unwrap();
    let bus = builder.build();
    let conversation = Uuid::new_v4();
    let parent = Envelope::encode(&Begin)
        .unwrap()
        .correlated(conversation, Uuid::new_v4())
        .unwrap()
        .with_header("trace".into(), "kept".into())
        .unwrap()
        .with_header("raddle-request-token".into(), "private".into())
        .unwrap()
        .with_header("raddle-sender-service".into(), "other".into())
        .unwrap();
    let origin = TrustedOrigin::authenticated("tenant", "caller", None).unwrap();
    let parent = MessageContext::new(origin.clone(), parent, chrono::Utc::now());
    bus.send_from(&parent, &Executed(1)).await.unwrap();
    bus.publish_from(&parent, &Executed(2)).await.unwrap();
    let mut ids = std::collections::BTreeSet::from([parent.envelope().id()]);
    for value in [1, 2] {
        let child = received.try_recv().unwrap();
        assert!(ids.insert(child.id()));
        assert_eq!(child.decode::<Executed>().unwrap().0, value);
        assert_eq!(child.correlation_id(), Some(conversation));
        assert_eq!(child.causation_id(), Some(parent.envelope().id()));
        assert_eq!(child.headers()["trace"], "kept");
        assert!(!child.headers().contains_key("raddle-request-token"));
        let context = MessageContext::new(origin.clone(), child, chrono::Utc::now());
        assert_eq!(context.sender_service(), Some("orders"));
    }
    assert_eq!(parent.sender_service(), Some("other"));
    assert!(bus.send_from(&parent, &Begin).await.is_err());
    bus.publish_from(&parent, &Begin).await.unwrap();
    assert!(received.try_recv().is_err());
}

impl Consumer for Ingress {
    async fn accept(&self, _: Peer, envelope: Envelope) -> Delivery {
        match self.0.dispatch(envelope).await {
            Ok(()) => Delivery::Accepted,
            Err(_) => Delivery::Retry,
        }
    }
}

#[tokio::test]
async fn sender_service_and_contextual_send_and_publish_reach_registered_tcp_handler() {
    let settings = QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    };
    let (inbox, _receiver) = LocalQueue::new(settings).unwrap();
    let (received, mut receipts) = mpsc::unbounded_channel();
    let mut receiver = BusBuilder::new(RuntimeBuilder::default().build());
    receiver.local("inbox", inbox.clone()).unwrap();
    receiver
        .handle("inbox", move |event: Executed, ctx: MessageContext| {
            let received = received.clone();
            async move {
                received
                    .send((event.0, ctx))
                    .map_err(|_| QueueError::Handler)
            }
        })
        .unwrap();
    let ingress = receiver
        .build()
        .receiving_endpoint(
            "inbox",
            TrustedOrigin::authenticated("tenant", "configured-peer", None).unwrap(),
        )
        .unwrap();
    ingress.require_inline_handler::<Executed>().unwrap();
    let listener = Receiver::bind((Ipv4Addr::LOCALHOST, 0).into(), Limits::default())
        .await
        .unwrap();
    let address = listener.local_addr().unwrap();
    let stop = CancellationToken::new();
    let task = tokio::spawn(listener.run(Arc::new(Ingress(ingress)), stop.clone()));

    let service = format!("orders-{}", Uuid::new_v4());
    let mut sender = BusBuilder::new(RuntimeBuilder::default().build());
    sender.sender_service(&service).unwrap();
    for name in RPC.into_iter().chain(["trace"]) {
        sender.propagate_header(name).unwrap();
    }
    let publisher = Publisher::try_new(
        BTreeMap::from([(
            "peer".into(),
            Endpoint::try_new(address.ip().to_string(), address.port()).unwrap(),
        )]),
        Limits::default(),
    )
    .unwrap();
    sender.remote("peer", publisher).unwrap();
    sender.route::<Executed>("peer").unwrap();
    let (tap, mut sent) = mpsc::unbounded_channel();
    sender
        .wire_tap("peer", move |record| {
            let _ = tap.send(record);
        })
        .unwrap();
    let (start, _sender) = LocalQueue::new(settings).unwrap();
    sender.local("start", start).unwrap();
    sender.route::<Begin>("start").unwrap();
    let (started, mut roots) = mpsc::unbounded_channel();
    sender
        .handle("start", move |_: Begin, ctx: MessageContext| {
            let started = started.clone();
            async move {
                for name in RPC {
                    assert_eq!(ctx.envelope().headers()[name], "original");
                }
                started
                    .send((ctx.envelope().id(), ctx.correlation_id()))
                    .map_err(|_| QueueError::Handler)?;
                let bus = ctx.bus().unwrap();
                bus.send_from(&ctx, &Executed(1))
                    .await
                    .map_err(|_| QueueError::Handler)?;
                bus.publish_from(&ctx, &Executed(2))
                    .await
                    .map_err(|_| QueueError::Handler)
            }
        })
        .unwrap();
    let sender = sender.build();
    let origin = TrustedOrigin::authenticated("tenant", "initiator", None).unwrap();
    sender
        .send_to("peer", &Executed(0), origin.clone())
        .await
        .unwrap();
    let root = Uuid::new_v4();
    let mut begin = Envelope::encode(&Begin)
        .unwrap()
        .correlated(root, Uuid::new_v4())
        .unwrap();
    for name in RPC.into_iter().chain(["trace"]) {
        begin = begin.with_header(name.into(), "original".into()).unwrap();
    }
    sender
        .dispatch(
            MessageContext::new(origin.clone(), begin, chrono::Utc::now()),
            true,
        )
        .await
        .unwrap();
    sender.publish(&Executed(3), origin).await.unwrap();
    let (parent, conversation) = roots.try_recv().unwrap();
    assert_eq!(conversation, root);
    assert_ne!(parent, conversation);
    let mut ids = std::collections::BTreeSet::from([parent]);
    for expected in 0..4 {
        let original = sent.try_recv().unwrap();
        let (value, ctx) = receipts.try_recv().unwrap();
        assert!(original.succeeded && original.operation == ObservedOperation::Publish);
        assert_eq!(value, expected);
        assert_eq!(ctx.envelope().id(), original.message_id);
        assert!(ids.insert(original.message_id));
        assert_eq!(ctx.sender_service(), Some(service.as_str()));
        assert_eq!(ctx.origin().source(), "configured-peer");
        if matches!(value, 1 | 2) {
            assert_eq!(ctx.envelope().headers()["trace"], "original");
            assert!(
                RPC.into_iter()
                    .chain(RESPONSE)
                    .all(|key| !ctx.envelope().headers().contains_key(key))
            );
            assert_eq!(ctx.envelope().correlation_id(), Some(conversation));
            assert_eq!(ctx.envelope().causation_id(), Some(parent));
        } else {
            assert_eq!(ctx.correlation_id(), original.message_id);
            assert_eq!(ctx.envelope().causation_id(), None);
        }
    }
    assert_eq!(inbox.snapshot().completed, 4);
    assert!(sent.try_recv().is_err() && receipts.try_recv().is_err());
    stop.cancel();
    task.await.unwrap().unwrap();
}
