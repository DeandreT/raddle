//! Public bus routing with deterministic in-process test transports.
#![cfg(feature = "scripted-requests")]
#![allow(clippy::unwrap_used)]

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use raddle::wire::{Envelope, WireMessage};
use raddle::{Request, RuntimeBuilder};
use raddle_host::Host;
use raddle_messaging::{
    BusBuilder, BusError, InvokeError, LocalQueue, MessageBus, MessageContext, QueueMode,
    QueueSettings, TrustedOrigin,
};
use raddle_testkit::{ExpectedReply, ScriptedRequests, ScriptedTransport, SendOutcome};
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
struct Query<const VERSION: u32>(u32);

impl<const VERSION: u32> WireMessage for Query<VERSION> {
    const NAME: &'static str = "test.query";
    const VERSION: u32 = VERSION;
}

impl<const VERSION: u32> Request for Query<VERSION> {
    type Reply = Answer;
    type Error = Infallible;
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Answer(u32);

impl WireMessage for Answer {
    const NAME: &'static str = "test.answer";
    const VERSION: u32 = 1;
}

fn configured(requests: &ScriptedRequests, transport: &ScriptedTransport) -> MessageBus {
    let mut runtime = RuntimeBuilder::default();
    runtime
        .handle(|_: Query<3>| async { Ok(Answer(5)) })
        .unwrap();
    let mut builder = BusBuilder::new(runtime.build());
    builder.remote("orders", transport.clone()).unwrap();
    builder.remote("audit", transport.clone()).unwrap();
    builder.route::<Query<1>>("orders").unwrap();
    builder.route::<Query<2>>("orders").unwrap();
    builder.route::<Answer>("orders").unwrap();
    builder.route::<Answer>("audit").unwrap();
    builder.remote_invoker(Arc::new(requests.clone()), true);
    builder.build()
}

#[tokio::test]
async fn local_invoke_remote_script_and_broadcast_remain_independent() {
    let first = ScriptedRequests::new([
        ExpectedReply::new::<Query<1>>("orders", &Answer(11)).unwrap(),
        ExpectedReply::new::<Query<1>>("orders", &Answer(12)).unwrap(),
    ])
    .unwrap();
    let second =
        ScriptedRequests::new([ExpectedReply::new::<Query<1>>("orders", &Answer(21)).unwrap()])
            .unwrap();
    let transport = ScriptedTransport::new([SendOutcome::Accept, SendOutcome::Accept]).unwrap();
    let app = configured(&first, &transport);
    let sibling = configured(&second, &transport);
    let origin = TrustedOrigin::authenticated("test", "caller", None).unwrap();

    assert_eq!(
        app.invoke(Query::<3>(1), origin.clone()).await.unwrap(),
        Answer(5)
    );
    assert!(matches!(
        app.invoke(Query::<2>(1), origin.clone()).await,
        Err(InvokeError::Bus(BusError::Invalid(
            "request does not match the next scripted reply"
        )))
    ));
    assert!(first.receipts().unwrap().is_empty());

    let request = Envelope::encode(&Query::<1>(1)).unwrap();
    let original = request.id();
    let context = MessageContext::new(origin.clone(), request, Utc::now());
    assert_eq!(
        app.invoke_context(Query::<1>(1), context, Default::default())
            .await
            .unwrap(),
        Answer(11)
    );
    assert_eq!(
        sibling.invoke(Query::<1>(1), origin.clone()).await.unwrap(),
        Answer(21)
    );
    assert_eq!(
        app.invoke(Query::<1>(2), origin.clone()).await.unwrap(),
        Answer(12)
    );
    assert!(matches!(
        app.invoke(Query::<1>(3), origin.clone()).await,
        Err(InvokeError::Bus(BusError::Invalid(
            "scripted request has no reply remaining"
        )))
    ));
    let receipts = first.receipts().unwrap();
    assert_eq!(receipts.len(), 2);
    assert_eq!(receipts[0].message_id, original);
    assert_eq!(receipts[0].destination, "orders");
    assert_eq!(second.receipts().unwrap().len(), 1);
    assert!(transport.receipts().unwrap().is_empty());

    app.publish(&Answer(30), origin).await.unwrap();
    let sent = transport.receipts().unwrap();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0].message_id, sent[1].message_id);
    assert_eq!(
        sent.iter()
            .map(|item| item.destination.as_str())
            .collect::<std::collections::BTreeSet<_>>(),
        ["audit", "orders"].into_iter().collect()
    );
}

#[tokio::test]
async fn hosted_handler_request_and_fanout_are_recorded_with_original_correlation() {
    let script =
        ScriptedRequests::new([ExpectedReply::new::<Query<1>>("orders", &Answer(19)).unwrap()])
            .unwrap();
    let transport = ScriptedTransport::new([SendOutcome::Accept, SendOutcome::Accept]).unwrap();
    let (queue, runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap();
    let mut host = Host::new(Duration::from_secs(5)).unwrap();
    runner.attach(&mut host, "work").unwrap();
    let stop = host.handle();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.local("work", queue).unwrap();
    builder.remote("orders", transport.clone()).unwrap();
    builder.remote("audit", transport.clone()).unwrap();
    builder.remote_invoker(Arc::new(script.clone()), true);
    builder.route::<Query<3>>("work").unwrap();
    builder.route::<Query<1>>("orders").unwrap();
    builder.route::<Answer>("orders").unwrap();
    builder.route::<Answer>("audit").unwrap();
    let (complete, mut completed) = tokio::sync::mpsc::channel(1);
    builder
        .handle("work", move |_: Query<3>, context| {
            let complete = complete.clone();
            async move {
                let bus = context.bus().unwrap();
                let query = Query::<1>(7);
                let request = context
                    .outgoing(Envelope::encode(&query).unwrap(), &Default::default())
                    .unwrap();
                let request = MessageContext::new(context.origin().clone(), request, context.now());
                let reply = bus
                    .invoke_context(query, request, Default::default())
                    .await
                    .unwrap();
                assert_eq!(reply, Answer(19));
                let publication = context
                    .outgoing(Envelope::encode(&reply).unwrap(), &Default::default())
                    .unwrap();
                bus.dispatch(
                    MessageContext::new(context.origin().clone(), publication, context.now()),
                    false,
                )
                .await
                .unwrap();
                complete.send(()).await.unwrap();
                Ok(())
            }
        })
        .unwrap();
    let bus = builder.build();
    let root = Envelope::encode(&Query::<3>(1)).unwrap();
    let id = root.id();
    let origin = TrustedOrigin::authenticated("test", "caller", None).unwrap();
    bus.dispatch(MessageContext::new(origin, root, Utc::now()), true)
        .await
        .unwrap();
    assert!(script.observations().unwrap().is_empty());
    assert!(transport.observations().unwrap().is_empty());

    let host_task = tokio::spawn(host.run());
    assert_eq!(completed.recv().await, Some(()));
    stop.shutdown();
    host_task.await.unwrap().unwrap();

    let requested = script.observations().unwrap();
    let sent = transport.observations().unwrap();
    assert_eq!(requested.len(), 1);
    assert_eq!(requested[0].receipt.destination, "orders");
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0].receipt.message_id, sent[1].receipt.message_id);
    assert_ne!(sent[0].receipt.message_id, requested[0].receipt.message_id);
    assert_eq!(
        sent.iter()
            .map(|item| item.receipt.destination.as_str())
            .collect::<std::collections::BTreeSet<_>>(),
        ["audit", "orders"].into_iter().collect()
    );
    for observation in requested.iter().chain(&sent) {
        assert_eq!(observation.correlation_id, Some(id));
        assert_eq!(observation.causation_id, Some(id));
    }
}
