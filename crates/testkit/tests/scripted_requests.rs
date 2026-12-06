//! Public bus routing with deterministic in-process test transports.
#![cfg(feature = "scripted-requests")]
#![allow(clippy::unwrap_used)]

use std::convert::Infallible;
use std::sync::Arc;

use chrono::Utc;
use raddle::wire::{Envelope, WireMessage};
use raddle::{Request, RuntimeBuilder};
use raddle_messaging::{
    BusBuilder, BusError, InvokeError, MessageBus, MessageContext, TrustedOrigin,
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
