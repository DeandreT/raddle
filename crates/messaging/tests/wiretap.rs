//! Per-endpoint outcomes through a socket publisher and registered receiver handler.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::transport::TransportError;
use raddle::wire::{Envelope, WireMessage};
use raddle_messaging::{
    BusBuilder, BusError, EndpointObservation, LocalQueue, MessageBus, MessageContext,
    ObservedOperation, QueueError, QueueMode, QueueSettings, TrustedOrigin,
};
use raddle_tcp::{Consumer, Delivery, Endpoint, Limits, Peer, Publisher, Receiver};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

#[derive(Deserialize, Serialize)]
struct Notice(String);

impl WireMessage for Notice {
    const NAME: &'static str = "test.notice";
    const VERSION: u32 = 1;
}

struct Inbox(MessageBus);

fn origin() -> TrustedOrigin {
    TrustedOrigin::authenticated("fixture-tenant-secret", "fixture-source-secret", None).unwrap()
}

impl Consumer for Inbox {
    async fn accept(&self, _: Peer, envelope: Envelope) -> Delivery {
        match self
            .0
            .dispatch(MessageContext::new(origin(), envelope, Utc::now()), true)
            .await
        {
            Ok(()) => Delivery::Accepted,
            Err(_) => Delivery::Retry,
        }
    }
}

#[tokio::test]
async fn socket_outcomes_report_to_their_own_taps_and_never_include_payloads() {
    let receiver_log = Arc::new(Mutex::new(Vec::<EndpointObservation>::new()));
    let sender_log = Arc::new(Mutex::new(Vec::<EndpointObservation>::new()));
    let (local, _) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap();
    let mut inbox = BusBuilder::new(RuntimeBuilder::default().build());
    inbox.local("local", local.clone()).unwrap();
    inbox.local("untapped", local).unwrap();
    inbox.route::<Notice>("local").unwrap();
    inbox
        .handle("local", |notice: Notice, _| async move {
            if notice.0 == "fixture-body-failure" {
                Err(QueueError::Handler)
            } else {
                Ok(())
            }
        })
        .unwrap();
    inbox
        .handle("untapped", |_: Notice, _| async { Ok(()) })
        .unwrap();
    let log = receiver_log.clone();
    assert!(inbox.wire_tap("unknown", |_| {}).is_err());
    inbox
        .wire_tap("local", move |outcome| {
            let succeeded = outcome.succeeded;
            log.lock().unwrap().push(outcome);
            assert!(!succeeded, "fixture intentional tap panic");
        })
        .unwrap();
    assert!(inbox.wire_tap("local", |_| {}).is_err());
    let inbox = inbox.build();
    inbox
        .send_to("untapped", &Notice("fixture-untapped".into()), origin())
        .await
        .unwrap();
    assert!(receiver_log.lock().unwrap().is_empty());

    let listener = Receiver::bind("127.0.0.1:0".parse().unwrap(), Limits::default())
        .await
        .unwrap();
    let address = listener.local_addr().unwrap();
    let endpoint = Endpoint::try_new(address.ip().to_string(), address.port()).unwrap();
    let publisher = Publisher::try_new(
        BTreeMap::from([("remote".into(), endpoint)]),
        Limits::default(),
    )
    .unwrap();
    let stop = CancellationToken::new();
    let task = tokio::spawn(listener.run(Arc::new(Inbox(inbox)), stop.clone()));
    let mut sender = BusBuilder::new(RuntimeBuilder::default().build());
    sender.remote("remote", publisher).unwrap();
    sender.route::<Notice>("remote").unwrap();
    let log = sender_log.clone();
    sender
        .wire_tap("remote", move |event| log.lock().unwrap().push(event))
        .unwrap();
    let sender = sender.build();
    for (body, success) in [
        ("fixture-body-success", true),
        ("fixture-body-failure", false),
    ] {
        let envelope = Envelope::encode(&Notice(body.into()))
            .unwrap()
            .with_header("x-fixture-secret".into(), "fixture-header-value".into())
            .unwrap();
        let id = envelope.id();
        let result = sender
            .dispatch(MessageContext::new(origin(), envelope, Utc::now()), true)
            .await;
        if success {
            result.unwrap();
        } else {
            assert!(matches!(
                result,
                Err(BusError::Transport(TransportError::Transient))
            ));
        }
        for (log, alias, operation) in [
            (&sender_log, "remote", ObservedOperation::Publish),
            (&receiver_log, "local", ObservedOperation::Handle),
        ] {
            let log = log.lock().unwrap();
            let event = log.last().unwrap();
            assert_eq!(
                (event.endpoint.as_str(), event.operation),
                (alias, operation)
            );
            assert_eq!(
                (event.message_id, event.version, event.succeeded),
                (id, 1, success)
            );
            assert_eq!(event.contract, Notice::NAME);
            let debug = format!("{event:?}");
            for secret in [
                body,
                "fixture-header-value",
                "fixture-tenant-secret",
                "fixture-source-secret",
            ] {
                assert!(!debug.contains(secret));
            }
        }
    }
    assert_eq!(sender_log.lock().unwrap().len(), 2);
    assert_eq!(receiver_log.lock().unwrap().len(), 2);
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}
