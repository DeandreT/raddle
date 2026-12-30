use super::{Order, bounds, core, route, source};
use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::wire::Envelope;
use raddle_messaging::{
    BusBuilder, BusError, LocalQueue, MessageContext, QueueError, QueueMode, QueueRunner,
    QueueSettings, TrustedOrigin,
};
use std::time::Duration;
use tokio::sync::mpsc;

const INLINE: QueueSettings = QueueSettings {
    mode: QueueMode::Inline,
    capacity: 1,
    parallelism: 1,
};

type Observation = (u32, Vec<u8>);

fn recorder(builder: &mut BusBuilder) -> (QueueRunner, mpsc::Receiver<Observation>) {
    let (queue, runner) = LocalQueue::new(INLINE).unwrap();
    let (tx, rx) = mpsc::channel(3);
    builder.local("record", queue).unwrap();
    builder.route::<Order>("record").unwrap();
    builder
        .handle::<Order, _, _>("record", move |order, context| {
            let tx = tx.clone();
            async move {
                tx.try_send((order.0, context.envelope().to_vec().unwrap()))
                    .unwrap();
                Ok(())
            }
        })
        .unwrap();
    (runner, rx)
}

#[tokio::test]
#[ignore = "requires disposable real Core NATS fixture"]
async fn dynamic_core_fanout_preserves_local_work_across_a_rejected_subject() {
    let prefix = format!("orders.{}", uuid::Uuid::new_v4().simple());
    let routes = || vec![route("unused", &format!("{prefix}.default"))];
    let sender = core(routes()).await;
    let peer = core(routes()).await;
    let mut live = peer
        .subscribe(&format!("{prefix}.>"), None, source())
        .await
        .unwrap();

    // Order SUB and the probe on one connection, then observe delivery before
    // publishing business messages from the independent sender.
    let ready = format!("{prefix}.ready");
    let probe = Envelope::encode(&Order(u32::MAX)).unwrap();
    peer.send_subject(&ready, &probe).await.unwrap();
    let observed = live.receive(Duration::from_secs(3)).await.unwrap().unwrap();
    assert_eq!(observed.subject(), ready);
    assert_eq!(observed.decode().unwrap().id(), probe.id());

    let mut receiver = BusBuilder::new(RuntimeBuilder::default().build());
    let (_peer_runner, mut remote) = recorder(&mut receiver);
    let receiver = receiver.build();
    let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
    let (_local_runner, mut local) = recorder(&mut bus);
    let (queue, _forward_runner) = LocalQueue::new(INLINE).unwrap();
    bus.local("forward", queue).unwrap();
    bus.route::<Order>("forward").unwrap();
    // Core flush is volatile. The application owns this forwarding handler.
    let wire = sender.clone();
    let base = prefix.clone();
    let (failure, mut rejected) = mpsc::channel(1);
    bus.handle::<Order, _, _>("forward", move |order, context| {
        let wire = wire.clone();
        let failure = failure.clone();
        let subject = match order.0 {
            0 => format!("{base}.*"),
            key => format!("{base}.{key}"),
        };
        async move {
            wire.send_subject(&subject, context.envelope())
                .await
                .map_err(|error| {
                    failure.try_send(error).unwrap();
                    QueueError::Handler
                })
        }
    })
    .unwrap();
    let bus = bus.build();
    let origin = TrustedOrigin::authenticated("trusted", "orders", None).unwrap();
    for key in [4, 0, 7] {
        let outcome = bus.publish(&Order(key), origin.clone()).await;
        let recorded = local.try_recv().unwrap();
        assert_eq!(recorded.0, key);
        if key == 0 {
            assert!(matches!(outcome, Err(BusError::Queue(QueueError::Handler))));
            assert!(matches!(
                rejected.try_recv(),
                Ok(raddle_nats::Error::Invalid(_))
            ));
            continue;
        }
        outcome.unwrap();
        let message = live.receive(Duration::from_secs(3)).await.unwrap().unwrap();
        assert_eq!(message.subject(), format!("{prefix}.{key}"));
        let envelope = message
            .decode_with(|payload| {
                assert_eq!(payload, recorded.1.as_slice());
                Envelope::from_slice(payload, bounds().envelope)
            })
            .unwrap();
        let src = message.source();
        let inbound = TrustedOrigin::authenticated(&src.tenant, &src.endpoint, None).unwrap();
        receiver
            .dispatch(MessageContext::new(inbound, envelope, Utc::now()), true)
            .await
            .unwrap();
        assert_eq!(remote.try_recv().unwrap(), recorded);
    }
    assert!(local.is_empty() && remote.is_empty());
    assert!(
        live.receive(Duration::from_millis(250))
            .await
            .unwrap()
            .is_none()
    );
    drop(live);
    drop(bus);
    peer.close().await.unwrap();
    sender.close().await.unwrap();
}
