use super::{Order, consumer, core, route, source};
use chrono::{DateTime, TimeDelta, Utc};
use futures_util::TryStreamExt;
use raddle::RuntimeBuilder;
use raddle::wire::{Envelope, WireMessage};
use raddle_messaging::{
    BusBuilder, LocalQueue, MessageContext, QueueMode, QueueSettings, TrustedOrigin,
};
use raddle_nats::{JetStream, Provision, ScheduleResult, StreamConfig};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use tokio::sync::mpsc;
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
struct ScheduleOrder {
    id: Uuid,
    value: u32,
    due: DateTime<Utc>,
}

impl WireMessage for ScheduleOrder {
    const NAME: &'static str = "test.schedule-order";
    const VERSION: u32 = 1;
}

#[tokio::test]
#[ignore = "requires disposable scheduling-capable JetStream via RADDLE_NATS_URL"]
async fn registered_handlers_keep_two_native_dates_on_one_subject() {
    tokio::time::timeout(Duration::from_secs(35), qualify())
        .await
        .unwrap();
}

async fn qualify() {
    let name = format!("dates_{}", Uuid::new_v4().simple());
    let target = format!("{name}.orders");
    let client = core(vec![route("orders", &target)]).await;
    let jet = JetStream::new(client.clone(), None)
        .unwrap()
        .with_dedup_scope(source())
        .unwrap();
    jet.provision_stream(
        StreamConfig {
            name: name.clone(),
            subjects: vec![format!("{name}.>")],
            allow_message_schedules: true,
            ..Default::default()
        },
        Provision::Create,
    )
    .await
    .unwrap();
    let mut receiver = jet
        .receiver(
            &name,
            consumer("business", &target),
            Provision::Create,
            source(),
            Duration::from_secs(15),
        )
        .await
        .unwrap();
    let peer = async_nats::connect(std::env::var("RADDLE_NATS_URL").unwrap())
        .await
        .unwrap();
    let stream = async_nats::jetstream::new(peer)
        .get_stream(&name)
        .await
        .unwrap();

    let (queue, _runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.local("inline", queue).unwrap();
    builder.route::<ScheduleOrder>("inline").unwrap();
    builder.route::<Order>("inline").unwrap();
    builder
        .handle::<ScheduleOrder, _, _>("inline", move |command, _| {
            let jet = jet.clone();
            let name = name.clone();
            async move {
                let order =
                    Envelope::with_identity(command.id, Utc::now(), &Order(command.value)).unwrap();
                let ScheduleResult::Native(receipt) = jet
                    .schedule(&name, "orders", &order, command.due)
                    .await
                    .unwrap()
                else {
                    panic!("expected native JetStream scheduling")
                };
                assert_eq!(receipt.stream, name);
                assert!(!receipt.duplicate);
                Ok(())
            }
        })
        .unwrap();
    let (record, mut results) = mpsc::channel(3);
    builder
        .handle::<Order, _, _>("inline", move |order, context| {
            let record = record.clone();
            async move {
                record
                    .try_send((context.envelope().id(), order.0, Utc::now()))
                    .unwrap();
                Ok(())
            }
        })
        .unwrap();
    let bus = builder.build();
    let origin = TrustedOrigin::authenticated("trusted", "sender", None).unwrap();
    let now = Utc::now();
    let orders = [
        ScheduleOrder {
            id: Uuid::new_v4(),
            value: 17,
            due: now + TimeDelta::seconds(4),
        },
        ScheduleOrder {
            id: Uuid::new_v4(),
            value: 29,
            due: now + TimeDelta::seconds(10),
        },
    ];
    assert_ne!(orders[0].id, orders[1].id);
    for order in &orders {
        bus.send(order, origin.clone()).await.unwrap();
    }

    // Limits retention keeps the target publications after ACK. Count only
    // that exact subject, excluding the two scheduling controls.
    for (index, order) in orders.iter().enumerate() {
        assert!(
            receiver
                .receive(1, Duration::from_millis(500))
                .await
                .unwrap()
                .is_empty()
        );
        let mut counts = stream.info_with_subjects(&target).await.unwrap();
        let count = counts.try_next().await.unwrap();
        assert_eq!(count, (index != 0).then(|| (target.clone(), index)));
        assert!(results.is_empty());
        assert!(Utc::now() < order.due);

        let mut held = receiver
            .receive(1, Duration::from_secs(12))
            .await
            .unwrap()
            .pop()
            .unwrap();
        let received = Utc::now();
        assert!(received >= order.due);
        assert_eq!(held.position().attempt, 1);
        // A late pull must not hide an early broker publication.
        let raw = stream
            .get_raw_message(held.position().sequence)
            .await
            .unwrap();
        assert_eq!(raw.subject.as_str(), target);
        assert!(raw.time >= async_nats::datetime::parse_rfc3339(&order.due.to_rfc3339()).unwrap());
        let src = held.source();
        let inbound = TrustedOrigin::authenticated(&src.tenant, &src.endpoint, None).unwrap();
        bus.dispatch(
            MessageContext::new(inbound, held.decode().unwrap(), received),
            true,
        )
        .await
        .unwrap();
        let (id, value, handled) = results.try_recv().unwrap();
        assert_eq!((id, value), (order.id, order.value));
        assert!(handled >= received);
        held.complete().await.unwrap();
    }
    assert!(
        receiver
            .receive(1, Duration::from_secs(1))
            .await
            .unwrap()
            .is_empty()
    );
    let mut counts = stream.info_with_subjects(&target).await.unwrap();
    assert_eq!(counts.try_next().await.unwrap(), Some((target, 2)));
    assert!(results.is_empty());
    drop(receiver);
    drop(bus);
    client.close().await.unwrap();
}
