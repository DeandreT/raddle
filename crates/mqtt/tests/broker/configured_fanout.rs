use std::time::Duration;

use raddle::RuntimeBuilder;
use raddle_host::Host;
use raddle_messaging::{BusBuilder, LocalQueue, QueueMode, QueueSettings, TrustedOrigin};
use raddle_mqtt::{Publisher, QoS};
use tokio::{sync::mpsc, time::timeout};
use uuid::Uuid;

use super::{Order, session};

const WAIT: Duration = Duration::from_secs(8);

#[tokio::test]
#[ignore = "requires disposable loopback Mosquitto MQTT5"]
async fn normal_publish_reaches_both_host_local_queue_and_configured_topic() {
    let prefix = format!("t{}", Uuid::new_v4().simple());
    let topic = format!("{prefix}/orders");
    let mut subscriber = session(&prefix, "mqtt-reader");
    subscriber
        .subscribe(&topic, QoS::AtLeastOnce)
        .await
        .unwrap();
    subscriber
        .subscribe(&format!("{prefix}/reply"), QoS::AtLeastOnce)
        .await
        .unwrap();
    let publisher =
        Publisher::new(session(&prefix, "mqtt-writer"), QoS::AtLeastOnce, WAIT).unwrap();

    let mut host = Host::new(WAIT).unwrap();
    let (queue, runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 4,
        parallelism: 1,
    })
    .unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.local("local", queue).unwrap();
    builder.remote("orders", publisher).unwrap();
    builder.route::<Order>("local").unwrap();
    builder.route::<Order>("orders").unwrap();
    let (sender, mut observed) = mpsc::unbounded_channel();
    builder
        .handle::<Order, _, _>("local", move |message, context| {
            let sender = sender.clone();
            async move {
                sender
                    .send((
                        message.0,
                        context.envelope().id(),
                        context.origin().tenant().to_owned(),
                    ))
                    .unwrap();
                Ok(())
            }
        })
        .unwrap();
    runner.attach(&mut host, "local").unwrap();
    let bus = builder.build();
    let handle = host.handle();
    let task = tokio::spawn(host.run());

    let origin = TrustedOrigin::authenticated("configured-app", "fixture", None).unwrap();
    timeout(WAIT, bus.publish(&Order(17), origin.clone()))
        .await
        .unwrap()
        .unwrap();
    let (value, id, tenant) = timeout(WAIT, observed.recv()).await.unwrap().unwrap();
    assert_eq!(value, 17);
    assert_eq!(tenant, "configured-app");
    let mut remote = subscriber.receive(1, WAIT).await.unwrap().pop().unwrap();
    assert_eq!(remote.topic(), topic.as_bytes());
    assert_eq!(remote.qos(), QoS::AtLeastOnce);
    assert!(!remote.retained() && !remote.duplicate());
    let envelope = remote.decode().unwrap();
    assert_eq!(envelope.id(), id);
    assert_eq!(envelope.decode::<Order>().unwrap().0, value);
    subscriber.complete(&mut remote).await.unwrap();

    timeout(WAIT, bus.send_to("local", &Order(23), origin))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(timeout(WAIT, observed.recv()).await.unwrap().unwrap().0, 23);
    assert!(observed.try_recv().is_err());
    assert!(
        subscriber
            .receive(1, Duration::from_millis(400))
            .await
            .unwrap()
            .is_empty()
    );
    subscriber.close().await.unwrap();
    handle.shutdown();
    timeout(WAIT, task).await.unwrap().unwrap().unwrap();
    println!(
        "ordinary_local_and_mqtt_topic_same_original=true qos1_confirmed=true local_only_control=true host_joined=true"
    );
}
