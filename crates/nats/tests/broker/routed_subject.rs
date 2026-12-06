use std::time::Duration;

use raddle::RuntimeBuilder;
use raddle::routing::EndpointAlias;
use raddle::transport::{Transport, TransportError};
use raddle::wire::Envelope;
use raddle_messaging::routing::{LocalRouting, MessageDeclaration, MessageRole, RoutingConfig};
use raddle_messaging::{BusBuilder, LocalQueue, QueueMode, QueueSettings, TrustedOrigin};
use raddle_nats::{JetStream, Provision, StreamConfig};
use tokio::sync::mpsc;

use super::{Order, consumer, core, route, source};

const WAIT: Duration = Duration::from_secs(10);

#[tokio::test]
#[ignore = "requires disposable real NATS fixture"]
async fn normal_bus_fans_out_to_local_handler_and_confirmed_dynamic_subject() {
    tokio::time::timeout(WAIT * 4, qualify()).await.unwrap();
}

async fn qualify() {
    let stream = format!("routed-{}", uuid::Uuid::new_v4().simple());
    let prefix = format!("{stream}.orders");
    let out = format!("{prefix}.>");
    let core = core(vec![route("unused", &format!("{prefix}.default"))]).await;
    let jet = JetStream::new(core.clone(), None).unwrap();
    jet.provision_stream(
        StreamConfig {
            name: stream.clone(),
            subjects: vec![out.clone()],
            ..StreamConfig::default()
        },
        Provision::Create,
    )
    .await
    .unwrap();
    let mut retained = jet
        .receiver(
            &stream,
            consumer("business", &out),
            Provision::Create,
            source(),
            WAIT,
        )
        .await
        .unwrap();
    let mut observed = core.subscribe(&out, None, source()).await.unwrap();
    let choose = {
        let prefix = prefix.clone();
        move |order: &Order| match order.0 {
            0 => "outside.orders".into(),
            u32::MAX => format!("{prefix}.*"),
            key => format!("{prefix}.{key}"),
        }
    };
    let publisher = jet
        .routed_subject::<Order, _>("nats-orders", &prefix, choose)
        .unwrap();
    let order = Envelope::encode(&Order(4)).unwrap();
    assert_eq!(
        publisher.publish("unknown", &order).await,
        Err(TransportError::Rejected)
    );
    assert_eq!(
        publisher
            .publish("nats-orders", &Envelope::encode(&Order(0)).unwrap())
            .await,
        Err(TransportError::Rejected),
    );
    assert_eq!(
        publisher
            .publish("nats-orders", &Envelope::encode(&Order(u32::MAX)).unwrap())
            .await,
        Err(TransportError::Rejected),
    );

    let (local, _runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap();
    let (send, mut handled) = mpsc::channel(2);
    let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
    bus.local("local-orders", local).unwrap();
    bus.handle::<Order, _, _>("local-orders", move |order, context| {
        let send = send.clone();
        async move {
            send.send((
                order.0,
                context.envelope().id(),
                context.origin().tenant().to_owned(),
            ))
            .await
            .unwrap();
            Ok(())
        }
    })
    .unwrap();
    bus.remote("nats-orders", publisher).unwrap();
    let mut routing = RoutingConfig::default();
    routing
        .declare(MessageDeclaration::of::<Order>(MessageRole::Handled).unwrap())
        .unwrap();
    routing.local_route::<Order>("local-orders").unwrap();
    routing.local_routing(LocalRouting::Additive);
    let nats_alias = EndpointAlias::try_new("nats-orders").unwrap();
    routing
        .convention(
            "jetstream-orders",
            "Deliver orders to JetStream",
            move |_: &MessageDeclaration| Ok(vec![nats_alias.clone()]),
        )
        .unwrap();
    let bus = bus.build_routed(routing).unwrap();
    let publisher = TrustedOrigin::authenticated("real-tenant", "order-source", None).unwrap();
    for key in [4, 7] {
        bus.publish(&Order(key), publisher.clone()).await.unwrap();
        let local = handled.recv().await.unwrap();
        assert_eq!((local.0, local.2.as_str()), (key, "real-tenant"));
        let live = observed.receive(WAIT).await.unwrap().unwrap();
        assert_eq!(live.subject(), format!("{prefix}.{key}"));
        assert_eq!(live.decode().unwrap().id(), local.1);
        let mut delivery = retained.receive(1, WAIT).await.unwrap().remove(0);
        assert_eq!(delivery.decode().unwrap().id(), local.1);
        assert_eq!(delivery.decode().unwrap().decode::<Order>().unwrap().0, key);
        delivery.complete().await.unwrap();
    }
    assert!(handled.try_recv().is_err());
    assert!(
        retained
            .receive(1, Duration::from_millis(150))
            .await
            .unwrap()
            .is_empty()
    );
    drop(observed);
    drop(retained);
    core.close().await.unwrap();
    println!(
        "normal MessageBus fanout kept exact identity across local handling and two confirmed dynamic JetStream subjects"
    );
}
