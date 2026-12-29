use super::*;
use raddle::transport::{Transport, TransportError};

struct Publisher(mpsc::Sender<Envelope>);

impl Transport for Publisher {
    fn preflight_publish(&self, _: &str, tenant: Option<&str>) -> Result<(), TransportError> {
        if tenant != Some("tenant") {
            return Err(TransportError::Rejected);
        }
        Ok(())
    }

    fn preflight_dispatch(&self, _: &str, envelope: &Envelope) -> Result<(), TransportError> {
        if !envelope
            .dispatch()
            .is_some_and(|d| d.is_resolved() && d.group().is_some())
        {
            return Err(TransportError::Rejected);
        }
        Ok(())
    }

    async fn publish(&self, _: &str, envelope: &Envelope) -> Result<(), TransportError> {
        self.0.try_send(envelope.clone()).unwrap();
        Ok(())
    }
}

fn rules() -> RoutingConfig {
    let mut routing = config(MessageRole::PublishOnly);
    routing
        .grouping()
        .rule(GroupingRule::inferred::<Work>(|work| {
            work.key.as_ref().map(GroupId::new)
        }))
        .unwrap();
    routing
}

#[tokio::test]
async fn grouped_publisher_resolves_typed_sends_without_forwarding_ingress() {
    let (tx, mut rx) = mpsc::channel(4);
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.grouped_remote("orders", Publisher(tx)).unwrap();
    builder.route::<Work>("orders").unwrap();
    let bus = builder.build_routed(rules()).unwrap();
    let work = Work {
        id: 1,
        key: Some("cart".into()),
    };
    bus.send(&work, origin()).await.unwrap();
    let envelope = next(&mut rx).await;
    assert_eq!(
        envelope.dispatch().unwrap().group().unwrap().as_str(),
        "cart"
    );
    assert!(
        bus.dispatch(MessageContext::new(origin(), envelope, Utc::now()), true)
            .await
            .is_err()
    );
    bus.publish(&work, origin()).await.unwrap();
    assert_eq!(
        next(&mut rx)
            .await
            .dispatch()
            .unwrap()
            .group()
            .unwrap()
            .as_str(),
        "cart"
    );
    bus.send_with_options(
        &work,
        origin(),
        DispatchOptions {
            group: Some(GroupId::new("")),
            partition_key: Some("explicit".into()),
        },
    )
    .await
    .unwrap();
    let explicit = next(&mut rx).await;
    let dispatch = explicit.dispatch().unwrap();
    assert_eq!(dispatch.group().unwrap().as_str(), "");
    assert_eq!(dispatch.partition_key(), Some("explicit"));
    assert!(rx.try_recv().is_err());
}

#[test]
fn legacy_intents_reject_grouped_publishers_even_without_rules() {
    let work = Work { id: 1, key: None };
    let context = MessageContext::new(origin(), Envelope::encode(&work).unwrap(), Utc::now());
    let (tx, mut rx) = mpsc::channel(2);
    let mut plain = BusBuilder::new(RuntimeBuilder::default().build());
    plain.remote("peer", Publisher(tx.clone())).unwrap();
    plain.route::<Work>("peer").unwrap();
    let outgoing = plain.build().intent(&work, &context, true).unwrap();
    assert_eq!(outgoing.deliveries.len(), 1);
    assert_eq!(outgoing.deliveries[0].destination, "peer");

    let mut grouped = BusBuilder::new(RuntimeBuilder::default().build());
    grouped.grouped_remote("peer", Publisher(tx)).unwrap();
    grouped.route::<Work>("peer").unwrap();
    assert!(matches!(
        grouped.build().intent(&work, &context, true),
        Err(raddle_messaging::BusError::Invalid(
            "native grouping returned intents require future prepared custody"
        ))
    ));
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn remote_grouping_requires_opt_in_and_checks_dispatch_before_buffering() {
    let (tx, mut rx) = mpsc::channel(2);
    let mut plain = BusBuilder::new(RuntimeBuilder::default().build());
    plain.remote("peer", Publisher(tx.clone())).unwrap();
    plain.route::<Work>("peer").unwrap();
    assert!(plain.build_routed(rules()).is_err());

    let (queue, _runner) = LocalQueue::partitioned(
        QueueSettings {
            mode: QueueMode::Buffered,
            capacity: 4,
            parallelism: 2,
        },
        SlotSet::new("orders", 2).unwrap(),
    )
    .unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.local("orders", queue.clone()).unwrap();
    builder
        .handle::<Work, _, _>("orders", |_, _| async { Ok(()) })
        .unwrap();
    builder.grouped_remote("peer", Publisher(tx)).unwrap();
    builder.route::<Work>("orders").unwrap();
    builder.route::<Work>("peer").unwrap();
    let bus = builder.build_routed(rules()).unwrap();
    assert!(
        bus.publish(&Work { id: 1, key: None }, origin())
            .await
            .is_err()
    );
    assert_eq!(queue.snapshot().buffered, 0);
    assert!(rx.try_recv().is_err());
}
