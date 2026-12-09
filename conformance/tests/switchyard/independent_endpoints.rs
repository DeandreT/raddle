use super::*;

const QUEUE: &str = "dedup-orders";
const EAST: &str = "Endpoint=sb://east.servicebus.windows.net/;SharedAccessKeyName=test;SharedAccessKey=east-fixture-key";
const WEST: &str = "Endpoint=sb://west.servicebus.windows.net/;SharedAccessKeyName=test;SharedAccessKey=west-fixture-key";
const WAIT: Duration = Duration::from_secs(10);
const EMPTY: Duration = Duration::from_millis(250);

async fn start_namespace(namespace: &str, host: &str, key: &str) -> TestResult<Node> {
    let clock = ManualClock::at(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)?
            .as_millis()
            .try_into()?,
    );
    let broker = Broker::spawn(LocalProposer::new(
        StateMachine::new(MemoryStore::default()),
        clock.clone(),
    ));
    let policy = SharedAccessPolicy::new([SharedAccessRule::new(
        "test",
        ResourceScope::namespace(host)?,
        SharedAccessKey::new(key)?,
        None,
        PermissionSet::MANAGE,
    )?])?;
    let listener = sw_protocol::AmqpListener::new(broker.handle(), NamespaceName::new(namespace)?)
        .with_shared_access_authentication(sw_protocol::SharedAccessAuthentication::new(
            policy, host,
        )?);
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let address = socket.local_addr()?;
    let listener = tokio::spawn(listener.serve(socket));
    Ok(Node {
        broker,
        clock,
        address,
        listener,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn independent_namespaces_isolate_duplicate_detection_and_receipt_custody() -> TestResult {
    let east = start_namespace("east", "east.servicebus.windows.net", "east-fixture-key").await?;
    let west =
        match start_namespace("west", "west.servicebus.windows.net", "west-fixture-key").await {
            Ok(node) => node,
            Err(error) => {
                east.close().await;
                return Err(error);
            }
        };
    let result = exercise_namespaces(&east, &west).await;
    east.close().await;
    west.close().await;
    println!("both_namespace_listeners_joined=true");
    result
}

async fn exercise_namespaces(east: &Node, west: &Node) -> TestResult {
    assert_ne!(east.address, west.address);
    for (namespace, node) in [("east", east), ("west", west)] {
        node.broker.handle().submit_blocking(
            NamespaceName::new(namespace)?,
            EntityPath::new(QUEUE)?,
            CommandKind::CreateQueue {
                config: QueueConfig {
                    requires_duplicate_detection: true,
                    duplicate_detection_history_millis: 60_000,
                    ..QueueConfig::default()
                },
            },
        )?;
    }
    if let Ok(wrong_namespace) = Connection::emulator(EAST, west.address).await {
        let wrong_sender = wrong_namespace
            .publisher([("orders".into(), QUEUE.into())])
            .await;
        assert!(
            wrong_sender.is_err(),
            "west accepted east namespace credentials"
        );
        wrong_namespace.close().await?;
    }
    let first = Connection::emulator(EAST, east.address).await?;
    let second = Connection::emulator(WEST, west.address).await?;
    let sender_first = first.publisher([("orders".into(), QUEUE.into())]).await?;
    let sender_second = second.publisher([("orders".into(), QUEUE.into())]).await?;
    let mut inbox_first = first.receiver(Source::Queue(QUEUE.into()), None, 0).await?;
    let mut inbox_second = second
        .receiver(Source::Queue(QUEUE.into()), None, 0)
        .await?;
    let original = Envelope::encode(&Order { number: 42 })?;
    let bytes = original.to_vec()?;

    sender_first.publish("orders", &original).await?;
    sender_first.publish("orders", &original).await?;
    assert!(inbox_second.receive(1, EMPTY).await?.is_empty());
    let mut east_deliveries = inbox_first.receive(2, WAIT).await?;
    assert_eq!(east_deliveries.len(), 1);
    let east_delivery = &mut east_deliveries[0];
    assert_eq!(east_delivery.decode()?.to_vec()?, bytes);
    assert!(inbox_second.complete(east_delivery).await.is_err());
    assert!(!east_delivery.is_settled());
    inbox_first.complete(east_delivery).await?;
    assert!(east_delivery.is_settled());
    assert!(inbox_first.receive(1, EMPTY).await?.is_empty());

    sender_second.publish("orders", &original).await?;
    sender_second.publish("orders", &original).await?;
    let mut west_deliveries = inbox_second.receive(2, WAIT).await?;
    assert_eq!(west_deliveries.len(), 1);
    assert_eq!(west_deliveries[0].decode()?.to_vec()?, bytes);
    inbox_second.complete(&mut west_deliveries[0]).await?;
    assert!(west_deliveries[0].is_settled());
    assert!(inbox_second.receive(1, EMPTY).await?.is_empty());
    assert!(inbox_first.receive(1, EMPTY).await?.is_empty());
    inbox_first.close().await?;
    inbox_second.close().await?;
    sender_first.close().await?;
    sender_second.close().await?;
    first.close().await?;
    second.close().await?;
    println!(
        "independent Switchyard namespaces each kept one duplicate-detected original and refused cross-namespace ownership"
    );
    Ok(())
}
