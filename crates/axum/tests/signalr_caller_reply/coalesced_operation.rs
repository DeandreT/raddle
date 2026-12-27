use tokio::sync::oneshot;

use super::*;

const CUSTOM: &str = "ReceivePriorityOrder";
const DEFAULT: &str = "ReceiveMessage";
const BATCH: &str = "ReceiveCoalescedMessages";

#[tokio::test]
async fn configured_operations_separate_windows_but_share_the_batch_callback() {
    timeout(WAIT, async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let hub = Hub::new("order-service").unwrap();
        let options = CoalescingOptions {
            // Only count and explicit drain can flush during this test.
            flush_interval: Duration::from_secs(60),
            max_batch_size: 2,
        };
        let (ordinary, ordinary_worker) = hub.coalesce_outgoing(options).unwrap();
        let (priority, priority_worker) = hub
            .clone()
            .with_publication_operation(CUSTOM)
            .unwrap()
            .coalesce_outgoing(options)
            .unwrap();
        let (drain_ordinary, ordinary_stop) = oneshot::channel();
        let (drain_priority, priority_stop) = oneshot::channel();
        let ordinary_task = tokio::spawn(ordinary_worker.run(async {
            ordinary_stop.await.unwrap();
        }));
        let priority_task = tokio::spawn(priority_worker.run(async {
            priority_stop.await.unwrap();
        }));

        let mut host = Host::new(Duration::from_secs(5)).unwrap();
        register_hub(&mut host, listener, Router::new().nest("/orders", hub.router()));
        let shutdown = host.handle();
        let hosted = tokio::spawn(host.run());
        let endpoint =
            ClientEndpoint::new(&format!("http://{address}/orders"), "orders").unwrap();
        let priority_endpoint = endpoint.clone().with_receive_operation(CUSTOM).unwrap();
        let mut viewer = RegisteredPeer::connect(&endpoint, "viewer").await;
        let mut subscriber = RegisteredPeer::connect(&priority_endpoint, "priority").await;
        let (mut probe, _) = connect_async(format!("ws://{address}/orders")).await.unwrap();
        probe
            .send(Message::Text("{\"protocol\":\"json\",\"version\":1}\x1e".into()))
            .await
            .unwrap();
        assert_eq!(probe.next().await.unwrap().unwrap().into_text().unwrap(), "{}\x1e");

        let envelope = |number| {
            Envelope::encode(&OrderNotice { number, text: format!("order {number}") }).unwrap()
        };
        let first = envelope(1);
        let default_single = envelope(2);
        let second = envelope(3);
        let priority_single = envelope(4)
            .with_header("topic".into(), "UntrustedOperation".into())
            .unwrap();

        // Interleave the same audience and same contract, but different operations.
        // The default item must not count toward or appear in the priority batch.
        priority.publish(&first).unwrap();
        ordinary.publish(&default_single).unwrap();
        priority.publish(&second).unwrap();
        let expected = [(first.id(), 1), (second.id(), 3)];
        let batch = publication_record(&mut probe, BATCH).await;
        assert_eq!(batch["wolverineBatch"], true);
        assert_eq!(batch.as_object().unwrap().len(), 2);
        let items = batch["items"].as_array().unwrap();
        assert_eq!(items.len(), expected.len());
        for (item, (id, number)) in items.iter().zip(expected) {
            let event: Value = serde_json::from_str(item.as_str().unwrap()).unwrap();
            assert_event(&event, id, number);
        }
        for peer in [&mut viewer, &mut subscriber] {
            peer.client.receive().await.unwrap();
            expect_notices(peer, &expected);
        }
        println!("{BATCH} carried {} then {}; both registered clients handled the typed originals", first.id(), second.id());

        priority.publish(&priority_single).unwrap();
        drain_priority.send(()).unwrap();
        priority_task.await.unwrap();
        let event = publication_record(&mut probe, CUSTOM).await;
        assert_event(&event, priority_single.id(), 4);
        subscriber.expect(priority_single.id(), 4, "order 4").await;
        println!("{CUSTOM} singleton {} kept its target and reached the matching handler", priority_single.id());

        drain_ordinary.send(()).unwrap();
        ordinary_task.await.unwrap();
        let event = publication_record(&mut probe, DEFAULT).await;
        assert_event(&event, default_single.id(), 2);
        // The viewer must skip the custom singleton ahead of this default one.
        viewer.expect(default_single.id(), 2, "order 2").await;
        assert!(viewer.seen.try_recv().is_err());
        assert!(subscriber.seen.try_recv().is_err());
        println!("{DEFAULT} singleton {} stayed separate; the default handler skipped the custom singleton", default_single.id());

        viewer.client.close().await.unwrap();
        subscriber.client.close().await.unwrap();
        probe.close(None).await.unwrap();
        assert!(matches!(probe.next().await, Some(Ok(Message::Close(_)))));
        shutdown.shutdown();
        hosted.await.unwrap().unwrap();
        drop(TcpListener::bind(address).await.unwrap());
    })
    .await
    .unwrap();
}

fn assert_event(event: &Value, id: Uuid, number: u32) {
    assert_eq!(event["id"], id.to_string());
    assert_eq!(event["type"], OrderNotice::NAME);
    assert_eq!(event["data"]["number"], number);
    assert_eq!(event["data"]["text"], format!("order {number}"));
    assert!(event.get("operation").is_none());
    assert!(event.get("topic").is_none());
}
