use std::sync::Arc;
use std::time::Duration;

use raddle_host::{Host, HostError};
use raddle_nats::{Bounds, Core, JetStream, NativeDisposition, Provision, Route};
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::time::timeout;

use super::{Fixture, Order, WAIT, groups, source};

async fn connected(fixture: &Fixture, url: &str) -> (Core, JetStream) {
    let core = Core::connect(
        url,
        raddle_nats::ConnectOptions::new(),
        vec![Route {
            alias: "orders".into(),
            subject: fixture.subject.clone(),
        }],
        Bounds {
            operation_timeout: Duration::from_millis(350),
            prefetch: 8,
            ..Bounds::default()
        },
    )
    .await
    .unwrap();
    let jet = JetStream::new(core.clone(), None).unwrap();
    (core, jet)
}

#[tokio::test]
#[ignore = "requires a disposable real NATS JetStream fixture"]
async fn hosted_socket_loss_redelivers_running_and_queued_originals_without_stale_ack() {
    let fixture = Fixture::new().await;
    let direct = std::env::var("RADDLE_NATS_URL").unwrap();
    let target = direct
        .strip_prefix("nats://127.0.0.1:")
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let relay = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_url = format!("nats://{}", relay.local_addr().unwrap());
    let (cut, cut_requested) = oneshot::channel::<()>();
    let relay_task = tokio::spawn(async move {
        let (mut member, _) = relay.accept().await.unwrap();
        let mut native = TcpStream::connect(("127.0.0.1", target)).await.unwrap();
        tokio::select! {
            result = copy_bidirectional(&mut member, &mut native) => panic!("owned socket ended before the fixture cut: {result:?}"),
            sent = cut_requested => sent.unwrap(),
        }
        // Dropping the listener and its only pair of sockets also refuses an
        // automatic reconnect on the retired lane. Direct broker peers stay up.
    });
    let (first_core, old_listener) = connected(&fixture, &relay_url).await;
    let mut old_host = Host::new(WAIT).unwrap();
    let gate = Arc::new(Semaphore::new(0));
    let (send, mut started) = mpsc::channel(4);
    old_listener
        .native_ack(fixture.settings(Duration::from_secs(9)))
        .unwrap()
        .attach(&mut old_host, "old-socket", move |message| {
            let (send, gate) = (send.clone(), gate.clone());
            async move {
                assert_eq!(message.source, source());
                let Order(number) = message.envelope.decode().unwrap();
                assert_eq!(message.position.attempt, 1);
                send.send((number, message.envelope.id(), message.position.sequence))
                    .await
                    .unwrap();
                if number == 1 {
                    gate.acquire().await.unwrap().forget();
                }
                NativeDisposition::Complete
            }
        })
        .unwrap();
    let old_handle = old_host.handle();
    let old = tokio::spawn(old_host.run());
    let (same, independent) = groups();
    let (first_id, first_sequence) = fixture.publish(1, &same).await;
    assert_eq!(
        timeout(WAIT, started.recv()).await.unwrap(),
        Some((1, first_id, first_sequence))
    );
    let (follower_id, follower_sequence) = fixture.publish(2, &same).await;
    let (neighbor_id, neighbor_sequence) = fixture.publish(3, &independent).await;
    assert_eq!(
        timeout(WAIT, started.recv()).await.unwrap(),
        Some((3, neighbor_id, neighbor_sequence))
    );
    fixture
        .wait_info(|info| {
            info.num_ack_pending == 2 && info.delivered.stream_sequence == neighbor_sequence
        })
        .await;
    assert!(started.try_recv().is_err());
    cut.send(()).unwrap();
    timeout(WAIT, relay_task).await.unwrap().unwrap();
    old_handle.shutdown();
    let stopped = timeout(WAIT, old).await.unwrap().unwrap();
    assert!(matches!(
        stopped,
        Ok(()) | Err(HostError::ServiceFailed { .. })
    ));
    assert!(started.try_recv().is_err(), "retired queued task entered");
    drop(first_core);
    let before = fixture.wait_info(|info| info.num_ack_pending == 2).await;
    assert!(before.ack_floor.stream_sequence < first_sequence);

    let (new_core, new_listener) = connected(&fixture, &direct).await;
    let mut next_host = Host::new(WAIT).unwrap();
    let stop = next_host.handle();
    let (send, mut recovered) = mpsc::channel(4);
    let mut settings = fixture.settings(Duration::from_secs(9));
    settings.provision = Provision::Verify;
    new_listener
        .native_ack(settings)
        .unwrap()
        .attach(&mut next_host, "replacement-socket", move |message| {
            let send = send.clone();
            async move {
                assert_eq!(message.source, source());
                let Order(value) = message.envelope.decode().unwrap();
                assert!(message.position.attempt >= 2);
                send.send((value, message.envelope.id(), message.position.sequence))
                    .await
                    .unwrap();
                NativeDisposition::Complete
            }
        })
        .unwrap();
    let replacement = tokio::spawn(next_host.run());
    let mut seen = [
        timeout(WAIT, recovered.recv()).await.unwrap().unwrap(),
        timeout(WAIT, recovered.recv()).await.unwrap().unwrap(),
    ];
    seen.sort_by_key(|record| record.0);
    assert_eq!(
        seen,
        [
            (1, first_id, first_sequence),
            (2, follower_id, follower_sequence)
        ]
    );
    fixture
        .wait_info(|info| {
            info.num_ack_pending == 0 && info.ack_floor.stream_sequence >= follower_sequence
        })
        .await;
    stop.shutdown();
    timeout(WAIT, replacement).await.unwrap().unwrap().unwrap();
    assert!(recovered.try_recv().is_err());
    let stream = fixture.observer.get_stream(&fixture.stream).await.unwrap();
    assert_eq!(stream.cached_info().state.messages, 3);
    new_core.close().await.unwrap();
    fixture.core.close().await.unwrap();
    println!(
        "jetstream_owned_socket_cut=true old_queued_never_invoked=true independent_settled=true recovered_originals=2 physical_stream_entries=3"
    );
}
