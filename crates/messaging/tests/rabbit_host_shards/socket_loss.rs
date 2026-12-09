//! Broker custody after a live holder loses its TCP connection while draining.

use std::net::SocketAddr;

use raddle::grouping::Dispatch;
use raddle_host::{HostError, ServiceState};
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::time::{sleep, timeout};

use super::{
    Arc, Connection, Duration, Envelope, GroupId, NativeAckShards, Probe, Semaphore, TENANT, Uuid,
    WAIT, Work, broker_counts, handler_host, join, mpsc, next,
};

struct HolderLink {
    endpoint: String,
    cut: oneshot::Sender<()>,
    disconnected: oneshot::Receiver<()>,
    resume: oneshot::Sender<()>,
    relay: tokio::task::JoinHandle<std::io::Result<()>>,
}

async fn receiver_socket(uri: &str) -> HolderLink {
    let (authority, path) = uri
        .strip_prefix("amqp://")
        .unwrap()
        .split_once('/')
        .unwrap();
    let (credential, backend) = authority.rsplit_once('@').unwrap();
    let backend: SocketAddr = backend.parse().unwrap();
    assert!(backend.ip().is_loopback());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let route = format!(
        "amqp://{credential}@{}/{path}",
        listener.local_addr().unwrap()
    );
    let (cut, on_cut) = oneshot::channel();
    let (confirm_cut, disconnected) = oneshot::channel();
    let (resume, on_resume) = oneshot::channel();
    let relay = tokio::spawn(async move {
        let (mut holder, sender) = listener.accept().await?;
        assert!(sender.ip().is_loopback());
        let mut broker = TcpStream::connect(backend).await?;
        tokio::select! {
            biased;
            cut = on_cut => cut.unwrap(),
            _ = copy_bidirectional(&mut holder, &mut broker) => {
                panic!("holder disconnected before the fixture cut");
            }
        }
        // No protocol close and no reconnect forwarded until the custody
        // assertions finish. Then let Lapin recover solely to close and join
        // the fixture rather than leaving it retrying as Tokio shuts down.
        drop(holder);
        drop(broker);
        confirm_cut.send(()).unwrap();
        on_resume.await.unwrap();
        let (mut holder, sender) = listener.accept().await?;
        assert!(sender.ip().is_loopback());
        let mut broker = TcpStream::connect(backend).await?;
        copy_bidirectional(&mut holder, &mut broker)
            .await
            .map(|_| ())
    });
    HolderLink {
        endpoint: route,
        cut,
        disconnected,
        resume,
        relay,
    }
}

#[tokio::test]
#[ignore = "requires a disposable loopback RabbitMQ broker"]
async fn live_socket_loss_allows_standby_recovery_before_old_handler_returns() {
    let uri = std::env::var("RADDLE_RABBITMQ_TEST_URI").unwrap();
    let fixture = std::env::var("RADDLE_RABBITMQ_FIXTURE_ID").unwrap();
    assert_eq!(fixture.len(), 64);
    assert!(fixture.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let direct = Connection::connect(&uri).await.unwrap();
    let standby_connection = Connection::connect(&uri).await.unwrap();
    let base = format!("host-socket-loss-{}-", Uuid::new_v4().simple());
    let shards = NativeAckShards::new(&base, 2).unwrap();
    shards.declare(&direct).await.unwrap();
    let publisher = shards.publisher(&direct).await.unwrap();
    let link = receiver_socket(&uri).await;
    let holder_connection = Connection::connect(&link.endpoint).await.unwrap();

    let group = GroupId::new("affected");
    let stub = Envelope::encode(&Work(0)).unwrap();
    let slot = shards.slot_for(TENANT, &group, &stub);
    let neighbor = (0..128)
        .map(|n| GroupId::new(format!("unaffected-{n}")))
        .find(|key| shards.slot_for(TENANT, key, &stub) != slot)
        .unwrap();
    let selected = &shards.queue_names()[slot];
    let make = |number, group: &GroupId| {
        Envelope::encode(&Work(number))
            .unwrap()
            .with_dispatch(Dispatch::resolved(Some(group.clone()), None))
            .unwrap()
    };
    let held = make(1, &group);
    let follower = make(2, &group);
    let healthy = make(3, &neighbor);

    let (entered, mut entries) = mpsc::channel(8);
    let holder_probe = Arc::new(Probe {
        entered: entered.clone(),
        first: Semaphore::new(0),
        handoff: Semaphore::new(0),
    });
    let standby_probe = Arc::new(Probe {
        entered,
        first: Semaphore::new(1),
        handoff: Semaphore::new(1),
    });
    let old = handler_host(
        "holder",
        &holder_connection,
        &shards,
        &[slot],
        &holder_probe,
    );
    let old_stop = old.handle();
    let old_task = tokio::spawn(old.run());
    broker_counts(&fixture, selected, [0, 0, 1]).await;
    publisher.publish(TENANT, &group, &held).await.unwrap();
    let start = next(&mut entries).await;
    assert_eq!(
        (start.host, start.number, start.id),
        ("holder", 1, held.id())
    );

    let standby = handler_host(
        "standby",
        &standby_connection,
        &shards,
        &[slot, 1 - slot],
        &standby_probe,
    );
    let standby_stop = standby.handle();
    let standby_task = tokio::spawn(standby.run());
    broker_counts(&fixture, selected, [0, 1, 2]).await;
    publisher.publish(TENANT, &group, &follower).await.unwrap();
    broker_counts(&fixture, selected, [0, 2, 2]).await;
    assert!(entries.try_recv().is_err());

    old_stop.shutdown();
    timeout(WAIT, async {
        while !old_stop
            .snapshot()
            .services
            .iter()
            .any(|status| status.state == ServiceState::Stopping)
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(!old_task.is_finished());
    link.cut.send(()).unwrap();
    timeout(WAIT, link.disconnected).await.unwrap().unwrap();

    let mut recovered = Vec::new();
    for _ in 0..2 {
        let entry = next(&mut entries).await;
        assert_eq!(entry.host, "standby");
        recovered.push((entry.number, entry.id));
    }
    recovered.sort_unstable_by_key(|(number, _)| *number);
    assert_eq!(recovered, [(1, held.id()), (2, follower.id())]);
    broker_counts(&fixture, selected, [0, 0, 1]).await;
    assert!(
        !old_task.is_finished(),
        "old application handler is still parked after standby settlement"
    );
    publisher
        .publish(TENANT, &neighbor, &healthy)
        .await
        .unwrap();
    let independent = next(&mut entries).await;
    assert_eq!(
        (independent.host, independent.number, independent.id),
        ("standby", 3, healthy.id())
    );
    broker_counts(&fixture, &shards.queue_names()[1 - slot], [0, 0, 1]).await;

    holder_probe.first.add_permits(1);
    assert!(matches!(
        timeout(WAIT, old_task).await.unwrap().unwrap(),
        Err(HostError::ServiceFailed { .. })
    ));
    assert!(
        entries.try_recv().is_err(),
        "the old follower must not start after the failed settlement"
    );
    join(&standby_stop, standby_task).await;
    broker_counts(&fixture, selected, [0, 0, 0]).await;
    broker_counts(&fixture, &shards.queue_names()[1 - slot], [0, 0, 0]).await;
    link.resume.send(()).unwrap();
    timeout(WAIT, async {
        while holder_connection.close().await.is_err() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    timeout(WAIT, link.relay).await.unwrap().unwrap().unwrap();
    broker_counts(&fixture, selected, [0, 0, 0]).await;
    publisher.close().await.unwrap();
    standby_connection.close().await.unwrap();
    direct.close().await.unwrap();
    println!(
        "only the holder TCP path closed; standby settled both exact originals while the live old handler remained parked, another shard completed, and joining the old handler reported failed settlement"
    );
}
