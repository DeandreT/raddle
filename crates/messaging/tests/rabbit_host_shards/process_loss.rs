//! Kill the task-owned process holding broker deliveries through public Host registration.

use std::io;
use std::os::unix::process::ExitStatusExt;
use std::process::{Child, Command, ExitStatus};

use raddle::grouping::Dispatch;
use raddle_messaging::QueueError;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, Semaphore};
use tokio::time::timeout;

use super::{
    Arc, BusBuilder, Connection, Duration, Envelope, GroupId, Host, LocalQueue, NativeAckShards,
    QueueMode, QueueSettings, RuntimeBuilder, SlotSet, TENANT, Uuid, WAIT, Work, broker_counts,
    origin,
};

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Entry {
    number: u32,
    id: Uuid,
    finished: bool,
}

struct OwnedChild(Child);

impl Drop for OwnedChild {
    fn drop(&mut self) {
        if !matches!(self.0.try_wait(), Ok(Some(_))) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

struct HostProcess {
    process: OwnedChild,
    records: Lines<BufReader<OwnedReadHalf>>,
    commands: OwnedWriteHalf,
}

impl HostProcess {
    async fn launch(base: &str, role: &str) -> Self {
        let registration = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let token = Uuid::new_v4().to_string();
        let process = OwnedChild(
            Command::new(std::env::current_exe().unwrap())
                .args([
                    "--ignored",
                    "--exact",
                    "process_loss::hosted_shard_worker",
                    "--nocapture",
                ])
                .env("RADDLE_RABBITMQ_HOST_CHILD", role)
                .env(
                    "RADDLE_RABBITMQ_HOST_CHANNEL",
                    registration.local_addr().unwrap().to_string(),
                )
                .env("RADDLE_RABBITMQ_HOST_TOKEN", &token)
                .env("RADDLE_RABBITMQ_HOST_SHARDS", base)
                .spawn()
                .unwrap(),
        );
        let (socket, from) = timeout(WAIT, registration.accept()).await.unwrap().unwrap();
        assert!(from.ip().is_loopback());
        let (reader, commands) = socket.into_split();
        let mut records = BufReader::new(reader).lines();
        assert_eq!(
            timeout(WAIT, records.next_line())
                .await
                .unwrap()
                .unwrap()
                .as_deref(),
            Some(token.as_str())
        );
        Self {
            process,
            records,
            commands,
        }
    }

    async fn next(&mut self) -> Entry {
        let line = timeout(WAIT, self.records.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        serde_json::from_str(&line).unwrap()
    }

    async fn finished(&mut self, expected: &[&Envelope], numbers: &[u32]) {
        let mut matches = Vec::new();
        for _ in 0..numbers.len() * 2 {
            let entry = self.next().await;
            assert!(numbers.contains(&entry.number), "{entry:?}");
            assert_eq!(entry.id, expected[(entry.number - 1) as usize].id());
            matches.push((entry.number, entry.finished));
        }
        matches.sort_unstable();
        let expected: Vec<_> = numbers
            .iter()
            .flat_map(|number| [(*number, false), (*number, true)])
            .collect();
        assert_eq!(matches, expected);
    }

    async fn kill(self) -> ExitStatus {
        let mut process = self.process;
        timeout(
            WAIT,
            tokio::task::spawn_blocking(move || {
                process.0.kill().unwrap();
                process.0.wait().unwrap()
            }),
        )
        .await
        .unwrap()
        .unwrap()
    }

    async fn stop(mut self) {
        self.commands.write_all(b"stop\n").await.unwrap();
        let mut process = self.process;
        let status = timeout(
            WAIT,
            tokio::task::spawn_blocking(move || process.0.wait().unwrap()),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(status.success(), "{status}");
        assert!(self.records.next_line().await.unwrap().is_none());
    }
}

async fn emit(writer: &Mutex<OwnedWriteHalf>, entry: &Entry) -> io::Result<()> {
    let mut line = serde_json::to_vec(entry).map_err(io::Error::other)?;
    line.push(b'\n');
    writer.lock().await.write_all(&line).await
}

#[tokio::test]
#[ignore = "spawned only by the disposable RabbitMQ process-loss parent"]
async fn hosted_shard_worker() {
    let Ok(role) = std::env::var("RADDLE_RABBITMQ_HOST_CHILD") else {
        return;
    };
    assert!(matches!(role.as_str(), "holder" | "standby"));
    let address = std::env::var("RADDLE_RABBITMQ_HOST_CHANNEL").unwrap();
    assert!(address.starts_with("127.0.0.1:"));
    let socket = TcpStream::connect(address).await.unwrap();
    let (reader, mut writer) = socket.into_split();
    let token = std::env::var("RADDLE_RABBITMQ_HOST_TOKEN").unwrap();
    writer
        .write_all(format!("{token}\n").as_bytes())
        .await
        .unwrap();
    let writer = Arc::new(Mutex::new(writer));
    let release = Arc::new(Semaphore::new(0));
    let base = std::env::var("RADDLE_RABBITMQ_HOST_SHARDS").unwrap();
    let shards = NativeAckShards::new(&base, 2).unwrap();
    let uri = std::env::var("RADDLE_RABBITMQ_TEST_URI").unwrap();
    let connection = Connection::connect(&uri).await.unwrap();

    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    for queue_name in shards.queue_names() {
        let (queue, _) = LocalQueue::new(QueueSettings {
            mode: QueueMode::Inline,
            capacity: 2,
            parallelism: 2,
        })
        .unwrap();
        builder.local(queue_name, queue).unwrap();
        let writer = writer.clone();
        let release = release.clone();
        let holder = role == "holder";
        builder
            .handle::<Work, _, _>(queue_name, move |Work(number), context| {
                let writer = writer.clone();
                let release = release.clone();
                async move {
                    assert_eq!(context.origin(), &origin());
                    let mut entry = Entry {
                        number,
                        id: context.envelope().id(),
                        finished: false,
                    };
                    emit(&writer, &entry)
                        .await
                        .map_err(|_| QueueError::Handler)?;
                    if holder && number == 1 {
                        std::future::pending::<()>().await;
                    }
                    if !holder && number == 5 {
                        release
                            .acquire()
                            .await
                            .map_err(|_| QueueError::Handler)?
                            .forget();
                    }
                    entry.finished = true;
                    emit(&writer, &entry).await.map_err(|_| QueueError::Handler)
                }
            })
            .unwrap();
    }
    let bus = builder.build();
    let mut host = Host::new(WAIT).unwrap();
    for (slot, queue_name) in shards.queue_names().iter().enumerate() {
        bus.rabbit_shard(queue_name, origin(), shards.clone(), slot, 2)
            .unwrap()
            .attach(&mut host, queue_name, connection.clone())
            .unwrap();
    }
    let stop = host.handle();
    let task = tokio::spawn(host.run());
    let mut commands = BufReader::new(reader).lines();
    loop {
        match commands.next_line().await.unwrap().as_deref() {
            Some("release") => release.add_permits(1),
            Some("stop") | None => break,
            other => panic!("unexpected test command: {other:?}"),
        }
    }
    stop.shutdown();
    timeout(WAIT, task).await.unwrap().unwrap().unwrap();
    connection.close().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a task-owned RabbitMQ broker and two task-owned Linux receiver processes"]
async fn killed_host_releases_original_inventory_to_the_standby() {
    let uri = std::env::var("RADDLE_RABBITMQ_TEST_URI").unwrap();
    let fixture = std::env::var("RADDLE_RABBITMQ_FIXTURE_ID").unwrap();
    assert_eq!(fixture.len(), 64);
    assert!(fixture.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let connection = Connection::connect(&uri).await.unwrap();
    let base = format!("host-loss-{}-", Uuid::new_v4().simple());
    let shards = NativeAckShards::new(&base, 2).unwrap();
    shards.declare(&connection).await.unwrap();
    let publisher = shards.publisher(&connection).await.unwrap();

    let main = GroupId::new("primary");
    let stub = Envelope::encode(&Work(0)).unwrap();
    let slot = shards.slot_for(TENANT, &main, &stub);
    let selected = &shards.queue_names()[slot];
    let other_shard = &shards.queue_names()[1 - slot];
    let slots = SlotSet::new(selected, 2).unwrap();
    let primary_lane = slots.slot(TENANT, Some(&main), stub.id());
    let keys = || (0..256).map(|n| GroupId::new(format!("other-{n}")));
    let independent_lane = keys()
        .find(|key| {
            shards.slot_for(TENANT, key, &stub) == slot
                && slots.slot(TENANT, Some(key), stub.id()) != primary_lane
        })
        .unwrap();
    let independent_shard = keys()
        .find(|key| shards.slot_for(TENANT, key, &stub) != slot)
        .unwrap();
    let groups = [&main, &main, &independent_lane, &independent_shard, &main];
    let messages = std::array::from_fn::<_, 5, _>(|index| {
        Envelope::encode(&Work((index + 1) as u32))
            .unwrap()
            .with_dispatch(Dispatch::resolved(Some(groups[index].clone()), None))
            .unwrap()
    });
    let expected = messages.each_ref();
    let publish = |index: usize| publisher.publish(TENANT, groups[index], expected[index]);

    let mut holder = HostProcess::launch(&base, "holder").await;
    broker_counts(&fixture, selected, [0, 0, 1]).await;
    broker_counts(&fixture, other_shard, [0, 0, 1]).await;
    publish(0).await.unwrap();
    assert_eq!(
        holder.next().await,
        Entry {
            number: 1,
            id: expected[0].id(),
            finished: false
        }
    );
    broker_counts(&fixture, selected, [0, 1, 1]).await;

    let mut standby = HostProcess::launch(&base, "standby").await;
    broker_counts(&fixture, selected, [0, 1, 2]).await;
    broker_counts(&fixture, other_shard, [0, 0, 2]).await;
    for index in 1..4 {
        publish(index).await.unwrap();
    }
    holder.finished(&expected, &[3, 4]).await;
    broker_counts(&fixture, selected, [0, 2, 2]).await;
    broker_counts(&fixture, other_shard, [0, 0, 2]).await;
    assert!(
        timeout(Duration::from_millis(200), standby.next())
            .await
            .is_err()
    );
    println!(
        "before SIGKILL: finished=3,4 unsettled=1,2 held_original={}",
        expected[0].id()
    );

    let exit = holder.kill().await;
    assert_eq!(exit.signal(), Some(9));
    standby.finished(&expected, &[1, 2]).await;
    broker_counts(&fixture, selected, [0, 0, 1]).await;
    broker_counts(&fixture, other_shard, [0, 0, 1]).await;
    println!(
        "standby finished exact original {} and follower {} after holder exit={exit}",
        expected[0].id(),
        expected[1].id()
    );

    publish(4).await.unwrap();
    assert_eq!(
        standby.next().await,
        Entry {
            number: 5,
            id: expected[4].id(),
            finished: false
        }
    );
    broker_counts(&fixture, selected, [0, 1, 1]).await;
    println!(
        "bounded inventory: finished=1,2,3,4 outstanding=5 ({})",
        expected[4].id()
    );
    standby.commands.write_all(b"release\n").await.unwrap();
    assert_eq!(
        standby.next().await,
        Entry {
            number: 5,
            id: expected[4].id(),
            finished: true
        }
    );
    broker_counts(&fixture, selected, [0, 0, 1]).await;
    standby.stop().await;
    broker_counts(&fixture, selected, [0, 0, 0]).await;
    broker_counts(&fixture, other_shard, [0, 0, 0]).await;
    publisher.close().await.unwrap();
    connection.close().await.unwrap();
    println!(
        "final inventory: five distinct published IDs finished, outstanding=0; both child processes joined"
    );
}
