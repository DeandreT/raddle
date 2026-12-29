//! Kill the task-owned process holding broker deliveries through public Host registration.

use std::collections::BTreeSet;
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

    async fn event(&mut self, outstanding: &BTreeSet<Uuid>) -> Entry {
        let line = match self.records.next_line().await {
            Ok(Some(line)) => line,
            result => panic!("child event: {result:?}; outstanding={outstanding:?}"),
        };
        serde_json::from_str(&line)
            .unwrap_or_else(|error| panic!("{error}; outstanding={outstanding:?}"))
    }

    async fn next(&mut self, outstanding: &BTreeSet<Uuid>) -> Entry {
        timeout(WAIT, self.event(outstanding))
            .await
            .unwrap_or_else(|_| panic!("outstanding={outstanding:?}"))
    }

    async fn finished(
        &mut self,
        expected: &[&Envelope],
        numbers: &[u32],
        outstanding: &mut BTreeSet<Uuid>,
    ) {
        let mut matches = Vec::new();
        for _ in 0..numbers.len() * 2 {
            let entry = self.next(outstanding).await;
            assert!(
                numbers.contains(&entry.number),
                "{entry:?}; outstanding={outstanding:?}"
            );
            assert_eq!(
                entry.id,
                expected[(entry.number - 1) as usize].id(),
                "outstanding={outstanding:?}"
            );
            if entry.finished {
                assert!(
                    matches.contains(&(entry.number, false)),
                    "{entry:?}; outstanding={outstanding:?}"
                );
                assert!(
                    outstanding.remove(&entry.id),
                    "{entry:?}; outstanding={outstanding:?}"
                );
            }
            matches.push((entry.number, entry.finished));
        }
        matches.sort_unstable();
        let expected: Vec<_> = numbers
            .iter()
            .flat_map(|number| [(*number, false), (*number, true)])
            .collect();
        assert_eq!(matches, expected, "outstanding={outstanding:?}");
    }

    async fn wait_for_finish(
        &mut self,
        started: &Entry,
        outstanding: &mut BTreeSet<Uuid>,
        limit: Duration,
    ) -> Result<(), BTreeSet<Uuid>> {
        let Ok(entry) = timeout(limit, self.event(outstanding)).await else {
            return Err(outstanding.clone());
        };
        assert_eq!(
            entry,
            Entry {
                finished: true,
                ..*started
            },
            "outstanding={outstanding:?}"
        );
        assert!(outstanding.remove(&entry.id), "outstanding={outstanding:?}");
        Ok(())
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
    let mut outstanding = BTreeSet::new();
    let publish = async |index: usize, outstanding: &mut BTreeSet<Uuid>| {
        publisher
            .publish(TENANT, groups[index], expected[index])
            .await
            .unwrap();
        assert!(outstanding.insert(expected[index].id()));
    };
    assert_eq!(
        expected
            .map(Envelope::id)
            .into_iter()
            .collect::<BTreeSet<_>>()
            .len(),
        5
    );

    let mut holder = HostProcess::launch(&base, "holder").await;
    broker_counts(&fixture, selected, [0, 0, 1]).await;
    broker_counts(&fixture, other_shard, [0, 0, 1]).await;
    publish(0, &mut outstanding).await;
    assert_eq!(
        holder.next(&outstanding).await,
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
        publish(index, &mut outstanding).await;
    }
    holder.finished(&expected, &[3, 4], &mut outstanding).await;
    broker_counts(&fixture, selected, [0, 2, 2]).await;
    broker_counts(&fixture, other_shard, [0, 0, 2]).await;
    assert!(
        timeout(Duration::from_millis(200), standby.event(&outstanding))
            .await
            .is_err()
    );
    println!(
        "before SIGKILL: outstanding={outstanding:?} held_original={}",
        expected[0].id()
    );

    let exit = holder.kill().await;
    assert_eq!(exit.signal(), Some(9));
    standby.finished(&expected, &[1, 2], &mut outstanding).await;
    assert!(outstanding.is_empty(), "outstanding={outstanding:?}");
    broker_counts(&fixture, selected, [0, 0, 1]).await;
    broker_counts(&fixture, other_shard, [0, 0, 1]).await;
    println!(
        "standby finished exact original {} and follower {} after holder exit={exit}",
        expected[0].id(),
        expected[1].id()
    );

    publish(4, &mut outstanding).await;
    let held = standby.next(&outstanding).await;
    assert_eq!(
        held,
        Entry {
            number: 5,
            id: expected[4].id(),
            finished: false
        }
    );
    broker_counts(&fixture, selected, [0, 1, 1]).await;
    // The child cannot finish until we release its semaphore. Timing out
    // next_line is cancellation-safe, so the same stream can resume below.
    let pending = standby
        .wait_for_finish(&held, &mut outstanding, Duration::from_millis(200))
        .await
        .unwrap_err();
    assert_eq!(pending, BTreeSet::from([held.id]));
    println!("bounded inventory: outstanding={pending:?}");
    standby.commands.write_all(b"release\n").await.unwrap();
    standby
        .wait_for_finish(&held, &mut outstanding, WAIT)
        .await
        .unwrap_or_else(|pending| panic!("outstanding={pending:?}"));
    assert!(outstanding.is_empty(), "outstanding={outstanding:?}");
    broker_counts(&fixture, selected, [0, 0, 1]).await;
    standby.stop().await;
    broker_counts(&fixture, selected, [0, 0, 0]).await;
    broker_counts(&fixture, other_shard, [0, 0, 0]).await;
    publisher.close().await.unwrap();
    connection.close().await.unwrap();
    println!("final inventory: outstanding={outstanding:?}; both child processes joined");
}
