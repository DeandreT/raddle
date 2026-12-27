//! Ordinary managed RabbitMQ intake through current inline and buffered endpoints.
#![cfg(feature = "rabbitmq-receive")]
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use lapin::options::QueueDeclareOptions;
use raddle::RuntimeBuilder;
use raddle::transport::Transport;
use raddle::wire::{Envelope, WireMessage};
use raddle_host::{Host, RuntimeMode};
use raddle_messaging::{
    BusBuilder, BusError, JsonIngress, LocalQueue, QueueError, QueueMode, QueueSettings,
    ReceiveIdempotency, TrustedOrigin,
};
use raddle_rabbitmq::{Connection, Queue, Requeue, Route, Topology};
use serde::{Deserialize, Serialize};
use tokio::{
    sync::{Notify, mpsc},
    time,
};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(15);

fn loopback_broker_uri() -> String {
    let uri = std::env::var("RADDLE_RABBITMQ_TEST_URI").unwrap();
    let address = uri.strip_prefix("amqp://").unwrap();
    let authority = address.split('/').next().unwrap();
    let host = authority
        .rsplit('@')
        .next()
        .unwrap()
        .split(':')
        .next()
        .unwrap();
    assert!(host.parse::<std::net::Ipv4Addr>().unwrap().is_loopback());
    uri
}

#[derive(Serialize, Deserialize)]
struct Work(u32);

impl WireMessage for Work {
    const NAME: &'static str = "test.rabbit-ordinary-receive";
    const VERSION: u32 = 1;
}

#[tokio::test]
#[ignore = "requires a disposable numeric-loopback RADDLE_RABBITMQ_TEST_URI"]
async fn ordinary_rabbit_receive_guards_inline_and_buffered_bindings() {
    let uri = loopback_broker_uri();
    let connection = Connection::connect(&uri).await.unwrap();
    let inspector = lapin::Connection::connect(&uri, lapin::ConnectionProperties::default())
        .await
        .unwrap();
    let inspector_channel = inspector.create_channel().await.unwrap();
    let passive = QueueDeclareOptions {
        passive: true,
        durable: true,
        ..Default::default()
    };
    for mode in [QueueMode::Inline, QueueMode::Buffered] {
        let broker_queue = format!("ordinary-receive-{}", Uuid::new_v4());
        let topology = Topology::new(
            [],
            [Queue {
                name: broker_queue.clone(),
                durable: true,
            }],
            [],
        )
        .unwrap();
        connection.declare_topology(&topology).await.unwrap();
        let publisher = connection
            .publisher([Route {
                alias: "orders".into(),
                exchange: String::new(),
                routing_key: broker_queue.clone(),
            }])
            .await
            .unwrap();
        let (local, runner) = LocalQueue::new(QueueSettings {
            mode,
            capacity: 4,
            parallelism: 1,
        })
        .unwrap();
        let (calls, mut observed) = mpsc::unbounded_channel();
        let mut host = Host::with_mode(RuntimeMode::Solo, WAIT).unwrap();
        let handle = host.handle();
        let gate = Arc::new(Notify::new());
        let finish_first = Arc::clone(&gate);
        let retried = Arc::new(AtomicBool::new(false));
        let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
        builder.local("orders", local.clone()).unwrap();
        builder
            .handle::<Work, _, _>("orders", move |Work(number), context| {
                let calls = calls.clone();
                let finish_first = Arc::clone(&finish_first);
                let retried = Arc::clone(&retried);
                async move {
                    assert_eq!(context.origin().tenant(), "shop");
                    calls.send(number).unwrap();
                    match number {
                        1 if mode == QueueMode::Inline => finish_first.notified().await,
                        3 if !retried.swap(true, Ordering::Relaxed) => {
                            return Err(QueueError::Handler);
                        }
                        4 => return Err(QueueError::Cancelled),
                        _ => {}
                    }
                    Ok(())
                }
            })
            .unwrap();
        builder
            .build()
            .rabbit_receive(
                "orders",
                TrustedOrigin::authenticated("shop", "broker", None).unwrap(),
                JsonIngress::new(Default::default()),
                1,
                Some(ReceiveIdempotency::default()),
                |error| {
                    if matches!(error, BusError::Queue(QueueError::Handler)) {
                        Requeue::Yes
                    } else {
                        Requeue::No
                    }
                },
            )
            .unwrap()
            .attach(
                &mut host,
                "rabbit-orders",
                connection.clone(),
                &broker_queue,
                1,
            )
            .unwrap();
        let hosted = tokio::spawn(host.run());
        let original = Envelope::encode(&Work(1)).unwrap();
        publisher.publish("orders", &original).await.unwrap();
        if mode == QueueMode::Inline {
            expect_handler(&mut observed, 1).await;
        }
        publisher.publish("orders", &original).await.unwrap();
        publisher
            .publish("orders", &Envelope::encode(&Work(2)).unwrap())
            .await
            .unwrap();

        let queue_host = if mode == QueueMode::Buffered {
            // Prefetch one prevents the next admission until RabbitMQ sees the
            // preceding ACK, while the queue runner is still unstarted.
            time::timeout(WAIT, async {
                while local.snapshot().buffered < 2 {
                    time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            assert!(matches!(
                observed.try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            ));
            let mut host = Host::new(WAIT).unwrap();
            runner.attach(&mut host, "buffer").unwrap();
            Some((host.handle(), tokio::spawn(host.run())))
        } else {
            // The inline handler has started but has not returned. Prefetch one
            // keeps the two following messages ready at the broker until the ACK.
            let queued = inspector_channel
                .queue_declare(broker_queue.as_str().into(), passive, Default::default())
                .await
                .unwrap();
            assert_eq!((queued.message_count(), queued.consumer_count()), (2, 1));
            gate.notify_one();
            None
        };
        if mode == QueueMode::Buffered {
            expect_handler(&mut observed, 1).await;
        }
        expect_handler(&mut observed, 2).await;
        if mode == QueueMode::Inline {
            let retry = Envelope::encode(&Work(3)).unwrap();
            publisher.publish("orders", &retry).await.unwrap();
            expect_handler(&mut observed, 3).await;
            expect_handler(&mut observed, 3).await;

            let refused = Envelope::encode(&Work(4)).unwrap();
            publisher.publish("orders", &refused).await.unwrap();
            publisher.publish("orders", &refused).await.unwrap();
            publisher
                .publish("orders", &Envelope::encode(&Work(5)).unwrap())
                .await
                .unwrap();
            expect_handler(&mut observed, 4).await;
            expect_handler(&mut observed, 5).await;
        }
        handle.shutdown();
        time::timeout(WAIT, hosted).await.unwrap().unwrap().unwrap();
        if let Some((stop, task)) = queue_host {
            stop.shutdown();
            time::timeout(WAIT, task).await.unwrap().unwrap().unwrap();
        }
        assert!(observed.try_recv().is_err());
        publisher.close().await.unwrap();
    }
    inspector_channel
        .close(200, "fixture complete".into())
        .await
        .unwrap();
    inspector
        .close(200, "fixture complete".into())
        .await
        .unwrap();
    connection.close().await.unwrap();
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL and numeric-loopback RADDLE_RABBITMQ_TEST_URI"]
async fn ordinary_rabbit_receive_settles_after_postgres_inbox_commit(pool: sqlx::PgPool) {
    sqlx::raw_sql(
        "CREATE FUNCTION wait_for_test_commit() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN PERFORM pg_advisory_xact_lock(5669); RETURN NULL; END $$;
         CREATE CONSTRAINT TRIGGER wait_for_test_commit AFTER INSERT ON raddle_jobs
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION wait_for_test_commit();",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut commit_gate = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(5669)")
        .execute(&mut *commit_gate)
        .await
        .unwrap();

    let uri = loopback_broker_uri();
    let connection = Connection::connect(&uri).await.unwrap();
    let inspector = lapin::Connection::connect(&uri, lapin::ConnectionProperties::default())
        .await
        .unwrap();
    let inspector_channel = inspector.create_channel().await.unwrap();
    let queue = format!("ordinary-postgres-{}", Uuid::new_v4());
    let topology = Topology::new(
        [],
        [Queue {
            name: queue.clone(),
            durable: true,
        }],
        [],
    )
    .unwrap();
    connection.declare_topology(&topology).await.unwrap();
    let publisher = connection
        .publisher([Route {
            alias: "orders".into(),
            exchange: String::new(),
            routing_key: queue.clone(),
        }])
        .await
        .unwrap();

    let mut host = Host::new(WAIT).unwrap();
    let handle = host.handle();
    let rejected = Arc::new(AtomicBool::new(false));
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder
        .durable("orders", raddle_postgres::Store::new(pool.clone()))
        .unwrap();
    builder
        .build()
        .rabbit_receive(
            "orders",
            TrustedOrigin::authenticated("shop", "broker", None).unwrap(),
            JsonIngress::new(Default::default()),
            1,
            Some(ReceiveIdempotency::default()),
            {
                let rejected = Arc::clone(&rejected);
                move |_| {
                    rejected.store(true, Ordering::Relaxed);
                    Requeue::No
                }
            },
        )
        .unwrap()
        .attach(&mut host, "durable-orders", connection.clone(), &queue, 1)
        .unwrap();
    let hosted = tokio::spawn(host.run());
    let first = Envelope::encode(&Work(1)).unwrap();
    let neighbor = Envelope::encode(&Work(2)).unwrap();
    publisher.publish("orders", &first).await.unwrap();
    publisher.publish("orders", &first).await.unwrap();
    publisher.publish("orders", &neighbor).await.unwrap();

    // The first delivery is inside COMMIT. With prefetch one, RabbitMQ
    // cannot hand out the duplicate or neighbor before that delivery is ACKed.
    time::timeout(WAIT, async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_locks
                 WHERE locktype = 'advisory' AND database = (SELECT oid FROM pg_database
                 WHERE datname = current_database()) AND classid = 0
                 AND objid = 5669 AND objsubid = 1 AND NOT granted)",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            if waiting {
                break;
            }
            time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let queued = inspector_channel
        .queue_declare(
            queue.as_str().into(),
            QueueDeclareOptions {
                passive: true,
                durable: true,
                ..Default::default()
            },
            Default::default(),
        )
        .await
        .unwrap();
    assert_eq!((queued.message_count(), queued.consumer_count()), (2, 1));
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM raddle_jobs")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 0);
    commit_gate.commit().await.unwrap();

    let stored: Vec<Vec<u8>> = time::timeout(WAIT, async {
        loop {
            let rows: Vec<Vec<u8>> = sqlx::query_scalar(
                "SELECT envelope FROM raddle_jobs
                 WHERE tenant = 'shop' AND destination = 'orders' AND status = 'ready'
                 AND attempts = 0 ORDER BY sequence",
            )
            .fetch_all(&pool)
            .await
            .unwrap();
            if rows.len() >= 2 {
                break rows;
            }
            time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        stored,
        [first.to_vec().unwrap(), neighbor.to_vec().unwrap()]
    );
    assert!(!rejected.load(Ordering::Relaxed));

    handle.shutdown();
    time::timeout(WAIT, hosted).await.unwrap().unwrap().unwrap();
    let mut remaining = connection.receiver(&queue, 1).await.unwrap();
    assert!(
        remaining
            .receive(Duration::from_millis(150))
            .await
            .unwrap()
            .is_none()
    );
    remaining.close().await.unwrap();
    inspector
        .close(200, "fixture complete".into())
        .await
        .unwrap();
    publisher.close().await.unwrap();
    connection.close().await.unwrap();
}

async fn expect_handler(observed: &mut mpsc::UnboundedReceiver<u32>, expected: u32) {
    assert_eq!(
        time::timeout(WAIT, observed.recv()).await.unwrap(),
        Some(expected)
    );
}

#[cfg(feature = "crypto-ingress")]
#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL and numeric-loopback RADDLE_RABBITMQ_TEST_URI"]
async fn managed_missing_key_dead_letters_before_handler_policy(pool: sqlx::PgPool) {
    use std::collections::HashMap;
    use std::sync::atomic::AtomicUsize;

    use raddle::wire::Codecs;
    use raddle_crypto::{
        CryptoError, EncryptionCodec, EncryptionPolicy, KeyId, RotatingKeys, SecretKey, Selection,
    };
    use raddle_postgres::{RetryPolicy, Store, Worker};
    use raddle_rabbitmq::{DeadLetter, QueueOptions, TopologyOptions};

    let connection = Connection::connect(&loopback_broker_uri()).await.unwrap();
    let queue = format!("decoder-{}", Uuid::new_v4());
    let dead = format!("{queue}-dead");
    let queues = [&queue, &dead].map(|name| Queue {
        name: name.clone(),
        durable: true,
    });
    let topology = Topology::new_with_options(
        [],
        queues,
        [],
        TopologyOptions {
            queues: HashMap::from([(
                queue.clone(),
                QueueOptions {
                    dead_letter: Some(DeadLetter {
                        exchange: String::new(),
                        routing_key: Some(dead.clone()),
                    }),
                    ..Default::default()
                },
            )]),
            ..Default::default()
        },
    )
    .unwrap();
    connection.declare_topology(&topology).await.unwrap();
    let publisher = connection
        .publisher([Route {
            alias: "orders".into(),
            exchange: String::new(),
            routing_key: queue.clone(),
        }])
        .await
        .unwrap();

    let configured = RotatingKeys::new(1).unwrap();
    let unknown = RotatingKeys::new(1).unwrap();
    for (keyring, name) in [(&configured, "receiver-key"), (&unknown, "sender-only-key")] {
        keyring
            .insert(
                KeyId::new(name).unwrap(),
                SecretKey::generate().unwrap(),
                true,
            )
            .unwrap();
    }
    let policy = || EncryptionPolicy {
        send: Selection::All,
        receive_required: Selection::All,
    };
    let decoder = EncryptionCodec::new(configured, policy(), Default::default());
    let sender = EncryptionCodec::new(unknown, policy(), Default::default());
    let rejected = sender
        .encode(&Envelope::encode(&Work(1)).unwrap())
        .await
        .unwrap();
    assert!(matches!(
        decoder.decode(&rejected).await,
        Err(CryptoError::KeyUnavailable)
    ));
    let healthy = Envelope::encode(&Work(2)).unwrap();
    let encoded = decoder.encode(&healthy).await.unwrap();

    let store = Store::new(pool.clone());
    let mut host = Host::new(WAIT).unwrap();
    let handle = host.handle();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.durable("orders", store.clone()).unwrap();
    let retries = Arc::new(AtomicUsize::new(0));
    builder
        .build()
        .rabbit_receive(
            "orders",
            TrustedOrigin::authenticated("shop", "broker", None).unwrap(),
            decoder,
            1,
            None,
            {
                let retries = Arc::clone(&retries);
                move |_| {
                    retries.fetch_add(1, Ordering::Relaxed);
                    Requeue::Yes
                }
            },
        )
        .unwrap()
        .attach(&mut host, "protected-orders", connection.clone(), &queue, 1)
        .unwrap();
    let hosted = tokio::spawn(host.run());
    publisher.publish("orders", &rejected).await.unwrap();
    publisher.publish("orders", &encoded).await.unwrap();

    let mut dead = connection.receiver(&dead, 1).await.unwrap();
    let mut held = dead.receive(WAIT).await.unwrap().unwrap();
    assert_eq!(held.native().unwrap().0, rejected.to_vec().unwrap());
    held.complete().await.unwrap();
    let only_job = time::timeout(WAIT, async {
        loop {
            let rows: Vec<(String, Vec<u8>)> =
                sqlx::query_as("SELECT tenant,envelope FROM raddle_jobs")
                    .fetch_all(&pool)
                    .await
                    .unwrap();
            if !rows.is_empty() {
                break rows;
            }
            time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(only_job, [("shop".into(), healthy.to_vec().unwrap())]);

    sqlx::query("CREATE TABLE effects (value integer NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let mut worker = Worker::new(store, RetryPolicy::default());
    worker
        .handle::<Work, _>("orders", Codecs::default(), |Work(value), scope| {
            Box::pin(async move {
                sqlx::query("INSERT INTO effects VALUES ($1)")
                    .bind(value as i32)
                    .execute(scope.connection())
                    .await
                    .unwrap();
                Ok(())
            })
        })
        .unwrap();
    assert_eq!(worker.run_once(8).await.unwrap(), 1);
    assert_eq!(
        sqlx::query_scalar::<_, i32>("SELECT value FROM effects")
            .fetch_all(&pool)
            .await
            .unwrap(),
        [2]
    );
    assert_eq!(retries.load(Ordering::Relaxed), 0);
    assert!(
        dead.receive(Duration::from_millis(150))
            .await
            .unwrap()
            .is_none()
    );
    handle.shutdown();
    time::timeout(WAIT, hosted).await.unwrap().unwrap().unwrap();
    dead.close().await.unwrap();
    publisher.close().await.unwrap();
    connection.close().await.unwrap();
}
