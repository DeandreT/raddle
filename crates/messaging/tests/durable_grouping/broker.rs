//! Confirmed RabbitMQ ingress with PostgreSQL custody before manual ACK.
use super::*;
use futures_util::FutureExt;
use lapin::options::{QueueDeclareOptions, QueueDeleteOptions};
use raddle::transport::Transport;
use raddle_rabbitmq::{Connection, Publisher, Queue, Receiver, Route, Topology};
use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, resume_unwind};
use uuid::Uuid;

pub(super) struct Input {
    pool: PgPool,
    connection: Connection,
    queue: String,
    publisher: Publisher,
    receiver: Receiver,
    deliveries: BTreeMap<Uuid, usize>,
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL and numeric-loopback RADDLE_RABBITMQ_TEST_URI"]
async fn confirmed_mixed_deliveries_share_one_postgres_slot(pool: PgPool) {
    let uri = loopback();
    let connection = Connection::connect(&uri).await.unwrap();
    let queue = format!("mixed-{}", Uuid::new_v4());
    if let Err(failure) = AssertUnwindSafe(exercise(pool, connection, queue.clone()))
        .catch_unwind()
        .await
    {
        // The test can fail with an unacked delivery or a broken channel.
        // Only this run's private queue may be removed unconditionally.
        let cleanup = async {
            let inspector = lapin::Connection::connect(&uri, Default::default()).await?;
            let channel = inspector.create_channel().await?;
            channel
                .queue_delete(queue.as_str().into(), Default::default())
                .await?;
            inspector.close(200, "cleanup".into()).await
        };
        let _ = tokio::time::timeout(TIMEOUT, AssertUnwindSafe(cleanup).catch_unwind()).await;
        resume_unwind(failure);
    }
}

async fn exercise(pool: PgPool, connection: Connection, queue: String) {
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
            alias: "mixed".into(),
            exchange: String::new(),
            routing_key: queue.clone(),
        }])
        .await
        .unwrap();
    let receiver = connection.receiver(&queue, 1).await.unwrap();
    let input = Input {
        pool: pool.clone(),
        connection,
        queue,
        publisher,
        receiver,
        deliveries: BTreeMap::new(),
    };
    mixed(pool, Some(input)).await;
}

fn loopback() -> String {
    let uri = std::env::var("RADDLE_RABBITMQ_TEST_URI").unwrap();
    let authority = uri
        .strip_prefix("amqp://")
        .unwrap()
        .split('/')
        .next()
        .unwrap();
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

impl Input {
    pub(super) async fn deliver(
        &mut self,
        bus: &MessageBus,
        original: &Envelope,
        destination: &str,
    ) {
        self.publisher.publish("mixed", original).await.unwrap();
        let mut held = self.receiver.receive(TIMEOUT).await.unwrap().unwrap();
        assert_eq!(held.decode().unwrap().id(), original.id());
        bus.receive(
            &JsonIngress::new(Default::default()),
            held.native().unwrap().0,
            origin(),
            Utc::now(),
            true,
        )
        .await
        .unwrap();
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM raddle_jobs
            WHERE tenant='trusted' AND message_id=$1 AND destination=$2 AND grouping_domain='orders'")
            .bind(original.id()).bind(destination).fetch_one(&self.pool).await.unwrap();
        assert_eq!(count, 1);
        held.complete().await.unwrap();
        *self.deliveries.entry(original.id()).or_default() += 1;
    }

    pub(super) async fn finish(self) {
        self.receiver.close().await.unwrap();
        self.connection.close().await.unwrap();
        // Closing the consumer returns unacked deliveries. Inspect from a new
        // channel so a successful local ACK call alone cannot pass the test.
        let inspector = lapin::Connection::connect(&loopback(), Default::default())
            .await
            .unwrap();
        let channel = inspector.create_channel().await.unwrap();
        let queue = channel
            .queue_declare(
                self.queue.as_str().into(),
                QueueDeclareOptions {
                    passive: true,
                    durable: true,
                    ..Default::default()
                },
                Default::default(),
            )
            .await
            .unwrap();
        assert_eq!((queue.message_count(), queue.consumer_count()), (0, 0));
        channel
            .queue_delete(
                self.queue.as_str().into(),
                QueueDeleteOptions {
                    if_empty: true,
                    if_unused: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        inspector.close(200, "done".into()).await.unwrap();
        let jobs: Vec<(Uuid, String, String)> =
            sqlx::query_as("SELECT message_id,destination,status FROM raddle_jobs")
                .fetch_all(&self.pool)
                .await
                .unwrap();
        let mut expected = self.deliveries;
        assert_eq!(
            (jobs.len(), expected.len(), expected.values().sum::<usize>()),
            (7, 7, 10)
        );
        for (id, destination, status) in jobs {
            assert_eq!(status, "completed");
            assert_eq!(
                expected.remove(&id),
                Some(if destination == "batch" { 2 } else { 1 })
            );
        }
        let effects: Vec<i32> = sqlx::query_scalar("SELECT id FROM business ORDER BY id")
            .fetch_all(&self.pool)
            .await
            .unwrap();
        assert_eq!(effects, [1, 3, 4, 5, 6, 7]);
    }
}
