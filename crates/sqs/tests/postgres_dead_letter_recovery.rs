//! Native SQS redrive custody and tenant-scoped replay against local fixtures.
#![cfg(feature = "postgres-recovery")]
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use aws_sdk_sqs::config::{Credentials, Region};
use aws_sdk_sqs::types::{MessageAttributeValue, QueueAttributeName};
use aws_sdk_sqs::{Client, Config};
use chrono::Utc;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_host::{Host, RestartPolicy, RuntimeMode};
use raddle_postgres::{DeadLetterQuery, HandlerFailure, RetryPolicy, Store, Worker};
use raddle_sqs::{
    PostgresRecoveryBinding, Queue, QueueDefinition, QueueName, ReceiveSettings, Receiver, Redrive,
    Timing, Topology, attach_postgres_dead_letter_recovery,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::time::{sleep, timeout};

const WAIT: Duration = Duration::from_secs(10);

#[derive(Serialize, Deserialize)]
struct Order(i32);

impl WireMessage for Order {
    const NAME: &'static str = "test.sqs.native-redrive-replay";
    const VERSION: u32 = 1;
}

fn client() -> Client {
    let endpoint = std::env::var("RADDLE_FLOCI_ENDPOINT").unwrap();
    let url = url::Url::parse(&endpoint).unwrap();
    assert_eq!(url.scheme(), "http");
    assert_eq!(url.host_str(), Some("127.0.0.1"));
    assert!(url.port().is_some() && url.path() == "/");
    assert!(
        url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
    );
    Client::from_conf(
        Config::builder()
            .behavior_version_latest()
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new(
                "000000000000",
                "fixture",
                None,
                None,
                "raddle-floci",
            ))
            .endpoint_url(endpoint)
            .build(),
    )
}

async fn seed(client: &Client, queue: &Queue, value: i32) -> Envelope {
    let original = Envelope::encode(&Order(value))
        .unwrap()
        .with_header("tenant-id".into(), "foreign".into())
        .unwrap();
    client
        .send_message()
        .queue_url(queue.url())
        .message_body(String::from_utf8(original.to_vec().unwrap()).unwrap())
        .message_attributes(
            "exception-type",
            MessageAttributeValue::builder()
                .data_type("String")
                .string_value("FixtureRejection")
                .build()
                .unwrap(),
        )
        .message_attributes(
            "exception-message",
            MessageAttributeValue::builder()
                .data_type("String")
                .string_value("native redrive fixture")
                .build()
                .unwrap(),
        )
        .send()
        .await
        .unwrap();
    original
}

async fn queue_depth(client: &Client, queue: &Queue) -> (u32, u32) {
    let result = client
        .get_queue_attributes()
        .queue_url(queue.url())
        .attribute_names(QueueAttributeName::ApproximateNumberOfMessages)
        .attribute_names(QueueAttributeName::ApproximateNumberOfMessagesNotVisible)
        .send()
        .await
        .unwrap();
    let attributes = result.attributes().unwrap();
    (
        attributes[&QueueAttributeName::ApproximateNumberOfMessages]
            .parse()
            .unwrap(),
        attributes[&QueueAttributeName::ApproximateNumberOfMessagesNotVisible]
            .parse()
            .unwrap(),
    )
}

#[tokio::test]
#[ignore = "requires disposable local Floci and PostgreSQL"]
async fn configured_host_recovers_native_redrive_before_deleting_and_replays_for_the_bound_tenant()
{
    let client = client();
    let topology = Topology::new(client.clone(), Timing::default());
    let dead = topology
        .declare(QueueDefinition::new(
            QueueName::new("selected-errors").unwrap(),
        ))
        .await
        .unwrap();
    let neighbor = topology
        .declare(QueueDefinition::new(
            QueueName::new("configured-only-errors").unwrap(),
        ))
        .await
        .unwrap();
    let attributes = topology
        .attributes(&dead, vec![QueueAttributeName::QueueArn])
        .await
        .unwrap();
    let mut definition = QueueDefinition::new(QueueName::new("orders").unwrap());
    definition.redrive = Some(Redrive {
        target_arn: attributes[&QueueAttributeName::QueueArn].clone(),
        max_receives: 2,
    });
    let source = topology.declare(definition).await.unwrap();
    let original = seed(&client, &source, 17).await;
    let unselected = seed(&client, &neighbor, 23).await;
    let settings = ReceiveSettings {
        wait_seconds: 0,
        ..Default::default()
    };
    let mut receiver = Receiver::new(client.clone(), source.clone(), settings.clone()).unwrap();
    for count in 1..=2 {
        let mut delivery = receiver.receive().await.unwrap().remove(0);
        assert_eq!(delivery.receive_count(), Some(count));
        assert_eq!(delivery.envelope().unwrap().id(), original.id());
        receiver.retry_after(&mut delivery, 0).await.unwrap();
    }
    assert!(receiver.receive().await.unwrap().is_empty());

    let pool = PgPool::connect(&std::env::var("DATABASE_URL").unwrap())
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let mut gate = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE raddle_jobs IN SHARE MODE")
        .execute(&mut *gate)
        .await
        .unwrap();
    let mut host = Host::with_mode(RuntimeMode::Solo, Duration::from_secs(20)).unwrap();
    attach_postgres_dead_letter_recovery(
        &mut host,
        "redrive-store",
        RestartPolicy::NEVER,
        client.clone(),
        dead.clone(),
        store.clone(),
        PostgresRecoveryBinding {
            source: "owned-redrive".into(),
            tenant: "owner".into(),
            destination: "orders".into(),
        },
    )
    .unwrap();
    let handle = host.handle();
    let task = tokio::spawn(host.run());
    timeout(WAIT, async {
        while queue_depth(&client, &dead).await.1 != 1 {
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    let query = DeadLetterQuery {
        limit: 3,
        after: 0,
        destination: Some("orders".into()),
        contract: None,
        error_code: None,
    };
    assert!(
        store
            .search_dead_letters("owner", &query)
            .await
            .unwrap()
            .items
            .is_empty()
    );
    assert_eq!(queue_depth(&client, &dead).await.1, 1);
    gate.commit().await.unwrap();
    timeout(WAIT, async {
        loop {
            if queue_depth(&client, &dead).await == (0, 0) {
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    handle.shutdown();
    timeout(WAIT, task).await.unwrap().unwrap().unwrap();

    let records = store
        .search_dead_letters("owner", &query)
        .await
        .unwrap()
        .items;
    assert_eq!(records.len(), 1);
    let job = &records[0];
    assert_eq!(job.envelope.to_vec().unwrap(), original.to_vec().unwrap());
    let diagnostics = store
        .recovered_dead_letter_diagnostics("owner", job.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(diagnostics["exception-type"], "FixtureRejection");
    assert_eq!(diagnostics["exception-message"], "native redrive fixture");
    assert!(
        store
            .search_dead_letters("foreign", &query)
            .await
            .unwrap()
            .items
            .is_empty()
    );
    assert!(
        !store
            .replay_dead_letter_bounded("foreign", job.id, "operator", "repair", Utc::now())
            .await
            .unwrap()
    );
    let mut other = Receiver::new(client, neighbor.clone(), settings).unwrap();
    assert_eq!(
        other
            .receive()
            .await
            .unwrap()
            .remove(0)
            .envelope()
            .unwrap()
            .id(),
        unselected.id()
    );
    assert!(
        store
            .replay_dead_letter_bounded("owner", job.id, "operator", "repair", Utc::now())
            .await
            .unwrap()
    );
    assert!(
        !store
            .replay_dead_letter_bounded("owner", job.id, "operator", "repair", Utc::now())
            .await
            .unwrap()
    );

    sqlx::query("CREATE TABLE sqs_recovery_effect(tenant text, value int)")
        .execute(&pool)
        .await
        .unwrap();
    let mut worker = Worker::new(store, RetryPolicy::default());
    worker
        .handle::<Order, _>("orders", Codecs::default(), |Order(value), scope| {
            Box::pin(async move {
                let tenant = scope.tenant().ok_or(HandlerFailure::Reject)?.to_owned();
                sqlx::query("INSERT INTO sqs_recovery_effect VALUES ($1,$2)")
                    .bind(tenant)
                    .bind(value)
                    .execute(scope.connection())
                    .await
                    .map_err(|_| HandlerFailure::Retry)?;
                Ok(())
            })
        })
        .unwrap();
    assert_eq!(worker.run_once(4).await.unwrap(), 1);
    let effects: Vec<(String, i32)> =
        sqlx::query_as("SELECT tenant,value FROM sqs_recovery_effect")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(effects, [("owner".into(), 17)]);
    println!(
        "native_redrive=true retained_before_commit=true deleted_after_commit=true neighbor_untouched=true trusted_replay_effects=1 joined=true"
    );
    for queue in [source, dead, neighbor] {
        topology.delete(&queue).await.unwrap();
    }
    pool.close().await;
}
