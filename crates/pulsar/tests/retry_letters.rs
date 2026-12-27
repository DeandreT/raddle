//! Broker-observed delayed retry letters and a terminal diagnostic copy.
#![allow(clippy::unwrap_used)]

use std::collections::BTreeMap;
use std::time::{Duration, Instant, UNIX_EPOCH};

use futures_util::StreamExt;
use pulsar::{Pulsar, TokioExecutor, consumer::ConsumerOptions};
use raddle::wire::{Envelope, WireMessage};
use raddle_pulsar::{
    Connection, Error, Failure, InitialPosition, RetryDelivery, RetryLetters, RetryReceiver,
    RetrySubscription, Topic,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(10);
const DELAYS: [Duration; 2] = [Duration::from_secs(3), Duration::from_secs(2)];

#[derive(Deserialize, Serialize)]
struct Work(u32);

impl WireMessage for Work {
    const NAME: &'static str = "test.pulsar-retry-work";
    const VERSION: u32 = 1;
}

async fn next(receiver: &mut RetryReceiver) -> RetryDelivery<'_> {
    receiver.receive(WAIT).await.unwrap().unwrap()
}

async fn apply_message_limit(client: &reqwest::Client, endpoint: &url::Url, bytes: u32) {
    client
        .post(endpoint.clone())
        .json(&bytes)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let actual: u32 = client
        .get(endpoint.clone())
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(actual, bytes);
}

#[test]
#[ignore = "requires a disposable loopback Pulsar broker with strict delayed delivery"]
fn retry_letters_survive_reopen_and_exhaust_into_one_native_diagnostic_copy() {
    // The unoptimized fixture combines several native SDK and admin HTTP futures.
    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(exercise_retry_letters());
        })
        .unwrap()
        .join()
        .unwrap();
}

async fn exercise_retry_letters() {
    let uri = std::env::var("RADDLE_PULSAR_TEST_URI").unwrap();
    let parsed = url::Url::parse(&uri).unwrap();
    assert_eq!(parsed.scheme(), "pulsar");
    assert_eq!(parsed.host_str(), Some("127.0.0.1"));
    let namespace = std::env::var("RADDLE_PULSAR_TEST_NAMESPACE").unwrap();
    assert!(namespace.starts_with("public/raddle-native-fixture-"));
    let admin = url::Url::parse(&std::env::var("RADDLE_PULSAR_TEST_ADMIN_URL").unwrap()).unwrap();
    assert_eq!(admin.scheme(), "http");
    assert_eq!(admin.host_str(), Some("127.0.0.1"));
    let management = reqwest::Client::builder()
        .no_proxy()
        .timeout(WAIT)
        .build()
        .unwrap();
    let connection = Connection::connect(&uri).await.unwrap();
    let observer = Pulsar::builder(&uri, TokioExecutor).build().await.unwrap();
    for mode in [RetrySubscription::Shared, RetrySubscription::KeyShared] {
        let suffix = Uuid::new_v4().simple();
        let topic =
            |kind| Topic::try_new(&format!("persistent://{namespace}/{kind}-{suffix}")).unwrap();
        let source = topic("source");
        let retry = topic("retry");
        let dead = topic("dead");
        let plan = || {
            RetryLetters::new(source.clone(), retry.clone(), dead.clone(), DELAYS.to_vec()).unwrap()
        };
        let open =
            || connection.retry_letter_receiver(plan(), "work", InitialPosition::Earliest, mode);
        let mut receiver = open().await.unwrap();
        let publisher = connection.publisher("source", &source).await.unwrap();
        let mut inspect = observer
            .consumer()
            .with_topic(dead.as_str())
            .with_subscription("observer")
            .with_options(
                ConsumerOptions::default()
                    .with_initial_position(pulsar::consumer::InitialPosition::Earliest),
            )
            .build::<Vec<u8>>()
            .await
            .unwrap();
        let deny_terminal = mode == RetrySubscription::Shared;
        let limit = admin
            .join(&format!(
                "/admin/v2/persistent/{namespace}/dead-{suffix}/maxMessageSize"
            ))
            .unwrap();
        if deny_terminal {
            apply_message_limit(&management, &limit, 64).await;
        }
        let failed = Envelope::encode(&Work(11)).unwrap();
        let sibling = Envelope::encode(&Work(19)).unwrap();
        let failed_at = UNIX_EPOCH + Duration::from_secs(1_750_000_000);
        let stack = "α".repeat(8500);
        let cause = || Failure {
            exception_type: "FixtureFailure",
            message: "retry fixture",
            stack: &stack,
            failed_at,
        };
        let encoded = failed.to_vec().unwrap();
        publisher
            .publish_native(
                "source",
                &encoded,
                Some("failed-key"),
                &BTreeMap::from([
                    ("application".into(), "preserved".into()),
                    ("attempts".into(), "88".into()),
                    ("original-destination".into(), "claimed-elsewhere".into()),
                ]),
            )
            .await
            .unwrap();

        let held = next(&mut receiver).await;
        assert_eq!(held.attempt().unwrap(), 1);
        assert_eq!(held.message().decode().unwrap().id(), failed.id());
        let first_at = Instant::now();
        let scheduled = held.fail(cause()).await.unwrap();
        assert_eq!(scheduled.next_attempt, Some(2));
        assert!(scheduled.source_ack_queued);
        publisher
            .publish_keyed("source", &sibling, "sibling-key")
            .await
            .unwrap();
        let healthy = next(&mut receiver).await;
        assert_eq!(healthy.message().decode().unwrap().id(), sibling.id());
        healthy.into_held().complete().await.unwrap();
        receiver.close().await.unwrap();

        let mut receiver = open().await.unwrap();
        let resumed = next(&mut receiver).await;
        assert_eq!(resumed.attempt().unwrap(), 2);
        assert_eq!(resumed.message().decode().unwrap().id(), failed.id());
        assert!(first_at.elapsed() >= DELAYS[0]);
        let second_at = Instant::now();
        let scheduled = resumed.fail(cause()).await.unwrap();
        assert_eq!(scheduled.next_attempt, Some(3));
        assert!(scheduled.source_ack_queued);
        let last = next(&mut receiver).await;
        assert_eq!(last.attempt().unwrap(), 3);
        assert_eq!(last.message().decode().unwrap().id(), failed.id());
        assert!(second_at.elapsed() >= DELAYS[1]);
        let terminal = if deny_terminal {
            let retry_id = last.message().message_id();
            assert!(matches!(last.fail(cause()).await, Err(Error::Broker)));
            assert!(
                tokio::time::timeout(Duration::from_millis(400), inspect.next())
                    .await
                    .is_err()
            );
            receiver.close().await.unwrap();
            apply_message_limit(&management, &limit, 64 * 1024).await;
            receiver = open().await.unwrap();
            let retained = next(&mut receiver).await;
            assert_eq!(retained.attempt().unwrap(), 3);
            assert_eq!(retained.message().message_id(), retry_id);
            assert_eq!(retained.message().decode().unwrap().id(), failed.id());
            println!(
                "terminal broker refused oversized copy; reopened the same unsettled retry ID after repair"
            );
            retained.fail(cause()).await.unwrap()
        } else {
            last.fail(cause()).await.unwrap()
        };
        assert_eq!(terminal.next_attempt, None);
        assert!(terminal.source_ack_queued);
        let copy = tokio::time::timeout(WAIT, inspect.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(copy.payload.data, encoded);
        let meta = copy.metadata();
        assert_eq!(meta.partition_key.as_deref(), Some("failed-key"));
        let fields: BTreeMap<_, _> = meta
            .properties
            .iter()
            .map(|prop| (prop.key.as_str(), prop.value.as_str()))
            .collect();
        assert_eq!(fields["attempts"], "3");
        assert_eq!(fields["original-destination"], source.as_str());
        assert_eq!(fields["application"], "preserved");
        assert_eq!(fields["exception-type"], "FixtureFailure");
        assert_eq!(fields["exception-message"], "retry fixture");
        assert_eq!(fields["exception-stack"], "α".repeat(8192));
        assert_eq!(fields["failed-at"], "1750000000000");
        inspect.ack(&copy).await.unwrap();
        assert!(
            receiver
                .receive(Duration::from_millis(400))
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(400), inspect.next())
                .await
                .is_err()
        );
        inspect.close().await.unwrap();
        receiver.close().await.unwrap();
        publisher.close().await.unwrap();
    }
    println!(
        "Shared and Key_Shared: distinct broker delay floors, original after reopen, neighbor progress, three attempts, one raw DLQ copy with diagnostics"
    );
}
