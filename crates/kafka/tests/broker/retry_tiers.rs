use std::sync::Arc;

use chrono::Utc;
use raddle_kafka::{Failure, RetryListener, RetryPlacement, RetryPlan};
use serde_json::Value;

use super::*;

async fn next_eligible(listener: &mut RetryListener) -> Received {
    tokio::time::timeout(Duration::from_secs(40), async {
        loop {
            if let Some(record) = listener.receive().await.unwrap() {
                return record;
            }
        }
    })
    .await
    .unwrap()
}

fn state(record: &Received) -> Value {
    let headers = record.message().headers().unwrap();
    let footer = headers.iter().last().unwrap();
    assert_eq!(footer.key, "raddle-retry-state");
    serde_json::from_slice(footer.value.unwrap()).unwrap()
}

fn failure() -> Failure<'static> {
    Failure {
        exception_type: "Retryable",
        message: "fixture handler failure",
        stack: "fixture stack",
        failed_at: Utc::now(),
        attempts: 1,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated Kafka 4 via RADDLE_KAFKA_TEST_BROKERS"]
async fn retry_floors_survive_reopen_and_two_tiers_allow_only_three_total_attempts() {
    let input = name("retry-plan");
    let dead = name("retry-dead");
    let plan = Arc::new(
        RetryPlan::new(
            input.clone(),
            &[Duration::from_secs(20), Duration::from_secs(5)],
            dead.clone(),
            "Retryable",
        )
        .unwrap(),
    );
    let tiers: Vec<_> = plan.retry_topics().cloned().collect();
    assert!(tiers[0].as_str().ends_with(".retry.20s"));
    assert!(tiers[1].as_str().ends_with(".retry.5s"));
    let specs: Vec<_> = [&input, &tiers[0], &tiers[1], &dead]
        .into_iter()
        .map(|topic| TopicSpec::managed(topic.clone(), 1, 1).unwrap())
        .collect();
    let admin = Admin::connect(&settings()).await.unwrap();
    let created = admin.declare(&specs).await.unwrap();
    assert_eq!(created.len(), specs.len());
    for resource in created {
        assert_eq!(
            resource.result,
            Ok(TopologyOutcome::Created),
            "{}",
            resource.topic.as_str()
        );
    }
    let group = Uuid::new_v4();
    let subscription = |topic: &Topic| {
        ConsumerSettings::try_new(
            format!("retry-plan-{group}-{}", topic.as_str()),
            vec![topic.clone()],
            Membership::Classic,
            None,
            CommitStrategy::PerMessage,
        )
        .unwrap()
        .from_beginning()
    };
    let tier_settings = || {
        ClientSettings::try_new(
            config(),
            Limits {
                max_pending: 1,
                deadline: Duration::from_secs(20),
                ..Limits::default()
            },
        )
        .unwrap()
    };
    assert!(matches!(
        plan.connect(
            settings(),
            subscription(&input),
            RetryPlacement::TenantCluster
        )
        .await,
        Err(Error::Configuration)
    ));
    let mut source = plan
        .connect(
            settings(),
            subscription(&input),
            RetryPlacement::DefaultCluster,
        )
        .await
        .unwrap();
    let mut first = plan
        .connect(
            tier_settings(),
            subscription(&tiers[0]),
            RetryPlacement::DefaultCluster,
        )
        .await
        .unwrap();
    let mut second = plan
        .connect(
            tier_settings(),
            subscription(&tiers[1]),
            RetryPlacement::DefaultCluster,
        )
        .await
        .unwrap();
    let publisher = Publisher::connect(settings(), route(&input)).await.unwrap();
    let locals = [
        Envelope::encode(&Input(10)).unwrap(),
        Envelope::encode(&Input(20)).unwrap(),
        Envelope::encode(&Input(30)).unwrap(),
    ];
    let original_header =
        Header::try_new("raddle-retry-state", Some(b"foreign-content".to_vec())).unwrap();
    for original in &locals {
        publisher
            .publish_record(
                "input",
                Record::value(
                    Some(b"binary\0key"),
                    &original.to_vec().unwrap(),
                    std::slice::from_ref(&original_header),
                ),
            )
            .await
            .unwrap();
    }
    let mut attempts = BTreeMap::new();
    let mut first_failure = BTreeMap::new();
    for original in &locals[..2] {
        let mut record = next_eligible(&mut source).await;
        let decoded =
            Envelope::from_slice(record.message().payload().unwrap(), Default::default()).unwrap();
        assert_eq!(decoded.id(), original.id());
        attempts.insert(decoded.id(), 1);
        let cause = failure();
        first_failure.insert(decoded.id(), cause.failed_at.timestamp_millis());
        assert_eq!(
            source
                .handoff(&mut record, cause)
                .await
                .unwrap()
                .unwrap()
                .settlement,
            Ok(Settlement::Committed)
        );
    }
    let mut neighbor = next_eligible(&mut source).await;
    assert_eq!(
        neighbor.message().payload().unwrap(),
        locals[2].to_vec().unwrap()
    );
    assert!(
        source
            .handoff(
                &mut neighbor,
                Failure {
                    exception_type: "DifferentFailure",
                    ..failure()
                }
            )
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        source.complete(&neighbor).await.unwrap(),
        Settlement::Committed
    );

    // The first tier has actually fetched a held delivery but does not surface
    // it to the handler early. Close with that original pending.
    tokio::time::timeout(Duration::from_secs(14), async {
        while first.waiting() == 0 {
            assert!(first.receive().await.unwrap().is_none());
        }
    })
    .await
    .unwrap();
    assert!(first.receive().await.unwrap().is_none());
    first.shutdown().await.unwrap();
    let mut first = plan
        .connect(
            tier_settings(),
            subscription(&tiers[0]),
            RetryPlacement::DefaultCluster,
        )
        .await
        .unwrap();
    for _ in 0..2 {
        let mut record = next_eligible(&mut first).await;
        let decoded =
            Envelope::from_slice(record.message().payload().unwrap(), Default::default()).unwrap();
        let first_ms = first_failure[&decoded.id()];
        let metadata = state(&record);
        assert_eq!(metadata["first_failure_ms"], first_ms);
        assert!(Utc::now().timestamp_millis() >= first_ms + 20_000);
        *attempts.get_mut(&decoded.id()).unwrap() += 1;
        assert_eq!(
            first
                .handoff(&mut record, failure())
                .await
                .unwrap()
                .unwrap()
                .settlement,
            Ok(Settlement::Committed)
        );
    }
    for _ in 0..2 {
        let mut record = next_eligible(&mut second).await;
        let envelope =
            Envelope::from_slice(record.message().payload().unwrap(), Default::default()).unwrap();
        let metadata = state(&record);
        assert_eq!(metadata["first_failure_ms"], first_failure[&envelope.id()]);
        let ready_at = metadata["due_ms"].as_i64().unwrap();
        assert!(Utc::now().timestamp_millis() >= ready_at);
        assert!(ready_at >= first_failure[&envelope.id()] + 25_000);
        *attempts.get_mut(&envelope.id()).unwrap() += 1;
        if envelope.id() == locals[0].id() {
            assert_eq!(
                second.complete(&record).await.unwrap(),
                Settlement::Committed
            );
        } else {
            assert_eq!(envelope.id(), locals[1].id());
            assert_eq!(
                second
                    .handoff(&mut record, failure())
                    .await
                    .unwrap()
                    .unwrap()
                    .settlement,
                Ok(Settlement::Committed)
            );
        }
    }
    assert_eq!(
        attempts,
        BTreeMap::from([(locals[0].id(), 3), (locals[1].id(), 3)])
    );
    assert!(second.receive().await.unwrap().is_none());
    source.shutdown().await.unwrap();
    first.shutdown().await.unwrap();
    second.shutdown().await.unwrap();
    publisher.shutdown().await.unwrap();

    let observer: BaseConsumer = config()
        .set("group.id", format!("retry-plan-observer-{group}"))
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    let mut assignment = TopicPartitionList::new();
    assignment
        .add_partition_offset(dead.as_str(), 0, Offset::Beginning)
        .unwrap();
    observer.assign(&assignment).unwrap();
    let copied = observer.poll(Duration::from_secs(10)).unwrap().unwrap();
    assert_eq!(copied.payload().unwrap(), locals[1].to_vec().unwrap());
    assert_eq!(copied.key(), Some(b"binary\0key".as_slice()));
    let headers = copied.headers().unwrap();
    assert_eq!(headers.count(), 10);
    assert_eq!(headers.get(0).value, original_header.value());
    assert!(
        headers
            .iter()
            .any(|header| header.key == "attempts" && header.value == Some(b"3"))
    );
    assert!(
        headers
            .iter()
            .any(|header| header.key == "original-destination"
                && header.value == Some(input.as_str().as_bytes()))
    );
    assert!(
        headers
            .iter()
            .any(|header| header.key == "original-offset" && header.value == Some(b"1"))
    );
    drop(copied);
    assert_eq!(
        observer
            .fetch_watermarks(dead.as_str(), 0, Duration::from_secs(10))
            .unwrap(),
        (0, 1)
    );
    drop(observer);
    admin.delete_managed(&specs).await.unwrap();
    admin.shutdown().await.unwrap();
    println!(
        "two retry floors survived consumer reopen; source neighbor progressed; first original succeeded on third attempt and only exhausted original landed in the DLQ"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated Kafka 4 via RADDLE_KAFKA_TEST_BROKERS"]
async fn only_failed_first_middle_last_members_reach_retry_and_dead_letter() {
    let input = name("members");
    let dead = name("members-dead");
    let plan = Arc::new(
        RetryPlan::new(
            input.clone(),
            &[Duration::from_secs(1)],
            dead.clone(),
            "Retryable",
        )
        .unwrap(),
    );
    let tier = plan.retry_topics().next().unwrap();
    let specs = [&input, tier, &dead].map(|t| TopicSpec::managed(t.clone(), 1, 1).unwrap());
    let admin = Admin::connect(&settings()).await.unwrap();
    for result in admin.declare(&specs).await.unwrap() {
        assert_eq!(result.result, Ok(TopologyOutcome::Created));
    }
    let group = Uuid::new_v4().to_string();
    let subscription = |topic: &Topic| {
        ConsumerSettings::try_new(
            &group,
            vec![topic.clone()],
            Membership::Classic,
            None,
            CommitStrategy::PerMessage,
        )
        .unwrap()
        .from_beginning()
    };
    let mut source = plan
        .connect(
            settings(),
            subscription(&input),
            RetryPlacement::DefaultCluster,
        )
        .await
        .unwrap();
    let publisher = Publisher::connect(settings(), route(&input)).await.unwrap();
    let mut originals = Vec::new();
    for value in 0..9 {
        let bytes = Envelope::encode(&Input(value)).unwrap().to_vec().unwrap();
        let ack = publisher
            .publish_record("input", Record::value(Some(b"members"), &bytes, &[]))
            .await
            .unwrap();
        assert_eq!((ack.partition, ack.offset), (0, i64::from(value)));
        originals.push(bytes);
    }
    publisher.shutdown().await.unwrap();

    // Give the three source failures one retry floor so eligibility preserves delivery order.
    let source_failure = failure();

    // Three caller-held windows. Select failures by typed content, not by position.
    for (window, expected) in originals.chunks_exact(3).enumerate() {
        let mut batch = Vec::new();
        for (member, bytes) in expected.iter().enumerate() {
            let record = next_eligible(&mut source).await;
            let msg = record.message();
            assert_eq!(
                (msg.topic(), msg.partition(), msg.offset()),
                (input.as_str(), 0, (window * 3 + member) as i64)
            );
            assert_eq!(msg.payload(), Some(bytes.as_slice()));
            batch.push(record);
        }
        let mut failed = None;
        for (member, record) in batch.iter().enumerate() {
            let msg = record.message();
            let envelope =
                Envelope::from_slice(msg.payload().unwrap(), Default::default()).unwrap();
            let value = envelope.decode::<Input>().unwrap().0;
            assert_eq!(value as usize, window * 3 + member);
            if value.is_multiple_of(4) {
                assert!(failed.replace((member, msg.offset())).is_none());
            } else {
                let outcome = source.complete(record).await.unwrap();
                assert_eq!(
                    outcome,
                    if failed.is_some() {
                        Settlement::Deferred
                    } else {
                        Settlement::Committed
                    }
                );
            }
        }
        let offset = (window * 4) as i64;
        let (member, failed_offset) = failed.unwrap();
        assert_eq!((member, failed_offset), (window, offset));
        assert_eq!(
            custody::committed(&group, &input, 0).await,
            (offset > 0).then_some(offset)
        );
        let copy = source
            .handoff(&mut batch[member], source_failure)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(copy.publication.offset, window as i64);
        assert_eq!(copy.settlement, Ok(Settlement::Committed));
        assert_eq!(
            custody::committed(&group, &input, 0).await,
            Some((window as i64 + 1) * 3)
        );
    }
    source.shutdown().await.unwrap();

    let mut retry = plan
        .connect(
            settings(),
            subscription(tier),
            RetryPlacement::DefaultCluster,
        )
        .await
        .unwrap();
    for (index, offset) in [0_usize, 4, 8].into_iter().enumerate() {
        let mut record = next_eligible(&mut retry).await;
        assert_eq!(record.message().offset(), index as i64);
        assert_eq!(
            record.message().payload(),
            Some(originals[offset].as_slice())
        );
        let metadata = state(&record);
        assert_eq!(metadata["origin"]["topic"], input.as_str());
        assert_eq!(metadata["origin"]["partition"], 0);
        assert_eq!(metadata["origin"]["offset"], offset);
        assert_eq!(metadata["stage"], 1);
        let copy = retry
            .handoff(&mut record, failure())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(copy.publication.offset, index as i64);
        assert_eq!(copy.settlement, Ok(Settlement::Committed));
    }
    assert_eq!(custody::committed(&group, tier, 0).await, Some(3));
    retry.shutdown().await.unwrap();

    let observer: BaseConsumer = config()
        .set("group.id", format!("members-observer-{group}"))
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    for topic in [tier, &dead] {
        assert_eq!(
            observer
                .fetch_watermarks(topic.as_str(), 0, Duration::from_secs(10))
                .unwrap(),
            (0, 3)
        );
    }
    let mut assignment = TopicPartitionList::new();
    assignment
        .add_partition_offset(dead.as_str(), 0, Offset::Beginning)
        .unwrap();
    observer.assign(&assignment).unwrap();
    for offset in [0_usize, 4, 8] {
        let copy = observer.poll(Duration::from_secs(10)).unwrap().unwrap();
        assert_eq!(copy.payload(), Some(originals[offset].as_slice()));
        assert_eq!(copy.key(), Some(b"members".as_slice()));
        let headers: BTreeMap<_, _> = copy
            .headers()
            .unwrap()
            .iter()
            .map(|h| (h.key, std::str::from_utf8(h.value.unwrap()).unwrap()))
            .collect();
        assert_eq!(headers["original-destination"], input.as_str());
        assert_eq!(headers["original-partition"], "0");
        assert_eq!(headers["original-offset"], offset.to_string());
        assert_eq!(headers["attempts"], "2");
    }
    drop(observer);
    let deleted = admin.delete_managed(&specs).await.unwrap();
    assert_eq!(deleted.len(), specs.len());
    for (outcome, spec) in deleted.iter().zip(&specs) {
        assert_eq!(&outcome.topic, spec.topic());
        assert_eq!(outcome.result, Ok(TopologyOutcome::Deleted));
    }
    admin.shutdown().await.unwrap();
}
