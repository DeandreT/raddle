use super::*;
use raddle_policies::{FailureDisposition, UnknownMessageHandler, UnknownMessageOptions};

impl raddle::Request for Unmetered {
    type Reply = ();
    type Error = TypedFailure;
}

#[tokio::test]
async fn no_handler_reader_requires_opt_in_and_rejects_mismatched_provenance() {
    use raddle_policies::{Direction, DriverError, InMemoryEndpoint};
    let mut queue = InMemoryEndpoint::new("incoming", Direction::Handling, 2).unwrap();
    let mut handler = UnknownMessageHandler::new(Default::default(), Default::default()).unwrap();
    let first = Envelope::encode(&Unmetered).unwrap();
    let mut raw = first.to_vec().unwrap();
    raw.extend_from_slice(b"\t ");
    queue.enqueue(MemoryDelivery::new(first)).unwrap();
    queue
        .handle_unknown(&mut handler, &raw, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(handler.records()[0].original_bytes(), raw);
    assert!(handler.tracking_limits().is_none());
    let reader = handler.no_handlers();
    assert!(reader.snapshot().is_empty());
    let second = Envelope::encode(&Unmetered).unwrap();
    queue.enqueue(MemoryDelivery::new(second.clone())).unwrap();
    assert!(matches!(
        queue
            .handle_next_unknown(&mut handler, Some(&raw), Duration::ZERO)
            .await,
        Err(DriverError::Invalid)
    ));
    assert!(reader.snapshot().is_empty());
    assert_eq!(
        queue.next_ready(Duration::ZERO).unwrap().envelope.id(),
        second.id()
    );
    let report = queue
        .handle_next_unknown(&mut handler, None, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(reader.snapshot()[0].report, report);
    assert!(reader.snapshot()[0].original_bytes().is_none());
    assert_eq!(handler.records().len(), 1);
}

#[tokio::test]
async fn buffered_unknown_json_keeps_only_first_admission_and_settled_outcomes() {
    for disposition in [FailureDisposition::Discard, FailureDisposition::DeadLetter] {
        let mut unknown = UnknownMessageHandler::new(
            UnknownMessageOptions {
                disposition,
                tracking_capacity: 1,
            },
            raddle::wire::EnvelopeLimits {
                max_bytes: 1024,
                ..Default::default()
            },
        )
        .unwrap();
        let outcomes = unknown.no_handlers();
        let calls = Arc::new(AtomicUsize::new(0));
        for fail in [true, false] {
            let calls = calls.clone();
            unknown
                .observe(move |_| {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Box::pin(async move {
                        if fail {
                            Err(raddle_policies::PolicyErrorCode)
                        } else {
                            Ok(())
                        }
                    })
                })
                .unwrap();
        }
        let mut builder = PolicyQueueBuilder::new(
            "inbound",
            4,
            Duration::from_secs(2),
            EndpointPolicies::new(PolicySet::default()),
        )
        .unwrap();
        builder
            .handle::<Work, TypedFailure, _, _>(|_, _| async { Ok(()) }, ReplaySafety::Idempotent)
            .unwrap();
        builder.unknown_messages(unknown);
        let (queue, runner) = builder.build().unwrap();
        let runtime = RuntimeBuilder::default().build();
        let mut builder = BusBuilder::new(runtime.clone());
        builder.policy_queue(queue.clone()).unwrap();
        let bus = builder.build();
        let receiver = bus.receiving_endpoint("inbound", origin()).unwrap();
        let envelope = Envelope::encode(&Unmetered)
            .unwrap()
            .with_header("note".into(), "private-marker".into())
            .unwrap();
        let canonical = envelope.to_vec().unwrap();
        let raw = [b" \n".as_slice(), &canonical, b"\t"].concat();
        assert!(
            receiver
                .dispatch_json_bytes(&[vec![b' '; 1024], canonical.clone()].concat())
                .await
                .is_err()
        );
        receiver.dispatch_json_bytes(&raw).await.unwrap();
        receiver.dispatch_json_bytes(&canonical).await.unwrap();
        let mut conflict = serde_json::to_value(&envelope).unwrap();
        conflict["payload"] = serde_json::json!(17);
        assert!(matches!(
            receiver
                .dispatch_json_bytes(&serde_json::to_vec(&conflict).unwrap())
                .await,
            Err(raddle_messaging::BusError::Policy(
                raddle_policies::DriverError::Invalid
            ))
        ));
        receiver
            .dispatch_json_bytes(&Envelope::encode(&Work(1)).unwrap().to_vec().unwrap())
            .await
            .unwrap();
        assert!(outcomes.snapshot().is_empty());
        let mut host = Host::new(Duration::from_secs(2)).unwrap();
        runner.attach(&mut host, "inbound").unwrap();
        let stop = host.handle();
        let run = tokio::spawn(host.run());
        let states = wait(&queue, |s| {
            s.len() == 2 && s[1].status == MemoryStatus::Completed
        })
        .await;
        assert_eq!(states[0].attempts.handling, 0);
        assert_eq!(
            states[0].status,
            if disposition == FailureDisposition::Discard {
                MemoryStatus::Discarded
            } else {
                MemoryStatus::DeadLetter {
                    replay_denied: false,
                }
            }
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let first = outcomes.snapshot();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].original_bytes(), Some(raw.as_slice()));
        assert_eq!(first[0].report.disposition, disposition);
        assert_eq!(first[0].report.observer_failures, 1);
        assert!(!format!("{first:?} {:?}", bus.describe()).contains("private-marker"));
        let local = Envelope::encode(&Unmetered).unwrap();
        receiver.dispatch(local.clone()).await.unwrap();
        wait(&queue, |s| {
            s.len() == 3
                && matches!(
                    s[2].status,
                    MemoryStatus::Discarded | MemoryStatus::DeadLetter { .. }
                )
        })
        .await;
        assert!(matches!(
            runtime.invoke(Unmetered).await,
            Err(raddle::ExecutionError::Unregistered { .. })
        ));
        stop.shutdown();
        run.await.unwrap().unwrap();
        let latest = outcomes.snapshot();
        assert_eq!(latest.len(), 1);
        assert_eq!(latest[0].message_id, local.id());
        assert!(latest[0].original_bytes().is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 4);
    }
}
