use super::*;

async fn observer() -> async_nats::jetstream::Context {
    async_nats::jetstream::new(
        async_nats::connect(std::env::var("RADDLE_NATS_URL").unwrap())
            .await
            .unwrap(),
    )
}

#[tokio::test]
#[ignore = "requires disposable real JetStream via RADDLE_NATS_URL"]
async fn explicit_then_configured_then_original_choose_the_retained_publication() {
    let name = format!("dedup_{}", uuid::Uuid::new_v4().simple());
    let jet = JetStream::new(core(vec![route("orders", &name)]).await, None)
        .unwrap()
        .with_dedup_scope(source())
        .unwrap();
    jet.provision_stream(
        StreamConfig {
            name: name.clone(),
            subjects: vec![name.clone()],
            ..Default::default()
        },
        Provision::Create,
    )
    .await
    .unwrap();
    let mut stream = observer().await.get_stream(&name).await.unwrap();
    let first = Envelope::encode(&Order(1)).unwrap();
    let other = Envelope::encode(&Order(2)).unwrap();
    assert_ne!(first.id(), other.id());
    let mut opts = PublishOptions {
        deduplication_id: Some("configured".into()),
        ..Default::default()
    };
    opts.headers.insert("Nats-Msg-Id", "explicit");
    let accepted = jet.send("orders", &first, opts.clone()).await.unwrap();
    opts.deduplication_id = Some("changed".into());
    let duplicate = jet.send("orders", &other, opts).await.unwrap();
    assert!(!accepted.duplicate && duplicate.duplicate);
    assert_eq!(accepted.sequence, duplicate.sequence);
    let configured = PublishOptions {
        deduplication_id: Some("configured".into()),
        ..Default::default()
    };
    let separate = jet
        .send("orders", &other, configured.clone())
        .await
        .unwrap();
    assert!(!separate.duplicate);
    let again = jet.send("orders", &first, configured).await.unwrap();
    assert!(again.duplicate);
    assert_eq!(again.sequence, separate.sequence);
    for original in [&first, &other] {
        let receipt = jet
            .send("orders", original, PublishOptions::default())
            .await
            .unwrap();
        assert!(!receipt.duplicate);
        let retry = jet
            .send("orders", original, PublishOptions::default())
            .await
            .unwrap();
        assert!(retry.duplicate);
        assert_eq!(retry.sequence, receipt.sequence);
        assert_eq!(
            stream
                .get_raw_message(receipt.sequence)
                .await
                .unwrap()
                .payload
                .as_ref(),
            original.to_vec().unwrap()
        );
    }
    assert_eq!(stream.info().await.unwrap().state.messages, 4);
    for (receipt, original) in [(accepted, first), (separate, other)] {
        assert_eq!(
            stream
                .get_raw_message(receipt.sequence)
                .await
                .unwrap()
                .payload
                .as_ref(),
            original.to_vec().unwrap()
        );
    }
}

#[tokio::test]
#[ignore = "requires disposable scheduling-capable JetStream via RADDLE_NATS_URL"]
async fn non_limits_retention_requires_fallback_without_publishing_controls_or_work() {
    let inspect = observer().await;
    for retention in [RetentionPolicy::Interest, RetentionPolicy::WorkQueue] {
        let name = format!("fallback_{}", uuid::Uuid::new_v4().simple());
        let subject = format!("{name}.orders");
        let filter = format!("{name}.>");
        let jet = JetStream::new(core(vec![route("orders", &subject)]).await, None).unwrap();
        jet.provision_stream(
            StreamConfig {
                name: name.clone(),
                subjects: vec![filter.clone()],
                retention,
                allow_message_schedules: true,
                ..Default::default()
            },
            Provision::Create,
        )
        .await
        .unwrap();
        // Keep real interest in BOTH subjects; a disappearing publication cannot
        // masquerade as a fallback on an interest stream without subscribers.
        let _consumer = jet
            .receiver(
                &name,
                consumer("audit", &filter),
                Provision::Create,
                source(),
                Duration::from_secs(10),
            )
            .await
            .unwrap();
        let mut stream = inspect.get_stream(&name).await.unwrap();
        let info = stream.info().await.unwrap();
        assert_eq!(info.config.retention, retention);
        assert!(info.config.allow_message_schedules);
        assert_eq!(info.config.subjects, [filter]);
        assert_eq!(info.state.consumer_count, 1);
        assert_eq!(info.state.last_sequence, 0);
        let original = Envelope::encode(&Order(12)).unwrap();
        let due = chrono::Utc::now() + chrono::Duration::minutes(5);
        assert_eq!(
            jet.schedule(&name, "orders", &original, due).await.unwrap(),
            ScheduleResult::RequiresDurableScheduler
        );
        #[cfg(feature = "wolverine-interop")]
        assert_eq!(
            jet.schedule_wolverine(
                &name,
                "orders",
                ".scheduled",
                original.id(),
                due,
                raddle_nats::HeaderMap::new(),
                serde_json::to_vec(&Order(12)).unwrap(),
            )
            .await
            .unwrap(),
            ScheduleResult::RequiresDurableScheduler
        );
        let state = &stream.info().await.unwrap().state;
        assert_eq!((state.last_sequence, state.messages), (0, 0));
    }
}
