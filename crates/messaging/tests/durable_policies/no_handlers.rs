use super::*;
use raddle_policies::{FailureDisposition, UnknownMessageHandler, UnknownMessageOptions};

#[derive(Serialize, Deserialize)]
struct Unknown(String);
impl WireMessage for Unknown {
    const NAME: &'static str = "test.unknown";
    const VERSION: u32 = 1;
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn restarted_worker_omits_oversized_original_and_settles_both_jobs(pool: PgPool) {
    schema(&pool).await;
    let store = Store::new(pool.clone());
    let worker = || {
        endpoint(
            &store,
            "inbound",
            2,
            Arc::new(Handler::new(-1)),
            EndpointPolicies::new(PolicySet::default()),
            Arc::new(LocalOnlyFlush),
        )
    };
    let message = Envelope::encode(&Unknown("first".into())).unwrap();
    let canonical = message.to_vec().unwrap();
    let raw = [canonical.as_slice(), &[b' '; 1024]].concat();
    {
        let mut first = worker();
        let mut handler =
            UnknownMessageHandler::new(Default::default(), Default::default()).unwrap();
        let reader = handler.no_handlers();
        first.unknown_messages(handler).unwrap();
        let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
        builder.durable_policy(&mut first).unwrap();
        let receiver = builder
            .build()
            .receiving_endpoint(
                "inbound",
                raddle_messaging::TrustedOrigin::authenticated("tenant", "source", None).unwrap(),
            )
            .unwrap();
        receiver.dispatch_json_bytes(&raw).await.unwrap();
        receiver
            .dispatch(Envelope::encode(&Work(77)).unwrap())
            .await
            .unwrap();
        assert!(reader.snapshot().is_empty());
    }
    let stored: Vec<u8> =
        sqlx::query_scalar("SELECT unknown_json FROM raddle_jobs WHERE message_id=$1")
            .bind(message.id())
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(stored, raw);
    let mut restarted = worker();
    let mut handler = UnknownMessageHandler::new(
        Default::default(),
        raddle::wire::EnvelopeLimits {
            max_bytes: canonical.len(),
            ..Default::default()
        },
    )
    .unwrap();
    handler
        .observe(|_| Box::pin(async { Err(raddle_policies::PolicyErrorCode) }))
        .unwrap();
    let reader = handler.no_handlers();
    restarted.unknown_messages(handler).unwrap();
    assert_eq!(restarted.run_once().await.unwrap(), 2);
    let records = reader.snapshot();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].message_id, message.id());
    assert_eq!(records[0].report.disposition, FailureDisposition::Discard);
    assert_eq!(records[0].report.observer_failures, 1);
    assert!(records[0].original_bytes().is_none());
    let complete: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM raddle_jobs WHERE status='completed' AND unknown_json IS NULL",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(complete, 2);
    assert_eq!(
        sqlx::query_scalar::<_, i32>("SELECT id FROM business")
            .fetch_one(&pool)
            .await
            .unwrap(),
        77
    );
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn provenance_reads_share_ordinary_and_grouped_settlement_clocks(pool: PgPool) {
    use raddle_postgres::{
        endpoint_policies::PolicySettlement,
        grouping::{Grouping, Mode},
    };
    schema(&pool).await;
    let store = Store::new(pool.clone());
    let earlier = Utc::now() - chrono::TimeDelta::days(1);
    let later = Utc::now() + chrono::TimeDelta::days(1);
    let lease = Duration::from_secs(60);
    let message = Envelope::encode(&Unknown("clock".into())).unwrap();
    let raw = message.to_vec().unwrap();
    let mut scope = store.begin().await.unwrap();
    scope
        .stage_unknown_json(
            "source",
            "tenant",
            &raw,
            &Delivery::new(DeliveryKind::Local, "ordinary", earlier),
        )
        .await
        .unwrap();
    scope.commit(earlier).await.unwrap();
    let claim = store
        .claim_policy_for("ordinary", 1, lease, earlier)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(
        store
            .unknown_json(&claim, raw.len(), earlier)
            .await
            .unwrap(),
        Some(raw)
    );
    assert!(matches!(
        store.unknown_json(&claim, 1024, later).await,
        Err(raddle_postgres::Error::StaleClaim)
    ));
    store
        .settle_policy(&claim, PolicySettlement::Discard, earlier)
        .await
        .unwrap();

    let grouping = Grouping::new("orders", 1, Mode::Policy).unwrap();
    let grouped = Envelope::encode(&Unknown("grouped".into()))
        .unwrap()
        .with_dispatch(raddle::grouping::Dispatch::resolved(None, None))
        .unwrap();
    let delivery = Delivery::new(DeliveryKind::Local, "grouped", earlier);
    let mut scope = store.begin().await.unwrap();
    scope
        .stage_grouped(
            "source",
            &grouped,
            &[],
            grouping
                .prepare("tenant", &grouped, &delivery, false)
                .unwrap(),
        )
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
    let claim = store
        .claim_grouped_for("grouped", &grouping, 1, lease)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert!(
        store
            .unknown_json(&claim, 1024, later)
            .await
            .unwrap()
            .is_none()
    );
    store
        .settle_policy(&claim, PolicySettlement::Discard, later)
        .await
        .unwrap();
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn durable_unknown_json_survives_custody_and_clears_on_settlement(pool: PgPool) {
    schema(&pool).await;
    let store = Store::new(pool.clone());
    for (value, disposition, capacity) in [
        (1, FailureDisposition::Discard, 0),
        (2, FailureDisposition::Discard, 2),
        (3, FailureDisposition::DeadLetter, 2),
    ] {
        let mut unknown = UnknownMessageHandler::new(
            UnknownMessageOptions {
                disposition,
                tracking_capacity: capacity,
            },
            Default::default(),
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
        let mut ep = endpoint(
            &store,
            "inbound",
            2,
            Arc::new(Handler::new(-1)),
            EndpointPolicies::new(PolicySet::default()),
            Arc::new(LocalOnlyFlush),
        );
        ep.unknown_messages(unknown).unwrap();
        let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
        builder.durable_policy(&mut ep).unwrap();
        let receiver = builder
            .build()
            .receiving_endpoint(
                "inbound",
                raddle_messaging::TrustedOrigin::authenticated("tenant", "source", None).unwrap(),
            )
            .unwrap();
        let envelope = Envelope::encode(&Unknown("private-marker".into()))
            .unwrap()
            .with_header("tenant".into(), "untrusted".into())
            .unwrap();
        let canonical = envelope.to_vec().unwrap();
        let raw = [b" \n".as_slice(), &canonical, b" \t"].concat();
        receiver.dispatch_json_bytes(&raw).await.unwrap();
        receiver.dispatch_json_bytes(&canonical).await.unwrap();
        let mut conflict = serde_json::to_value(&envelope).unwrap();
        conflict["payload"] = serde_json::json!("changed");
        assert!(matches!(
            receiver
                .dispatch_json_bytes(&serde_json::to_vec(&conflict).unwrap())
                .await,
            Err(raddle_messaging::BusError::Storage(
                raddle_postgres::Error::IdentityConflict
            ))
        ));
        let healthy = Envelope::encode(&Work(value)).unwrap();
        receiver
            .dispatch_json_bytes(&healthy.to_vec().unwrap())
            .await
            .unwrap();
        drop(receiver);
        let (id, original): (Uuid, Option<Vec<u8>>) = sqlx::query_as(
            "SELECT id,unknown_json FROM raddle_jobs WHERE message_id=$1 AND tenant='tenant' AND source='source'"
        ).bind(envelope.id()).fetch_one(&pool).await.unwrap();
        assert_eq!(
            original.as_deref(),
            (capacity > 0).then_some(raw.as_slice())
        );
        let known: bool =
            sqlx::query_scalar("SELECT unknown_json IS NULL FROM raddle_jobs WHERE message_id=$1")
                .bind(healthy.id())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert!(known && outcomes.snapshot().is_empty());
        assert_eq!(ep.run_once().await.unwrap(), 2);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let (status, cleared, attempts): (String, bool, i32) = sqlx::query_as(
            "SELECT status,unknown_json IS NULL,attempts FROM raddle_jobs WHERE id=$1",
        )
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            status,
            if disposition == FailureDisposition::Discard {
                "completed"
            } else {
                "dead"
            }
        );
        assert!(cleared);
        assert_eq!(attempts, 0);
        let committed: bool = sqlx::query_scalar("SELECT EXISTS(SELECT FROM business WHERE id=$1)")
            .bind(value)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(committed);
        let records = outcomes.snapshot();
        if capacity == 0 {
            assert!(records.is_empty());
            continue;
        }
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].message_id, envelope.id());
        assert_eq!(records[0].original_bytes(), Some(raw.as_slice()));
        assert_eq!(records[0].report.disposition, disposition);
        assert_eq!(records[0].report.observer_failures, 1);
        assert!(!format!("{records:?}").contains("private-marker"));
        if disposition == FailureDisposition::DeadLetter {
            assert!(
                store
                    .edit_and_replay_dead_letter(
                        "tenant",
                        id,
                        serde_json::json!("edited"),
                        "operator",
                        "correction",
                        Utc::now()
                    )
                    .await
                    .unwrap()
            );
            assert_eq!(ep.run_once().await.unwrap(), 1);
            let replayed = outcomes.snapshot();
            assert_eq!(replayed.len(), 2);
            assert!(replayed[1].original_bytes().is_none());
        }
    }
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn default_policy_registration_never_stores_original_json(pool: PgPool) {
    schema(&pool).await;
    let store = Store::new(pool.clone());
    let mut ep = endpoint(
        &store,
        "inbound",
        1,
        Arc::new(Handler::new(-1)),
        EndpointPolicies::new(PolicySet::default()),
        Arc::new(LocalOnlyFlush),
    );
    let handler = UnknownMessageHandler::new(Default::default(), Default::default()).unwrap();
    assert_eq!(UnknownMessageOptions::default().tracking_capacity, 1000);
    assert!(handler.tracking_limits().is_none());
    ep.unknown_messages(handler).unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.durable_policy(&mut ep).unwrap();
    let receiver = builder
        .build()
        .receiving_endpoint(
            "inbound",
            raddle_messaging::TrustedOrigin::authenticated("tenant", "source", None).unwrap(),
        )
        .unwrap();
    let raw = Envelope::encode(&Unknown("private".into()))
        .unwrap()
        .to_vec()
        .unwrap();
    receiver.dispatch_json_bytes(&raw).await.unwrap();
    let absent: bool = sqlx::query_scalar("SELECT unknown_json IS NULL FROM raddle_jobs")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(absent);
    assert_eq!(ep.run_once().await.unwrap(), 1);
    let status: String = sqlx::query_scalar("SELECT status FROM raddle_jobs")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(status, "completed");
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn failed_unknown_settlement_keeps_provenance_and_joins_healthy_neighbor(pool: PgPool) {
    schema(&pool).await;
    let store = Store::new(pool.clone());
    let mut ep = endpoint(
        &store,
        "inbound",
        2,
        Arc::new(Handler::new(-1)),
        EndpointPolicies::new(PolicySet::default()),
        Arc::new(LocalOnlyFlush),
    );
    let mut unknown = UnknownMessageHandler::new(Default::default(), Default::default()).unwrap();
    assert!(unknown.tracking_limits().is_none());
    let outcomes = unknown.no_handlers();
    ep.unknown_messages(unknown).unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.durable_policy(&mut ep).unwrap();
    let receiver = builder
        .build()
        .receiving_endpoint(
            "inbound",
            raddle_messaging::TrustedOrigin::authenticated("tenant", "source", None).unwrap(),
        )
        .unwrap();
    let message = Envelope::encode(&Unknown("unknown".into())).unwrap();
    let raw = message.to_vec().unwrap();
    receiver.dispatch_json_bytes(&raw).await.unwrap();
    receiver
        .dispatch(Envelope::encode(&Work(9)).unwrap())
        .await
        .unwrap();
    sqlx::raw_sql("CREATE FUNCTION refuse_discard() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'discard refused'; END; $$;
        CREATE CONSTRAINT TRIGGER refuse_discard AFTER UPDATE ON raddle_jobs DEFERRABLE INITIALLY DEFERRED
        FOR EACH ROW WHEN (NEW.last_error='policy-discard') EXECUTE FUNCTION refuse_discard();")
        .execute(&pool).await.unwrap();
    assert!(ep.run_once().await.is_err());
    assert!(outcomes.snapshot().is_empty());
    let retained: Vec<u8> = sqlx::query_scalar(
        "SELECT unknown_json FROM raddle_jobs WHERE message_id=$1 AND status='active'",
    )
    .bind(message.id())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(retained, raw);
    assert_eq!(
        sqlx::query_scalar::<_, i32>("SELECT id FROM business")
            .fetch_one(&pool)
            .await
            .unwrap(),
        9
    );
}
