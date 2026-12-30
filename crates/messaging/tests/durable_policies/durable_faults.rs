use super::{
    Action, Arc, Delivery, DeliveryKind, DurableEndpoint, Duration, EndpointPolicies, Envelope,
    ErrorFilter, Handler, Jitter, JobStatus, LocalOnlyFlush, Ordering, PgPool, Plan, PolicySet,
    ReplaySafety, RetryPolicy, Rule, Store, Tail, TypedFailure, Utc, Work, policies, schema,
    stage_envelope,
};
use raddle_messaging::{DurableFaultRoutes, FaultLabels, TrustedOrigin};
use raddle_policies::{FailureDisposition, Fault};
use raddle_postgres::{AUTO_PUBLISHED, Claim, Error};

fn routes(tenant: &str, source: &str, reply: &str) -> DurableFaultRoutes {
    DurableFaultRoutes::new("alerts")
        .unwrap()
        .with_reply(
            &TrustedOrigin::authenticated(tenant, source, None).unwrap(),
            reply,
        )
        .unwrap()
}

fn worker(
    store: &Store,
    routes: DurableFaultRoutes,
    action: Action,
    replay: ReplaySafety,
) -> (DurableEndpoint, Arc<Handler>) {
    let mut endpoint =
        DurableEndpoint::new(store.clone(), "orders", 1, RetryPolicy::default()).unwrap();
    let config = if matches!(action, Action::DeadLetter | Action::Discard) {
        let mut set = PolicySet::default();
        set.global(Rule {
            filter: ErrorFilter::typed::<TypedFailure>(),
            plan: Plan::new(vec![], Tail::Terminal(action), Jitter::None).unwrap(),
        });
        EndpointPolicies::new(set)
    } else {
        policies(action)
    };
    endpoint.policies(config).unwrap();
    let handler = Arc::new(Handler::new(42));
    endpoint
        .handle_policy_with_durable_faults::<Work, _>(
            handler.clone(),
            Arc::new(LocalOnlyFlush),
            replay,
            routes,
            FaultLabels::new("orders.Refused").unwrap(),
        )
        .unwrap();
    (endpoint, handler)
}

fn request(reply: &str) -> Envelope {
    Envelope::encode(&Work(42))
        .unwrap()
        .with_header("raddle-response-to".into(), reply.into())
        .unwrap()
        .with_header("tenant".into(), "forged".into())
        .unwrap()
        .with_header("source".into(), "forged".into())
        .unwrap()
}

async fn outbox(store: &Store) -> Vec<Claim> {
    store
        .claim(
            DeliveryKind::Remote,
            10,
            Duration::from_secs(60),
            Utc::now(),
        )
        .await
        .unwrap()
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn directed_fault_uses_authenticated_routes_and_one_identity(pool: PgPool) {
    schema(&pool).await;
    let store = Store::new(pool);
    for (tenant, source, alias, requested, count) in [
        ("tenant", "source", "responses", "responses", 2),
        ("tenant", "source", "alerts", "alerts", 1),
        ("forged", "source", "responses", "responses", 1),
        ("tenant", "forged", "responses", "responses", 1),
        ("tenant", "source", "responses", "other", 1),
    ] {
        let original = request(requested);
        let id = stage_envelope(&store, "orders", &original).await;
        let (endpoint, handler) = worker(
            &store,
            routes(tenant, source, alias),
            Action::DeadLetter,
            ReplaySafety::Transactional,
        );
        assert_eq!(endpoint.run_once().await.unwrap(), 1);
        let job = store.inspect("tenant", id).await.unwrap().unwrap();
        assert_eq!(job.status, JobStatus::Dead);
        assert_eq!(job.last_error.as_deref(), Some("policy-dead-letter"));
        let claims = outbox(&store).await;
        assert_eq!(claims.len(), count);
        let identity = claims[0].envelope().unwrap().id();
        let mut aliases: Vec<_> = claims.iter().map(Claim::destination).collect();
        aliases.sort_unstable();
        assert_eq!(
            aliases,
            if count == 2 {
                vec!["alerts", "responses"]
            } else {
                vec!["alerts"]
            }
        );
        for claim in &claims {
            assert_eq!((claim.tenant(), claim.source()), ("tenant", "orders"));
            let envelope = claim.envelope().unwrap();
            assert_eq!(envelope.id(), identity);
            assert_eq!(envelope.causation_id(), Some(original.id()));
            assert_eq!(envelope.correlation_id(), Some(original.id()));
            assert_eq!(envelope.headers()[AUTO_PUBLISHED], "true");
            assert!(!envelope.headers().contains_key("raddle-response-to"));
            let fault: Fault<Work> = envelope.decode().unwrap();
            assert_eq!(fault.message_id, original.id());
            assert_eq!(fault.message.0, 42);
            assert_eq!(fault.tenant.as_deref(), Some("tenant"));
            assert_eq!(fault.source, "orders");
            assert_eq!(fault.exception.summary, "orders.Refused");
            assert_eq!(fault.disposition, FailureDisposition::DeadLetter);
            assert_eq!((fault.attempts.handling, fault.attempts.sending), (1, 0));
            store
                .fail(
                    claim,
                    raddle_postgres::FailureDisposition::Reject,
                    RetryPolicy::default(),
                    "rejected",
                    Utc::now(),
                )
                .await
                .unwrap();
        }
        assert_eq!(endpoint.run_once().await.unwrap(), 0);
        assert_eq!(handler.calls.load(Ordering::SeqCst), 1);
        assert!(outbox(&store).await.is_empty());
    }
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn outbox_capacity_rolls_back_dead_letter_and_both_copies(pool: PgPool) {
    schema(&pool).await;
    let store = Store::new(pool);
    store.set_capacity("tenant", 1).await.unwrap();
    let id = stage_envelope(&store, "orders", &request("responses")).await;
    let (endpoint, handler) = worker(
        &store,
        routes("tenant", "source", "responses"),
        Action::DeadLetter,
        ReplaySafety::Transactional,
    );
    assert!(matches!(endpoint.run_once().await, Err(Error::Capacity)));
    assert_eq!(
        store.inspect("tenant", id).await.unwrap().unwrap().status,
        JobStatus::Active
    );
    assert!(outbox(&store).await.is_empty());
    assert!(
        store
            .claim_policy_for(
                "orders",
                1,
                Duration::from_secs(60),
                Utc::now() + chrono::TimeDelta::minutes(2)
            )
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(handler.calls.load(Ordering::SeqCst), 1);
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn only_terminal_attempts_stage_and_discard_stays_silent(pool: PgPool) {
    schema(&pool).await;
    let store = Store::new(pool);
    for (action, replay, attempts, code) in [
        (
            Action::Immediate,
            ReplaySafety::Transactional,
            2,
            "policy-dead-letter",
        ),
        (
            Action::Immediate,
            ReplaySafety::Never,
            1,
            "policy-replay-denied",
        ),
        (
            Action::Discard,
            ReplaySafety::Transactional,
            1,
            "policy-discard",
        ),
    ] {
        let id = stage_envelope(&store, "orders", &request("alerts")).await;
        let (endpoint, handler) =
            worker(&store, routes("tenant", "source", "alerts"), action, replay);
        assert_eq!(endpoint.run_once().await.unwrap(), 1);
        assert_eq!(handler.calls.load(Ordering::SeqCst), attempts);
        let job = store.inspect("tenant", id).await.unwrap().unwrap();
        assert_eq!(job.last_error.as_deref(), Some(code));
        let claims = outbox(&store).await;
        if action == Action::Discard {
            assert_eq!(job.status, JobStatus::Completed);
            assert!(claims.is_empty());
        } else {
            assert_eq!(job.status, JobStatus::Dead);
            assert_eq!(claims.len(), 1);
            let fault: Fault<Work> = claims[0].envelope().unwrap().decode().unwrap();
            assert_eq!(fault.attempts.handling, attempts as u64);
        }
    }
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn decoded_retry_expiry_stages_only_with_committed_expiry(pool: PgPool) {
    schema(&pool).await;
    let store = Store::new(pool);
    let (endpoint, handler) = worker(
        &store,
        routes("tenant", "source", "responses"),
        Action::Cooldown(Duration::from_secs(2)),
        ReplaySafety::Transactional,
    );
    let mut scope = store.begin().await.unwrap();
    let mut delivery = Delivery::new(DeliveryKind::Local, "orders", Utc::now());
    delivery.expires_at = Some(Utc::now() + chrono::TimeDelta::seconds(1));
    let id = scope
        .stage("source", "tenant", &request("responses"), &[delivery])
        .await
        .unwrap()[0];
    scope.commit(Utc::now()).await.unwrap();
    assert_eq!(endpoint.run_once().await.unwrap(), 1);
    let job = store.inspect("tenant", id).await.unwrap().unwrap();
    assert_eq!(job.status, JobStatus::Dead);
    assert_eq!(job.last_error.as_deref(), Some("expired"));
    let claims = outbox(&store).await;
    assert_eq!(claims.len(), 2);
    for claim in claims {
        let fault: Fault<Work> = claim.envelope().unwrap().decode().unwrap();
        assert_eq!(fault.disposition, FailureDisposition::Expired);
        assert_eq!(fault.attempts.handling, 1);
    }
    assert_eq!(handler.calls.load(Ordering::SeqCst), 1);
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn expiry_preparation_failure_preserves_the_rolled_back_attempt(pool: PgPool) {
    use raddle_postgres::endpoint_policies::PolicyRetry;

    schema(&pool).await;
    let store = Store::new(pool);
    let now = Utc::now();
    let expiry = now + chrono::TimeDelta::seconds(10);
    let lease = Duration::from_secs(60);
    let mut scope = store.begin().await.unwrap();
    let mut delivery = Delivery::new(DeliveryKind::Local, "orders", now);
    delivery.expires_at = Some(expiry);
    let id = scope
        .stage("source", "tenant", &request("responses"), &[delivery])
        .await
        .unwrap()[0];
    scope.commit(now).await.unwrap();
    let claim = store
        .claim_policy_for("orders", 1, lease, now)
        .await
        .unwrap()
        .pop()
        .unwrap();
    let count = store
        .begin_policy_attempt(&claim, lease, now)
        .await
        .unwrap();
    store.policy_rolled_back(&claim, now).await.unwrap();
    let preparations = std::sync::atomic::AtomicUsize::new(0);
    let prepare = || {
        preparations.fetch_add(1, Ordering::SeqCst);
        Err(Error::Invalid("refused fault"))
    };
    assert_eq!(
        store
            .begin_policy_retry_with_fault(&claim, count, lease, expiry, || true, prepare)
            .await
            .unwrap(),
        PolicyRetry::Cancelled
    );
    assert_eq!(preparations.load(Ordering::SeqCst), 0);
    assert!(matches!(
        store
            .begin_policy_retry_with_fault(&claim, count, lease, expiry, || false, prepare)
            .await,
        Err(Error::Invalid("refused fault"))
    ));
    assert_eq!(preparations.load(Ordering::SeqCst), 1);
    let job = store.inspect("tenant", id).await.unwrap().unwrap();
    assert_eq!(job.status, JobStatus::Active);
    assert_eq!(job.attempts, 1);
    assert!(outbox(&store).await.is_empty());
}

// Stop either before the queue write or between COMMIT and confirmation.
// All transport I/O still goes through the ordinary PostgreSQL publisher.
struct InterruptSend {
    publisher: raddle_postgres::native_queue::Publisher,
    stop: tokio::sync::watch::Sender<bool>,
    accept: bool,
}

impl raddle::transport::Transport for InterruptSend {
    async fn publish(
        &self,
        alias: &str,
        envelope: &Envelope,
    ) -> Result<(), raddle::transport::TransportError> {
        assert_eq!(alias, "responses");
        if self.accept {
            raddle::transport::Transport::publish(&self.publisher, alias, envelope).await?;
        }
        self.stop.send_replace(true);
        std::future::pending().await
    }
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn committed_fault_survives_restart_and_unconfirmed_delivery(pool: PgPool) {
    use raddle::wire::Codecs;
    use raddle_postgres::{OutboxWorker, Worker, native_queue::Queue};
    use uuid::Uuid;

    schema(&pool).await;
    let alerts = Queue::new("notifications", "alerts").unwrap();
    let responses = Queue::new("notifications", "responses").unwrap();
    alerts.provision(&pool).await.unwrap();
    responses.provision(&pool).await.unwrap();
    let original = request("responses");
    let (id, handler) = {
        let store = Store::new(pool.clone());
        let id = stage_envelope(&store, "orders", &original).await;
        let (endpoint, handler) = worker(
            &store,
            routes("tenant", "source", "responses"),
            Action::DeadLetter,
            ReplaySafety::Transactional,
        );
        assert_eq!(endpoint.run_once().await.unwrap(), 1);
        (id, handler)
    }; // Drop the receiving endpoint and store before any outbox worker exists.

    let store = Store::new(pool.clone());
    let parent = store.inspect("tenant", id).await.unwrap().unwrap();
    assert_eq!(parent.status, JobStatus::Dead);
    assert_eq!(parent.last_error.as_deref(), Some("policy-dead-letter"));
    assert_eq!(parent.message_id, original.id());
    let queued: Vec<(String, Uuid, Uuid, Vec<u8>)> = sqlx::query_as(
        "SELECT destination,id,message_id,envelope FROM raddle_jobs
         WHERE kind='remote' AND tenant='tenant' AND source='orders' ORDER BY destination",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(queued.len(), 2);
    let (publication, reply) = (&queued[0], &queued[1]);
    assert_eq!(
        (publication.0.as_str(), reply.0.as_str()),
        ("alerts", "responses")
    );
    assert_ne!(publication.1, reply.1);
    assert_eq!(publication.2, reply.2);
    assert_eq!(publication.3, reply.3);
    for row in &queued {
        let job = store.inspect("tenant", row.1).await.unwrap().unwrap();
        assert_eq!((job.status, job.attempts), (JobStatus::Ready, 0));
    }
    assert!(
        alerts
            .poll_buffered(&store, Utc::now(), 2)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        responses
            .poll_buffered(&store, Utc::now(), 2)
            .await
            .unwrap()
            .is_empty()
    );

    // Confirmation for the publication must survive interruption of the reply.
    let sender = OutboxWorker::new(
        store.clone(),
        alerts.publisher(pool.clone()),
        RetryPolicy::default(),
    );
    assert_eq!(sender.run_once_for("alerts", 2).await.unwrap(), 1);
    let sent = store
        .inspect("tenant", publication.1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((sent.status, sent.attempts), (JobStatus::Completed, 1));
    let delivered = alerts.poll_buffered(&store, Utc::now(), 2).await.unwrap();
    assert_eq!(delivered.len(), 1);
    assert_eq!(delivered[0].to_vec().unwrap(), publication.3);
    drop(sender);

    // Both interruptions look identical to the outbox. Independent queue
    // readback distinguishes no delivery from acceptance without an ack.
    for accept in [false, true] {
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let interrupted = OutboxWorker::new(
            store.clone(),
            InterruptSend {
                publisher: responses.publisher(pool.clone()),
                stop,
                accept,
            },
            RetryPolicy::default(),
        );
        // The count records an observed claim, even though no confirmation returned.
        assert_eq!(
            interrupted
                .run_once_until_shutdown(1, shutdown)
                .await
                .unwrap(),
            1
        );
        drop(interrupted);
        let pending = store.inspect("tenant", reply.1).await.unwrap().unwrap();
        assert_eq!(
            (pending.status, pending.attempts, pending.message_id),
            (JobStatus::Ready, 0, reply.2)
        );
        assert!(pending.last_error.is_none());
        let accepted: Vec<Vec<u8>> = sqlx::query_scalar(
            "SELECT envelope FROM notifications.raddle_native_ready WHERE queue='responses'",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        if accept {
            assert_eq!(accepted.as_slice(), std::slice::from_ref(&reply.3));
        } else {
            assert!(accepted.is_empty());
        }
    }

    let recovered = Store::new(pool.clone());
    let sender = OutboxWorker::new(
        recovered.clone(),
        responses.publisher(pool.clone()),
        RetryPolicy::default(),
    );
    assert_eq!(sender.run_once_for("responses", 2).await.unwrap(), 1);
    assert_eq!(sender.run_once(2).await.unwrap(), 0);
    for row in &queued {
        let job = recovered.inspect("tenant", row.1).await.unwrap().unwrap();
        assert_eq!(
            (job.status, job.attempts, job.message_id),
            (JobStatus::Completed, 1, row.2)
        );
    }
    // Both physical sends committed. Retained inbox identity suppresses the duplicate.
    let copies: Vec<Vec<u8>> = sqlx::query_scalar(
        "SELECT envelope FROM notifications.raddle_native_ready WHERE queue='responses'",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(copies, [reply.3.clone(), reply.3.clone()]);
    assert_eq!(
        responses
            .poll_into(&recovered, "orders", "tenant", "recipient", Utc::now(), 3)
            .await
            .unwrap(),
        2
    );
    let mut consumer = Worker::new(recovered.clone(), RetryPolicy::default());
    let original_id = original.id();
    let fault_id = reply.2;
    consumer
        .handle::<Fault<Work>, _>("recipient", Codecs::default(), move |fault, scope| {
            Box::pin(async move {
                assert_eq!(scope.envelope().unwrap().unwrap().id(), fault_id);
                assert_eq!(fault.message_id, original_id);
                assert_eq!(fault.disposition, FailureDisposition::DeadLetter);
                assert_eq!(fault.attempts.handling, 1);
                assert_eq!(fault.message.0, 42);
                sqlx::query("INSERT INTO business(id) VALUES (99)")
                    .execute(scope.connection())
                    .await
                    .unwrap();
                Ok(())
            })
        })
        .unwrap();
    assert_eq!(consumer.run_once(3).await.unwrap(), 1);
    assert_eq!(consumer.run_once(3).await.unwrap(), 0);
    let writes: Vec<i32> = sqlx::query_scalar("SELECT id FROM business")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(writes, [99]);
    let (replacement, replacement_handler) = worker(
        &recovered,
        routes("tenant", "source", "responses"),
        Action::DeadLetter,
        ReplaySafety::Transactional,
    );
    assert_eq!(replacement.run_once().await.unwrap(), 0);
    assert_eq!(replacement_handler.calls.load(Ordering::SeqCst), 0);
    assert_eq!(handler.calls.load(Ordering::SeqCst), 1);
    let after = recovered.inspect("tenant", id).await.unwrap().unwrap();
    assert_eq!(
        (after.status, after.attempts, after.last_error),
        (JobStatus::Dead, 1, parent.last_error)
    );
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn deferred_fault_commit_rejection_rolls_back_parent_and_outbox(pool: PgPool) {
    schema(&pool).await;
    // The specific diagnostic proves the deferred trigger saw all three changes.
    sqlx::raw_sql(
        "CREATE FUNCTION refuse_fault_commit() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
           IF (SELECT count(*) FROM raddle_jobs WHERE kind='remote' AND status='ready'
               AND message_id=NEW.message_id AND destination IN ('alerts','responses')) = 2
              AND EXISTS (SELECT FROM raddle_jobs j JOIN raddle_policy_attempts p ON p.job_id=j.id
                          WHERE j.destination='orders' AND j.status='dead' AND NOT p.uncertain)
           THEN RAISE EXCEPTION 'reject staged fault pair'; END IF;
           RETURN NEW;
         END $$;
         CREATE CONSTRAINT TRIGGER refuse_fault_commit AFTER INSERT ON raddle_jobs
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
         WHEN (NEW.kind='remote' AND NEW.destination='responses')
         EXECUTE FUNCTION refuse_fault_commit();",
    )
    .execute(&pool)
    .await
    .unwrap();
    let store = Store::new(pool.clone());
    let id = stage_envelope(&store, "orders", &request("responses")).await;
    let (endpoint, handler) = worker(
        &store,
        routes("tenant", "source", "responses"),
        Action::DeadLetter,
        ReplaySafety::Transactional,
    );
    assert!(matches!(endpoint.run_once().await,
        Err(Error::Database(sqlx::Error::Database(e))) if e.message()=="reject staged fault pair"));
    let parent = store.inspect("tenant", id).await.unwrap().unwrap();
    assert_eq!((parent.status, parent.attempts), (JobStatus::Active, 1));
    let state: (bool, i64, i64) = sqlx::query_as(
        "SELECT uncertain, (SELECT count(*) FROM raddle_jobs WHERE kind='remote'),
         (SELECT count(*) FROM business) FROM raddle_policy_attempts WHERE job_id=$1",
    )
    .bind(id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(state, (true, 0, 0));
    assert!(
        store
            .claim_policy_for(
                "orders",
                1,
                Duration::from_secs(60),
                Utc::now() + chrono::TimeDelta::minutes(2)
            )
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(handler.calls.load(Ordering::SeqCst), 1);
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn terminal_veto_settles_first_decoded_failure_only_with_its_fault(pool: PgPool) {
    use super::{Step, WireMessage};

    schema(&pool).await;
    let store = Store::new(pool.clone());
    let mut set = PolicySet::default();
    set.terminal_for_message(Work::NAME, ErrorFilter::typed::<TypedFailure>());
    set.global(Rule {
        filter: ErrorFilter::typed::<TypedFailure>(),
        // Without the veto this would enter retry admission and then discard.
        plan: Plan::new(
            vec![Step::new(Action::Cooldown(Duration::from_millis(1)))],
            Tail::Terminal(Action::Discard),
            Jitter::None,
        )
        .unwrap(),
    });
    let mut endpoint =
        DurableEndpoint::new(store.clone(), "orders", 1, RetryPolicy::default()).unwrap();
    endpoint.policies(EndpointPolicies::new(set)).unwrap();
    let handler = Arc::new(Handler::new(42));
    endpoint
        .handle_policy_with_durable_faults::<Work, _>(
            handler.clone(),
            Arc::new(LocalOnlyFlush),
            ReplaySafety::Transactional,
            routes("tenant", "source", "responses"),
            FaultLabels::new("orders.Refused").unwrap(),
        )
        .unwrap();

    // Reject at COMMIT only if the first handling attempt and both aliases
    // are visible together in the same transaction.
    sqlx::raw_sql(
        "CREATE FUNCTION reject_veto() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
           IF EXISTS (SELECT FROM raddle_policy_attempts
                      WHERE job_id=NEW.id AND handling=1 AND NOT uncertain)
              AND EXISTS (SELECT FROM raddle_jobs WHERE kind='remote' AND status='ready'
                          AND destination IN ('alerts','responses')
                          GROUP BY message_id HAVING count(DISTINCT destination)=2)
           THEN RAISE EXCEPTION 'reject terminal veto'; END IF;
           RETURN NEW;
         END $$;
         CREATE CONSTRAINT TRIGGER reject_veto AFTER UPDATE ON raddle_jobs
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
         WHEN (NEW.status='dead' AND NEW.last_error='policy-dead-letter')
         EXECUTE FUNCTION reject_veto();",
    )
    .execute(&pool)
    .await
    .unwrap();
    let rejected = stage_envelope(&store, "orders", &request("responses")).await;
    assert!(matches!(endpoint.run_once().await,
        Err(Error::Database(sqlx::Error::Database(e))) if e.message()=="reject terminal veto"));
    let parent = store.inspect("tenant", rejected).await.unwrap().unwrap();
    assert_eq!((parent.status, parent.attempts), (JobStatus::Active, 1));
    let state: (bool, i64) = sqlx::query_as(
        "SELECT uncertain, (SELECT count(*) FROM raddle_jobs WHERE kind='remote')
         FROM raddle_policy_attempts WHERE job_id=$1",
    )
    .bind(rejected)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(state, (true, 0));
    assert_eq!(handler.calls.load(Ordering::SeqCst), 1);

    // Use a new delivery; never recover or retry the rejected original.
    sqlx::query("DROP TRIGGER reject_veto ON raddle_jobs")
        .execute(&pool)
        .await
        .unwrap();
    let original = request("responses");
    let id = stage_envelope(&store, "orders", &original).await;
    assert_eq!(endpoint.run_once().await.unwrap(), 1);
    let dead = store.inspect("tenant", id).await.unwrap().unwrap();
    assert_eq!((dead.status, dead.attempts), (JobStatus::Dead, 1));
    assert_eq!(dead.last_error.as_deref(), Some("policy-dead-letter"));
    let claims = outbox(&store).await;
    let mut aliases: Vec<_> = claims.iter().map(Claim::destination).collect();
    aliases.sort_unstable();
    assert_eq!(aliases, ["alerts", "responses"]);
    let identity = claims[0].envelope().unwrap().id();
    for claim in &claims {
        let envelope = claim.envelope().unwrap();
        assert_eq!(envelope.id(), identity);
        let fault: Fault<Work> = envelope.decode().unwrap();
        assert_eq!(fault.message_id, original.id());
        assert_eq!(fault.disposition, FailureDisposition::DeadLetter);
        assert_eq!(fault.attempts.handling, 1);
    }
    assert!(
        store
            .claim_policy_for(
                "orders",
                1,
                Duration::from_secs(60),
                Utc::now() + chrono::TimeDelta::minutes(2)
            )
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(handler.calls.load(Ordering::SeqCst), 2);
    let settled: (bool, i64) = sqlx::query_as(
        "SELECT uncertain, (SELECT count(*) FROM business)
         FROM raddle_policy_attempts WHERE job_id=$1",
    )
    .bind(id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(settled, (false, 0));
}
