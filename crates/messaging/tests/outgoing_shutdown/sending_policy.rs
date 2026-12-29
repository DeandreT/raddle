//! A stop can arrive inside the transport poll that returns a disposition.
use super::*;
use raddle::transport::Transport;
use raddle_policies::{Action, Jitter, Plan, PolicySet, Rule, Step, Tail};
use raddle_postgres::SendingPolicies;
use tokio::sync::Notify;

struct Sender {
    stop: HostHandle,
    calls: AtomicUsize,
    original: Uuid,
    entered: Arc<Notify>,
    release: Arc<Notify>,
    outcome: Result<(), TransportError>,
}

impl Transport for Sender {
    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        assert_eq!(envelope.id(), self.original);
        if destination == "healthy" {
            return Ok(());
        }
        assert_eq!(destination, OUTBOX);
        match self.calls.fetch_add(1, Ordering::SeqCst) {
            0 => Err(TransportError::Transient),
            1 => {
                self.entered.notify_one();
                self.release.notified().await;
                // No yield between requesting stop and returning from publish.
                self.stop.shutdown();
                self.outcome
            }
            2 => Ok(()),
            _ => panic!("unexpected extra send"),
        }
    }
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn shutdown_racing_policy_retry_preserves_only_unconfirmed_work(pool: PgPool) {
    let store = Store::new(pool.clone());
    for outcome in [
        Err(TransportError::Transient), // matched terminal action
        Err(TransportError::Rejected),  // fallback circuit
        Ok(()),                         // confirmed despite stop
    ] {
        let original = Envelope::encode(&Work(1)).unwrap();
        let mut scope = store.begin().await.unwrap();
        let now = Utc::now();
        let ids = scope
            .stage_received(
                "source",
                "tenant",
                &original,
                &[
                    Delivery::new(DeliveryKind::Remote, OUTBOX, now),
                    Delivery::new(DeliveryKind::Remote, "healthy", now),
                ],
            )
            .await
            .unwrap();
        scope.commit(now).await.unwrap();

        let selections = Arc::new(AtomicUsize::new(0));
        let samples = Arc::new(AtomicUsize::new(0));
        let mut rules = PolicySet::default();
        let selected = selections.clone();
        rules.endpoint(
            OUTBOX,
            Rule {
                filter: ErrorFilter::predicate(move |err| {
                    selected.fetch_add(1, Ordering::SeqCst);
                    err.downcast_ref() == Some(&TransportError::Transient)
                }),
                plan: Plan::new(
                    vec![Step::new(Action::Immediate)],
                    Tail::Terminal(Action::DeadLetter),
                    Jitter::None,
                )
                .unwrap(),
            },
        );
        let observed = samples.clone();
        let circuit = CircuitBreaker::new(CircuitOptions {
            minimum_samples: 1,
            include: ErrorFilter::predicate(move |_| {
                observed.fetch_add(1, Ordering::SeqCst);
                true
            }),
            ..CircuitOptions::default()
        })
        .unwrap();
        let mut policies = SendingPolicies::new(rules);
        policies.register(OUTBOX, Some(circuit)).unwrap();
        let mut host = Host::new(GRACE).unwrap();
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let confirmed = outcome.is_ok();
        let sender = Sender {
            stop: host.handle(),
            calls: AtomicUsize::new(0),
            original: original.id(),
            entered: entered.clone(),
            release: release.clone(),
            outcome,
        };
        let retry = RetryPolicy::try_new(GRACE, GRACE, TRANSPORT_BUDGET).unwrap();
        let worker = Arc::new(
            OutboxWorker::new(store.clone(), sender, retry).with_sending_policies(policies),
        );
        assert_eq!(worker.run_once_for(OUTBOX, 1).await.unwrap(), 1);
        let prior = job(&pool, ids[0]).await;
        assert_eq!(prior.status, "ready");
        assert_eq!(prior.attempts, 1);
        assert_eq!(prior.last_error.as_deref(), Some("publish-transient"));

        let hosted = worker.clone();
        let poll = PollSettings::new(2, Duration::from_millis(25)).unwrap();
        host.service(OUTBOX, RestartPolicy::NEVER, move |context| {
            let hosted = hosted.clone();
            async move { postgres_outbox(&hosted, poll, context).await }
        })
        .unwrap();
        let task = tokio::spawn(host.run());
        timeout(LIMIT, entered.notified()).await.unwrap();
        let sibling = wait_for_status(&pool, ids[1], "completed").await;
        assert_eq!(sibling.attempts, 1);
        let active = job(&pool, ids[0]).await;
        assert_eq!(active.status, "active");
        assert_eq!(active.attempts, 2);
        release.notify_one();
        timeout(GRACE, task).await.unwrap().unwrap().unwrap();
        assert_eq!(selections.load(Ordering::SeqCst), 1);
        assert_eq!(samples.load(Ordering::SeqCst), 0);
        if !confirmed {
            assert_eq!(
                job(&pool, ids[0]).await,
                Job {
                    generation: active.generation,
                    ..prior
                }
            );
        }
        // Keep the very same worker: replacing it would hide a tripped circuit.
        assert_eq!(worker.run_once(2).await.unwrap(), usize::from(!confirmed));
        let final_job = job(&pool, ids[0]).await;
        assert_eq!(final_job.status, "completed");
        assert_eq!(final_job.attempts, 2);
        assert_eq!(
            final_job.generation,
            active.generation + i64::from(!confirmed)
        );
        assert_eq!(final_job.last_error, None);
        assert_eq!(job(&pool, ids[1]).await, sibling);
        let sender = Arc::into_inner(worker).unwrap().into_transport();
        assert_eq!(
            sender.calls.load(Ordering::SeqCst),
            2 + usize::from(!confirmed)
        );
    }
}
