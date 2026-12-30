//! Ordered application rules on a durable queue, without operator replay.
use super::*;
use raddle_messaging::TrustedOrigin;
use tokio::sync::mpsc;

const QUEUE: &str = "handler-outcomes";

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
enum Case {
    Requeue,
    Matched,
    Unmatched,
    Scheduled,
}
impl WireMessage for Case {
    const NAME: &'static str = "test.handler-outcome";
    const VERSION: u32 = 1;
}

#[derive(Debug, thiserror::Error)]
#[error("application failure: {0:?}")]
struct Refused(Case);

struct Application(mpsc::UnboundedSender<(Uuid, Case, i64)>);

impl ScopedHandler<Case> for Application {
    type Resources = ();
    type Reply = ();
    type Error = Refused;

    fn create<'a>(
        &'a self,
        _: &'a mut Scope<'static>,
        _: &'a MessageContext,
    ) -> BoxFuture<'a, Result<(), Refused>> {
        Box::pin(async { Ok(()) })
    }

    fn handle<'a>(
        &'a self,
        case: &'a Case,
        _: &'a mut (),
        scope: &'a mut Scope<'static>,
        context: &'a MessageContext,
    ) -> BoxFuture<'a, Result<HandlerOutput<(), ()>, Refused>> {
        Box::pin(async move {
            let original = context.envelope().id();
            // Read the endpoint's committed attempt, never a fixture counter.
            let attempt: i64 = sqlx::query_scalar(
                "SELECT p.handling FROM raddle_policy_attempts p JOIN raddle_jobs j ON j.id=p.job_id
                 WHERE j.message_id=$1 AND j.destination=$2 AND j.status='active'",
            )
            .bind(original)
            .bind(QUEUE)
            .fetch_one(scope.connection())
            .await
            .unwrap();
            self.0.send((original, *case, attempt)).unwrap();
            // This write must roll back on every failed attempt.
            sqlx::query("INSERT INTO effects(original,attempt) VALUES($1,$2)")
                .bind(original)
                .bind(attempt)
                .execute(scope.connection())
                .await
                .unwrap();
            match (*case, attempt) {
                (Case::Requeue, 3) | (Case::Scheduled, 2) => Ok(HandlerOutput::reply(())),
                _ => Err(Refused(*case)),
            }
        })
    }
}

fn rule(filter: ErrorFilter, actions: &[Action]) -> Rule {
    Rule {
        filter,
        plan: Plan::new(
            actions.iter().copied().map(Step::new).collect(),
            Tail::Terminal(Action::DeadLetter),
            Jitter::None,
        )
        .unwrap(),
    }
}

fn matches_case(case: Case) -> ErrorFilter {
    ErrorFilter::predicate(move |error| {
        error.downcast_ref::<Refused>().is_some_and(|e| e.0 == case)
    })
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn requeue_schedule_and_terminal_rules_follow_each_original(pool: PgPool) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    sqlx::query("CREATE TABLE effects(original uuid PRIMARY KEY, attempt bigint NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.durable(QUEUE, store.clone()).unwrap();
    builder.route::<Case>(QUEUE).unwrap();
    let bus = builder.build();
    let mut rules = PolicySet::default();
    rules.endpoint(QUEUE, rule(matches_case(Case::Matched), &[]));
    rules.endpoint(
        QUEUE,
        rule(matches_case(Case::Requeue), &[Action::Requeue; 2]),
    );
    rules.endpoint(
        QUEUE,
        rule(
            matches_case(Case::Scheduled),
            &[Action::Schedule(Duration::from_secs(3))],
        ),
    );
    let (observed, mut handled) = mpsc::unbounded_channel();
    let receiver = |rules| {
        let mut endpoint =
            DurableEndpoint::new(store.clone(), QUEUE, 1, RetryPolicy::default()).unwrap();
        endpoint.policies(EndpointPolicies::new(rules)).unwrap();
        endpoint
            .handle_policy::<Case, _>(
                Arc::new(Application(observed.clone())),
                Arc::new(LocalOnlyFlush),
                ReplaySafety::Transactional,
            )
            .unwrap();
        endpoint.message_bus(bus.clone());
        endpoint
    };
    // Exercise the same unmatched failure before and after adding the global fallback.
    let specific = receiver(rules.clone());
    rules.global(rule(ErrorFilter::any(), &[Action::Requeue; 2]));
    let with_fallback = receiver(rules);
    let mut originals = std::collections::BTreeSet::new();
    for (endpoint, case, attempts, terminal) in [
        (&specific, Case::Unmatched, 1, JobStatus::Dead),
        (&specific, Case::Requeue, 3, JobStatus::Completed),
        (&with_fallback, Case::Matched, 1, JobStatus::Dead),
        (&with_fallback, Case::Unmatched, 3, JobStatus::Dead),
        (&with_fallback, Case::Scheduled, 2, JobStatus::Completed),
    ] {
        let envelope = Envelope::encode(&case).unwrap();
        let original = envelope.id();
        assert!(originals.insert(original));
        let origin = TrustedOrigin::authenticated("tenant", "source", None).unwrap();
        bus.dispatch(MessageContext::new(origin, envelope, Utc::now()), true)
            .await
            .unwrap();
        let job: Uuid =
            sqlx::query_scalar("SELECT id FROM raddle_jobs WHERE message_id=$1 AND destination=$2")
                .bind(original)
                .bind(QUEUE)
                .fetch_one(&pool)
                .await
                .unwrap();
        for n in 1..=attempts {
            assert_eq!(endpoint.run_once().await.unwrap(), 1);
            assert_eq!(handled.try_recv().unwrap(), (original, case, i64::from(n)));
            let state = store.inspect("tenant", job).await.unwrap().unwrap();
            assert_eq!((state.message_id, state.attempts), (original, n));
            let expected = if n == attempts {
                terminal
            } else {
                JobStatus::Ready
            };
            assert_eq!(state.status, expected);
            let effect: Option<i64> =
                sqlx::query_scalar("SELECT attempt FROM effects WHERE original=$1")
                    .bind(original)
                    .fetch_optional(&pool)
                    .await
                    .unwrap();
            assert_eq!(
                effect,
                (expected == JobStatus::Completed).then_some(i64::from(n))
            );
            if case == Case::Scheduled && n == 1 {
                let due: chrono::DateTime<Utc> =
                    sqlx::query_scalar("SELECT available_at FROM raddle_jobs WHERE id=$1")
                        .bind(job)
                        .fetch_one(&pool)
                        .await
                        .unwrap();
                assert!(due > Utc::now());
                assert_eq!(endpoint.run_once().await.unwrap(), 0);
                tokio::time::sleep((due - Utc::now()).to_std().unwrap_or_default()).await;
            }
        }
        assert_eq!(endpoint.run_once().await.unwrap(), 0);
        assert!(handled.try_recv().is_err());
    }
}
