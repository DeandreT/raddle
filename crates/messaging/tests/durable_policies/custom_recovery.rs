use super::*;

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn durable_recovery_runs_after_each_rollback_and_stops_at_its_attempt_bound(pool: PgPool) {
    schema(&pool).await;
    let store = Store::new(pool.clone());
    let endpoint = "durable-custom";
    let failed = stage(&store, endpoint, 42).await;
    let healthy = stage(&store, endpoint, 7).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let verify = pool.clone();
    let recovery = Plan::do_then_retry(3, move |error| {
        assert!(error.is::<TypedFailure>());
        let (observed, verify) = (observed.clone(), verify.clone());
        Box::pin(async move {
            let rolled_back: bool =
                sqlx::query_scalar("SELECT NOT EXISTS (SELECT 1 FROM business WHERE id=42)")
                    .fetch_one(&verify)
                    .await
                    .unwrap();
            assert!(rolled_back);
            observed.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
    })
    .unwrap();
    let mut policy = PolicySet::default();
    policy.global(Rule {
        filter: ErrorFilter::typed::<TypedFailure>(),
        plan: recovery,
    });
    let mut worker =
        DurableEndpoint::new(store.clone(), endpoint, 1, RetryPolicy::default()).unwrap();
    worker.policies(EndpointPolicies::new(policy)).unwrap();
    let handler = Arc::new(Handler::new(42));
    worker
        .handle_policy::<Work, _>(
            handler.clone(),
            Arc::new(LocalOnlyFlush),
            ReplaySafety::Transactional,
        )
        .unwrap();
    let grace = Duration::from_secs(10);
    let mut host = Host::new(grace).unwrap();
    worker.attach(&mut host, Duration::from_millis(25)).unwrap();
    let stop = host.handle();
    let task = tokio::spawn(host.run());
    tokio::time::timeout(grace, async {
        loop {
            let failed = store.inspect("tenant", failed).await.unwrap().unwrap();
            let healthy = store.inspect("tenant", healthy).await.unwrap().unwrap();
            if failed.status == JobStatus::Dead && healthy.status == JobStatus::Completed {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    stop.shutdown();
    tokio::time::timeout(grace, task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(handler.calls.load(Ordering::SeqCst), 4);
    assert_eq!(handler.exceptions.load(Ordering::SeqCst), 3);
    let attempts: i64 =
        sqlx::query_scalar("SELECT handling FROM raddle_policy_attempts WHERE job_id=$1")
            .bind(failed)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(attempts, 3);
    let facts: Vec<i32> = sqlx::query_scalar("SELECT id FROM business")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(facts, [7]);
}
