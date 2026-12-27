use super::*;

#[sqlx::test(migrations = false)]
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

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn failed_and_pending_repairs_leave_uncertain_claims_without_blocking_neighbors(
    pool: PgPool,
) {
    schema(&pool).await;
    let store = Store::new(pool.clone());
    #[derive(Clone, Copy)]
    enum Repair {
        Failed,
        Pending,
        #[cfg(panic = "unwind")]
        Construction,
        #[cfg(panic = "unwind")]
        Poll,
    }
    let cases = [
        ("failed-repair", Repair::Failed, 7),
        ("pending-repair", Repair::Pending, 8),
        #[cfg(panic = "unwind")]
        ("construct-repair", Repair::Construction, 9),
        #[cfg(panic = "unwind")]
        ("poll-repair", Repair::Poll, 10),
    ];
    for (name, repair, neighbor) in cases {
        let failed = stage(&store, name, 42).await;
        let healthy = stage(&store, name, neighbor).await;
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        let mut policies = PolicySet::default();
        policies.global(Rule {
            filter: ErrorFilter::typed::<TypedFailure>(),
            plan: Plan::do_then_retry(3, move |_| {
                observed.fetch_add(1, Ordering::SeqCst);
                #[cfg(panic = "unwind")]
                if matches!(repair, Repair::Construction) {
                    panic!("construct repair");
                }
                Box::pin(async move {
                    #[cfg(panic = "unwind")]
                    if matches!(repair, Repair::Poll) {
                        tokio::task::yield_now().await;
                        panic!("poll repair");
                    }
                    if matches!(repair, Repair::Pending) {
                        std::future::pending().await
                    } else {
                        Err(raddle_policies::DriverError::RecoveryFailed)
                    }
                })
            })
            .unwrap(),
        });
        let handler = Arc::new(Handler::new(42));
        let mut worker =
            DurableEndpoint::new(store.clone(), name, 1, RetryPolicy::default()).unwrap();
        worker.timeout(Duration::from_secs(2)).unwrap();
        worker.policies(EndpointPolicies::new(policies)).unwrap();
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
            while store
                .inspect("tenant", healthy)
                .await
                .unwrap()
                .unwrap()
                .status
                != JobStatus::Completed
            {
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
        assert_eq!(handler.calls.load(Ordering::SeqCst), 2);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            store
                .inspect("tenant", failed)
                .await
                .unwrap()
                .unwrap()
                .status,
            JobStatus::Active
        );
        let marker: (i64, bool) =
            sqlx::query_as("SELECT handling,uncertain FROM raddle_policy_attempts WHERE job_id=$1")
                .bind(failed)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(marker, (1, true));
        assert!(
            store
                .claim_policy_for(
                    name,
                    1,
                    Duration::from_secs(5),
                    Utc::now() + chrono::Duration::minutes(1)
                )
                .await
                .unwrap()
                .is_empty()
        );
    }
    let facts: Vec<i32> = sqlx::query_scalar("SELECT id FROM business ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(facts, cases.map(|(_, _, neighbor)| neighbor));
}
