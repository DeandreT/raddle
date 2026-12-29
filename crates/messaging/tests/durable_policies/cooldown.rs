use super::*;

async fn ordered(store: &Store, name: &str, value: i32) -> Uuid {
    let mut scope = store.begin().await.unwrap();
    let mut delivery = Delivery::new(DeliveryKind::Local, name, Utc::now());
    delivery.partition_key = Some("ordered".into());
    let id = scope
        .stage(
            "source",
            "tenant",
            &Envelope::encode(&Work(value)).unwrap(),
            &[delivery],
        )
        .await
        .unwrap()[0];
    scope.commit(Utc::now()).await.unwrap();
    id
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn confirmed_cooldown_survives_lease_loss_and_host_stop(pool: PgPool) {
    schema(&pool).await;
    let store = Store::new(pool.clone());
    sqlx::raw_sql(
        "CREATE FUNCTION cooldown_started() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
           PERFORM pg_notify('cooldown',NEW.id::text);
           RETURN NEW;
         END $$;
         CREATE TRIGGER cooldown_started AFTER UPDATE ON raddle_jobs
         FOR EACH ROW WHEN (NEW.status='completed' OR NEW.available_at > OLD.available_at)
         EXECUTE FUNCTION cooldown_started()",
    )
    .execute(&pool)
    .await
    .unwrap();
    for (name, value, stop) in [("lease-loss", 1, false), ("stop-reopen", 3, true)] {
        let handler = Arc::new(Handler::new(value));
        let open = || {
            let mut endpoint =
                DurableEndpoint::new(store.clone(), name, 2, RetryPolicy::default()).unwrap();
            endpoint.timeout(Duration::from_secs(1)).unwrap();
            endpoint
                .policies(policies(Action::Cooldown(Duration::from_secs(8))))
                .unwrap();
            endpoint
                .handle_policy::<Work, _>(
                    handler.clone(),
                    Arc::new(LocalOnlyFlush),
                    ReplaySafety::Transactional,
                )
                .unwrap();
            endpoint
        };
        let id = ordered(&store, name, value).await;
        let follower = ordered(&store, name, value + 10).await;
        let peer = stage(&store, name, value + 1).await;
        let mut listener = sqlx::postgres::PgListener::connect_with(&pool)
            .await
            .unwrap();
        listener.listen("cooldown").await.unwrap();
        let mut host = Host::new(Duration::from_secs(5)).unwrap();
        open().attach(&mut host, Duration::from_millis(20)).unwrap();
        let handle = host.handle();
        let task = tokio::spawn(host.run());
        let mut observed = tokio::time::timeout(Duration::from_secs(5), async {
            [
                listener.recv().await.unwrap().payload().to_owned(),
                listener.recv().await.unwrap().payload().to_owned(),
            ]
        })
        .await
        .unwrap();
        observed.sort();
        let mut expected = [id.to_string(), peer.to_string()];
        expected.sort();
        assert_eq!(observed, expected);
        let (lease, due, attempts, handling, uncertain): (chrono::DateTime<Utc>,chrono::DateTime<Utc>,i32,i64,bool) =
            sqlx::query_as("SELECT lease_until,available_at,attempts,handling,uncertain FROM raddle_jobs j JOIN raddle_policy_attempts p ON p.job_id=j.id WHERE j.id=$1 AND status='active'")
                .bind(id).fetch_one(&pool).await.unwrap();
        assert_eq!((attempts, handling, uncertain), (1, 1, false));
        assert_eq!(handler.exceptions.load(Ordering::SeqCst), 1);
        assert!(due >= lease + chrono::Duration::seconds(2));
        handler.corrected.store(true, Ordering::SeqCst);
        let mut running = Some(task);
        if stop {
            handle.shutdown();
            running.take().unwrap().await.unwrap().unwrap();
        }
        let successor = open();
        tokio::time::sleep((lease - Utc::now()).to_std().unwrap() + Duration::from_millis(50))
            .await;
        assert!(Utc::now() < due);
        assert_eq!(successor.run_once().await.unwrap(), 0);
        assert_eq!(handler.calls.load(Ordering::SeqCst), 2);
        assert_eq!(handler.disposed.load(Ordering::SeqCst), 2);
        assert_eq!(
            store
                .inspect("tenant", follower)
                .await
                .unwrap()
                .unwrap()
                .status,
            JobStatus::Ready
        );
        assert_eq!(
            store.inspect("tenant", peer).await.unwrap().unwrap().status,
            JobStatus::Completed
        );
        tokio::time::sleep((due - Utc::now()).to_std().unwrap() + Duration::from_millis(10)).await;
        if let Some(task) = running {
            let completed = tokio::time::timeout(Duration::from_secs(5), listener.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(completed.payload(), id.to_string());
            let next = tokio::time::timeout(Duration::from_secs(5), listener.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(next.payload(), follower.to_string());
            handle.shutdown();
            task.await.unwrap().unwrap();
        } else {
            assert_eq!(successor.run_once().await.unwrap(), 1);
            assert_eq!(
                store.inspect("tenant", id).await.unwrap().unwrap().status,
                JobStatus::Completed
            );
            assert_eq!(successor.run_once().await.unwrap(), 1);
        }
        let final_state: (i32, i64, bool) = sqlx::query_as(
            "SELECT attempts,handling,uncertain FROM raddle_jobs j JOIN raddle_policy_attempts p ON p.job_id=j.id WHERE j.id=$1 AND status='completed'",
        ).bind(id).fetch_one(&pool).await.unwrap();
        // Ordinary completion makes the job terminal; the attempt row retains
        // its entry marker, which fences only active jobs.
        assert_eq!(final_state, (2, 2, true));
        assert_eq!(handler.calls.load(Ordering::SeqCst), 4);
        assert_eq!(successor.run_once().await.unwrap(), 0);
    }
    let rows: Vec<i32> = sqlx::query_scalar("SELECT id FROM business ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(rows, [1, 2, 3, 4, 11, 13]);
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn cooldown_requires_confirmed_rollback_and_repair(pool: PgPool) {
    schema(&pool).await;
    let store = Store::new(pool.clone());
    for (name, ambiguous) in [("rollback-lost", true), ("repair-failed", false)] {
        let mut handler = Handler::new(42);
        handler.terminate_backend = ambiguous;
        let handler = Arc::new(handler);
        let repairs = Arc::new(AtomicUsize::new(0));
        let seen = repairs.clone();
        let mut set = PolicySet::default();
        set.global(Rule {
            filter: ErrorFilter::typed::<TypedFailure>(),
            plan: Plan::new(
                vec![Step::new(Action::Cooldown(Duration::from_millis(50)))],
                Tail::Terminal(Action::DeadLetter),
                Jitter::None,
            )
            .unwrap()
            .with_recovery(
                1,
                move |_| {
                    seen.fetch_add(1, Ordering::SeqCst);
                    Box::pin(async { Err(raddle_policies::DriverError::RecoveryFailed) })
                },
                None,
            )
            .unwrap(),
        });
        let worker = endpoint(
            &store,
            name,
            1,
            handler.clone(),
            EndpointPolicies::new(set),
            Arc::new(LocalOnlyFlush),
        );
        let id = stage(&store, name, 42).await;
        assert_eq!(worker.run_once().await.unwrap(), 1);
        assert_eq!(repairs.load(Ordering::SeqCst), usize::from(!ambiguous));
        assert_eq!(handler.calls.load(Ordering::SeqCst), 1);
        let state: (i32,i64,bool) = sqlx::query_as("SELECT attempts,handling,uncertain FROM raddle_jobs j JOIN raddle_policy_attempts p ON p.job_id=j.id WHERE j.id=$1 AND status='active'")
            .bind(id).fetch_one(&pool).await.unwrap();
        assert_eq!(state, (1, 1, true));
        assert!(
            store
                .claim_policy_for(
                    name,
                    1,
                    Duration::from_secs(6),
                    Utc::now() + chrono::Duration::minutes(2)
                )
                .await
                .unwrap()
                .is_empty()
        );
    }
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn short_cooldown_retries_inline_only_while_unexpired(pool: PgPool) {
    schema(&pool).await;
    let store = Store::new(pool.clone());
    for (name, expires) in [("inline-live", false), ("inline-expired", true)] {
        let handler = Arc::new(Handler::new(42));
        let corrected = handler.clone();
        let mut set = PolicySet::default();
        set.global(Rule {
            filter: ErrorFilter::typed::<TypedFailure>(),
            plan: Plan::new(
                vec![Step::new(Action::Cooldown(Duration::from_secs(2)))],
                Tail::Terminal(Action::DeadLetter),
                Jitter::None,
            )
            .unwrap()
            .with_recovery(
                1,
                move |_| {
                    corrected.corrected.store(true, Ordering::SeqCst);
                    Box::pin(async { Ok(()) })
                },
                None,
            )
            .unwrap(),
        });
        let worker = endpoint(
            &store,
            name,
            1,
            handler.clone(),
            EndpointPolicies::new(set),
            Arc::new(LocalOnlyFlush),
        );
        let mut scope = store.begin().await.unwrap();
        let mut delivery = Delivery::new(DeliveryKind::Local, name, Utc::now());
        if expires {
            delivery.expires_at = Some(Utc::now() + chrono::Duration::seconds(1));
        }
        let id = scope
            .stage(
                "source",
                "tenant",
                &Envelope::encode(&Work(42)).unwrap(),
                &[delivery],
            )
            .await
            .unwrap()[0];
        scope.commit(Utc::now()).await.unwrap();
        let start = tokio::time::Instant::now();
        assert_eq!(worker.run_once().await.unwrap(), 1);
        assert!(start.elapsed() >= Duration::from_secs(2));
        assert_eq!(
            handler.calls.load(Ordering::SeqCst),
            if expires { 1 } else { 2 }
        );
        let state: (i32,i64,bool) = sqlx::query_as("SELECT attempts,handling,uncertain FROM raddle_jobs j JOIN raddle_policy_attempts p ON p.job_id=j.id WHERE j.id=$1")
            .bind(id).fetch_one(&pool).await.unwrap();
        assert_eq!(state, if expires { (1, 1, false) } else { (2, 2, true) });
        if expires {
            assert!(
                store
                    .claim_policy_for(
                        name,
                        1,
                        Duration::from_secs(6),
                        Utc::now() + chrono::Duration::minutes(2)
                    )
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
        assert_eq!(
            store.inspect("tenant", id).await.unwrap().unwrap().status,
            if expires {
                JobStatus::Dead
            } else {
                JobStatus::Completed
            }
        );
    }
}
