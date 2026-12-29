use super::*;
use chrono::DateTime;
use sqlx::postgres::PgListener;

async fn settled(listener: &mut PgListener, id: Uuid, status: &str) {
    let event = listener.recv().await.unwrap();
    assert_eq!(event.payload(), format!("{id}:{status}"));
}

async fn pause(pool: &PgPool, id: Uuid, attempts: i64) -> DateTime<Utc> {
    let (until, handling, uncertain, eligible): (DateTime<Utc>, i64, bool, bool) = sqlx::query_as(
        "SELECT p.paused_until, a.handling, a.uncertain,
                j.status='ready' AND j.owner IS NULL AND j.lease_until IS NULL
                AND j.available_at <= clock_timestamp() AND clock_timestamp() < p.paused_until
         FROM raddle_jobs j JOIN raddle_policy_attempts a ON a.job_id=j.id
         JOIN raddle_endpoint_policy_pauses p ON p.destination=j.destination WHERE j.id=$1",
    )
    .bind(id)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!((handling, uncertain, eligible), (attempts, false, true));
    until
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn hosted_circuit_retrips_then_recovers_without_early_or_duplicate_work(pool: PgPool) {
    schema(&pool).await;
    // Observe committed claims and settlements without moving either clock or
    // changing the pause row. A requeue is due immediately, even during a trip.
    sqlx::raw_sql(
        "CREATE TABLE claims (job uuid, at_time timestamptz);
         CREATE FUNCTION observe_circuit() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
           IF NEW.status='active' THEN
             INSERT INTO claims VALUES (NEW.id, clock_timestamp());
           ELSIF OLD.status='active' THEN
             PERFORM pg_notify('circuit_result', NEW.id::text || ':' || NEW.status);
           END IF;
           RETURN NEW;
         END $$;
         CREATE TRIGGER observe AFTER UPDATE ON raddle_jobs FOR EACH ROW
         WHEN (OLD.status IS DISTINCT FROM NEW.status) EXECUTE FUNCTION observe_circuit();",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut listener = PgListener::connect_with(&pool).await.unwrap();
    listener.listen("circuit_result").await.unwrap();
    let store = Store::new(pool.clone());
    let a = Arc::new(Handler::new(7));
    let b = Arc::new(Handler::new(-1));
    let mut rules = PolicySet::default();
    rules.global(Rule {
        filter: ErrorFilter::typed::<TypedFailure>(),
        plan: Plan::new(
            vec![Step::new(Action::Requeue), Step::new(Action::Requeue)],
            Tail::Terminal(Action::DeadLetter),
            Jitter::None,
        )
        .unwrap(),
    });
    // One warm-up success and one failure reach exactly 50%. The next single
    // failure is below the sample minimum: only a failed probe can trip again.
    let circuit = CircuitBreaker::new(CircuitOptions {
        minimum_samples: 2,
        failure_basis_points: 5000,
        pause: Duration::from_secs(3),
        ..Default::default()
    })
    .unwrap();
    let mut host = Host::new(Duration::from_secs(5)).unwrap();
    for (name, handler, policy) in [
        (
            "orders",
            a.clone(),
            EndpointPolicies::new(rules).with_circuit(circuit),
        ),
        ("other", b.clone(), policies(Action::Immediate)),
    ] {
        endpoint(&store, name, 1, handler, policy, Arc::new(LocalOnlyFlush))
            .attach(&mut host, Duration::from_millis(25))
            .unwrap();
    }
    let stop = host.handle();
    let exercise = async {
        let warm = stage(&store, "orders", 6).await;
        settled(&mut listener, warm, "completed").await;
        let failed = stage(&store, "orders", 7).await;
        settled(&mut listener, failed, "ready").await;
        let first = pause(&pool, failed, 1).await;
        let peer = stage(&store, "other", 8).await;
        settled(&mut listener, peer, "completed").await;
        assert_eq!(pause(&pool, failed, 1).await, first);
        assert_eq!(a.calls.load(Ordering::SeqCst), 2);
        let committed: Vec<i32> = sqlx::query_scalar("SELECT id FROM business ORDER BY id")
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(committed, [6, 8]);

        settled(&mut listener, failed, "ready").await;
        let second = pause(&pool, failed, 2).await;
        assert!(second > first);
        assert_eq!(a.calls.load(Ordering::SeqCst), 3);
        a.corrected.store(true, Ordering::SeqCst);
        let following = stage(&store, "orders", 9).await;
        settled(&mut listener, failed, "completed").await;
        settled(&mut listener, following, "completed").await;
        stop.shutdown();
        (warm, failed, peer, following, first, second)
    };
    let (joined, (warm, failed, peer, following, first, second)) =
        tokio::time::timeout(Duration::from_secs(45), async {
            tokio::join!(host.run(), exercise)
        })
        .await
        .unwrap();
    joined.unwrap();
    let last_pause: DateTime<Utc> = sqlx::query_scalar(
        "SELECT paused_until FROM raddle_endpoint_policy_pauses WHERE destination='orders'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(last_pause, second);
    let times: Vec<DateTime<Utc>> =
        sqlx::query_scalar("SELECT at_time FROM claims WHERE job=$1 ORDER BY at_time")
            .bind(failed)
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(times.len(), 3);
    assert!(times[0] < first && times[1] >= first && times[1] < second && times[2] >= second);
    // Requeued jobs above must be safe to claim again. For a completed job,
    // the atomic completion and released lease establish terminal custody.
    for (id, attempts) in [(warm, 1), (failed, 3), (peer, 1), (following, 1)] {
        let state: (String, i32, i64, bool, i64) = sqlx::query_as(
            "SELECT j.status, j.attempts, a.handling,
                    j.completed_at IS NOT NULL AND j.owner IS NULL AND j.lease_until IS NULL,
                    (SELECT count(*) FROM claims WHERE job=j.id)
             FROM raddle_jobs j JOIN raddle_policy_attempts a ON a.job_id=j.id WHERE j.id=$1",
        )
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            state,
            (
                "completed".into(),
                attempts,
                i64::from(attempts),
                true,
                i64::from(attempts)
            )
        );
    }
    let committed: Vec<i32> = sqlx::query_scalar("SELECT id FROM business ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(committed, [6, 7, 8, 9]);
    for (handler, calls) in [(a, 5), (b, 1)] {
        assert_eq!(handler.calls.load(Ordering::SeqCst), calls);
        assert_eq!(handler.disposed.load(Ordering::SeqCst), calls);
    }
}
