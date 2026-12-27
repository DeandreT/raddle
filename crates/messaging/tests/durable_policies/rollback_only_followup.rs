use super::{Handler, Owner, Poison, Running, TrackedFlush, Work, effects, setup};
use chrono::Utc;
use raddle::wire::{Codecs, Envelope};
use raddle_host::{Host, PollSettings, RestartPolicy, ServiceState, postgres_worker};
use raddle_policies::{Action, MemoryStatus, ReplaySafety};
use raddle_postgres::{Delivery, DeliveryKind, JobStatus, RetryPolicy, Store, Worker};
use sqlx::PgPool;
use std::collections::BTreeMap;
use std::sync::{Arc, atomic::Ordering};
use std::time::Duration;
use uuid::Uuid;

const DEADLINE: Duration = Duration::from_secs(30);
const LEGACY_QUEUE: &str = "legacy-rollback-host";

async fn submit_legacy(store: &Store, input: i32) -> Uuid {
    let mut scope = store.begin().await.unwrap();
    let mut job = Delivery::new(DeliveryKind::Local, LEGACY_QUEUE, Utc::now());
    job.max_attempts = 2;
    let id = scope
        .stage(
            "source",
            "tenant",
            &Envelope::encode(&Work(input)).unwrap(),
            &[job],
        )
        .await
        .unwrap()[0];
    scope.commit(Utc::now()).await.unwrap();
    id
}

async fn wait_legacy(store: &Store, id: Uuid, status: JobStatus) {
    loop {
        if store.inspect("tenant", id).await.unwrap().unwrap().status == status {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn legacy_host_keeps_polling_after_confirmed_rollback_only(pool: PgPool) {
    let store = setup(&pool).await;
    let handler = Arc::new(Handler::new(&pool, 0, Poison::Invalid, false));
    let failed = submit_legacy(&store, 0).await;
    let neighbor = submit_legacy(&store, 1).await;
    let mut worker = Worker::new(
        store.clone(),
        RetryPolicy::try_new(Duration::from_millis(1), Duration::from_millis(1), DEADLINE).unwrap(),
    );
    let legacy = Arc::clone(&handler);
    worker
        .handle::<Work, _>(LEGACY_QUEUE, Codecs::default(), move |work, scope| {
            let legacy = Arc::clone(&legacy);
            Box::pin(async move {
                legacy.apply(&work, scope).await;
                Ok(())
            })
        })
        .unwrap();
    let worker = Arc::new(worker);
    let settings = PollSettings::new(3, Duration::from_millis(2)).unwrap();
    let mut host = Host::new(DEADLINE).unwrap();
    host.service("legacy-worker", RestartPolicy::NEVER, move |context| {
        let worker = Arc::clone(&worker);
        async move { postgres_worker(&worker, settings, context).await }
    })
    .unwrap();
    let handle = host.handle();
    let observe = async {
        wait_legacy(&store, failed, JobStatus::Dead).await;
        wait_legacy(&store, neighbor, JobStatus::Completed).await;
        let victim = store.inspect("tenant", failed).await.unwrap().unwrap();
        assert_eq!(victim.attempts, 2);
        assert_eq!(victim.last_error.as_deref(), Some("rollback-only"));
        effects(&pool, 0, &[1], false).await;

        let later = submit_legacy(&store, 2).await;
        wait_legacy(&store, later, JobStatus::Completed).await;
        effects(&pool, 0, &[1, 2], false).await;
        assert_eq!(
            *handler.calls.lock().await,
            BTreeMap::from([(0, 2), (1, 1), (2, 1)])
        );

        handler.corrected.store(true, Ordering::SeqCst);
        assert!(
            store
                .replay(
                    "tenant",
                    failed,
                    "operator",
                    "corrected failed input",
                    Utc::now()
                )
                .await
                .unwrap()
        );
        wait_legacy(&store, failed, JobStatus::Completed).await;
        let snapshot = handle.snapshot();
        assert!(snapshot.ready);
        let [service] = snapshot.services.as_slice() else {
            panic!("expected only the legacy worker");
        };
        assert_eq!(service.attempt, 1);
        assert_eq!(service.state, ServiceState::Ready);
        handle.shutdown();
    };
    tokio::time::timeout(DEADLINE, async {
        tokio::try_join!(host.run(), async {
            observe.await;
            Ok(())
        })
    })
    .await
    .unwrap_or_else(|err| panic!("legacy worker did not settle and drain: {err:?}"))
    .unwrap_or_else(|err| panic!("legacy Host stopped with an error: {err:?}"));
    assert_eq!(
        *handler.calls.lock().await,
        BTreeMap::from([(0, 3), (1, 1), (2, 1)])
    );
    effects(&pool, 0, &[0, 1, 2], false).await;
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn strict_confirmed_rollback_without_outgoing_writes_is_order_local(pool: PgPool) {
    let store = setup(&pool).await;
    let mut handler = Handler::new(&pool, 0, Poison::Invalid, false);
    handler.stage_direct = false;
    let handler = Arc::new(handler);
    let flush = Arc::new(TrackedFlush::default());
    let name = "strict-no-outgoing";
    let mut running = Running::prepare(
        Owner::Durable,
        &store,
        name,
        Arc::clone(&handler),
        Arc::clone(&flush),
        Action::Immediate,
        ReplaySafety::Transactional,
    );
    let failed = running.admit(&store, name, 0).await;
    let neighbor = running.admit(&store, name, 1).await;
    running.start(&handler).await;
    running
        .wait(
            &store,
            &[
                (
                    failed,
                    MemoryStatus::DeadLetter {
                        replay_denied: false,
                    },
                ),
                (neighbor, MemoryStatus::Completed),
            ],
        )
        .await;
    running.wait_cleanup(&handler, 3).await;
    running.alive();
    running.stop().await;

    assert_eq!(handler.rolled_back.load(Ordering::SeqCst), 2);
    assert_eq!(handler.uncertain.load(Ordering::SeqCst), 0);
    handler.assert_cleanup(3, 2, 1);
    assert_eq!(flush.0.load(Ordering::SeqCst), 1);
    let failed_marker: (i64, bool) =
        sqlx::query_as("SELECT handling,uncertain FROM raddle_policy_attempts WHERE job_id=$1")
            .bind(failed)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(failed_marker, (2, false));

    // Recovery checks the entry marker only for active jobs. Verify the
    // neighbor's durable completion independently of that marker.
    let handling: i64 = sqlx::query_scalar(
        "SELECT p.handling FROM raddle_jobs j JOIN raddle_policy_attempts p ON p.job_id=j.id
         WHERE j.id=$1 AND j.status='completed' AND j.completed_at IS NOT NULL
           AND j.owner IS NULL AND j.lease_until IS NULL AND j.last_error IS NULL",
    )
    .bind(neighbor)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(handling, 1);
    let business: Vec<i32> = sqlx::query_scalar("SELECT id FROM business ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(business, [1]);
    let stored: Vec<Uuid> = sqlx::query_scalar("SELECT id FROM raddle_jobs ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap();
    let mut originals = [failed, neighbor];
    originals.sort_unstable();
    assert_eq!(stored, originals);
}
