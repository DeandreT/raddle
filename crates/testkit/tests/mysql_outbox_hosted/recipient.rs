use std::{collections::BTreeMap, future::Future, sync::Arc, time::Duration};

use raddle_host::{Host, RestartPolicy, ServiceContext, ServiceFailure, ServiceState};

use super::{
    Codecs, Envelope, Error, MySqlPool, Order, Outcome, State, Store, Utc, Uuid, WAIT, WireMessage,
    Worker, create_effects, database, installed_migrations, misleading, quantity, send, worker,
    write_effect,
};

// An application service factory supplies one bounded provider poll. Host owns
// the task and shutdown, while the application chooses cadence and error policy.
async fn serve<Fut>(
    mut context: ServiceContext,
    mut poll: impl FnMut() -> Fut,
) -> Result<(), ServiceFailure>
where
    Fut: Future<Output = Result<bool, Error>>,
{
    while !*context.shutdown().borrow() {
        let worked = poll().await.map_err(|error| match error {
            Error::Database(_) | Error::Timeout => ServiceFailure::Transient,
            _ => ServiceFailure::Permanent,
        })?;
        context.set_ready(true);
        if !worked {
            tokio::select! {
                biased;
                () = context.cancelled() => break,
                () = tokio::time::sleep(Duration::from_millis(5)) => {},
            }
        }
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn registered_host_recovers_offline_marks_and_dispatches_the_originals() {
    #[derive(serde::Serialize, serde::Deserialize)]
    struct OtherOrder;

    impl WireMessage for OtherOrder {
        const NAME: &'static str = "fixture.mysql-host-other";
        const VERSION: u32 = 1;
    }

    let pool = database().await;
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    let journal = installed_migrations(&pool).await;
    create_effects(&pool).await;
    let queue = store.native_queue("tenant-a", "orders").unwrap();
    let neighbor = store.native_queue("tenant-b", "orders").unwrap();
    queue.provision().await.unwrap();
    neighbor.provision().await.unwrap();
    let originals = [
        misleading(Uuid::from_u128(1), 19),
        misleading(Uuid::from_u128(3), 37),
    ];
    let other = Envelope::with_identity(Uuid::from_u128(2), Utc::now(), &OtherOrder).unwrap();
    for (tenant, queue, envelope) in [
        ("tenant-a", &queue, &originals[0]),
        ("tenant-a", &queue, &originals[1]),
        ("tenant-b", &neighbor, &originals[0]),
    ] {
        let id = send(&store, tenant, "orders", envelope.clone()).await;
        assert_eq!(queue.admit_once().await.unwrap(), Some(id));
        let reject = worker(queue, tenant, "orders", envelope.clone(), true);
        assert_eq!(reject.run_once().await.unwrap(), Outcome::DeadLettered(id));
    }
    let other_id = send(&store, "tenant-a", "orders", other.clone()).await;
    assert_eq!(queue.admit_once().await.unwrap(), Some(other_id));
    let reject = worker(&queue, "tenant-a", "orders", originals[0].clone(), true);
    assert_eq!(
        reject.run_once().await.unwrap(),
        Outcome::DeadLettered(other_id)
    );
    let archived = misleading(Uuid::from_u128(4), 41);
    let archived_id = send(&store, "tenant-a", "orders", archived.clone()).await;
    assert_eq!(queue.admit_once().await.unwrap(), Some(archived_id));
    let reject_archived = worker(&queue, "tenant-a", "orders", archived.clone(), true);
    assert_eq!(
        reject_archived.run_once().await.unwrap(),
        Outcome::DeadLettered(archived_id)
    );
    let episode = queue.dead_letter(archived_id).await.unwrap().unwrap();
    assert!(queue.archive_dead_letter(&episode).await.unwrap());

    assert_eq!(
        queue
            .request_replay_all_dead_letters_by_contract(Order::NAME, "operator", "host offline")
            .await
            .unwrap(),
        2
    );
    let first = queue.pending_replays(None, 1).await.unwrap();
    let second = queue.pending_replays(Some(first[0].id()), 1).await.unwrap();
    assert_eq!(
        [first[0].id(), second[0].id()],
        [originals[0].id(), originals[1].id()]
    );
    assert!(
        queue
            .pending_replays(Some(second[0].id()), 1)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(neighbor.pending_replays(None, 10).await.unwrap().is_empty());
    for original in &originals {
        let id = original.id();
        assert_eq!(
            queue.delivery_state(id).await.unwrap(),
            Some(State::DeadLettered)
        );
        assert_eq!(quantity(&pool, "tenant-a", "orders", id).await, None);
    }
    assert_eq!(reject.run_once().await.unwrap(), Outcome::Idle);
    let options = pool.connect_options().as_ref().clone();
    pool.close().await;

    // Normal app startup: reopen its store, configure the recipient and
    // register both services before running the host.
    let pool = MySqlPool::connect_with(options).await.unwrap();
    let store = Store::new(pool.clone());
    let queue = Arc::new(store.native_queue("tenant-a", "orders").unwrap());
    let neighbor = store.native_queue("tenant-b", "orders").unwrap();
    let expected: BTreeMap<_, _> = originals
        .iter()
        .map(|original| (original.id(), original.to_vec().unwrap()))
        .collect();
    let mut recipient = Worker::for_native_queue(&queue, WAIT).unwrap();
    let expected = Arc::new(expected);
    recipient
        .handle::<Order, _>(Codecs::default(), move |order, mut scope| {
            let expected = Arc::clone(&expected);
            Box::pin(async move {
                assert_eq!(scope.tenant(), "tenant-a");
                assert_eq!(scope.native_destination(), Some("orders"));
                assert_eq!(
                    scope.envelope().to_vec().unwrap(),
                    expected[&scope.envelope().id()]
                );
                write_effect(&mut scope, order).await
            })
        })
        .unwrap();
    let recipient = Arc::new(recipient);
    let mut host = Host::new(Duration::from_secs(5)).unwrap();
    let recovery = Arc::clone(&queue);
    host.service(
        "mysql-replay-recovery",
        RestartPolicy::NEVER,
        move |context| {
            let queue = Arc::clone(&recovery);
            async move {
                serve(context, || async {
                    Ok(queue.recover_replay_once().await?.is_some())
                })
                .await
            }
        },
    )
    .unwrap();
    host.service("mysql-recipient", RestartPolicy::NEVER, move |context| {
        let recipient = Arc::clone(&recipient);
        async move {
            serve(context, || async {
                Ok(recipient.run_once().await? != Outcome::Idle)
            })
            .await
        }
    })
    .unwrap();
    let handle = host.handle();
    assert!(!handle.snapshot().running);
    assert_eq!(queue.pending_replays(None, 10).await.unwrap().len(), 2);
    let mut run = tokio::spawn(host.run());
    let observed = tokio::select! {
        result = &mut run => panic!("host stopped before the replayed deliveries settled: {result:?}"),
        result = tokio::time::timeout(WAIT, async {
            loop {
                if handle.snapshot().ready
                    && quantity(&pool, "tenant-a", "orders", originals[0].id()).await == Some(19)
                    && quantity(&pool, "tenant-a", "orders", originals[1].id()).await == Some(37)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }) => result,
    };
    handle.shutdown();
    run.await.unwrap().unwrap();
    observed.unwrap();
    let stopped = handle.snapshot();
    assert!(!stopped.running && !stopped.ready);
    assert!(
        stopped
            .services
            .iter()
            .all(|s| s.attempt == 1 && s.state == ServiceState::Stopped)
    );

    assert!(queue.pending_replays(None, 10).await.unwrap().is_empty());
    let audits: Vec<(Uuid, u64)> = sqlx::query_as(
        "SELECT envelope_id, failure_episode FROM raddle_mysql_native_replay_audit
         WHERE tenant='tenant-a' AND destination='orders' AND actor='operator'
               AND reason='host offline' ORDER BY envelope_id",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(audits, [(originals[0].id(), 1), (originals[1].id(), 1)]);
    for original in &originals {
        assert_eq!(
            queue.delivery_state(original.id()).await.unwrap(),
            Some(State::Completed)
        );
    }
    for (queue, tenant, envelope) in [
        (&*queue, "tenant-a", &other),
        (&*queue, "tenant-a", &archived),
        (&neighbor, "tenant-b", &originals[0]),
    ] {
        let id = envelope.id();
        assert_eq!(
            queue.delivery_state(id).await.unwrap(),
            Some(State::DeadLettered)
        );
        assert_eq!(queue.replay_requested_at(id).await.unwrap(), None);
        assert_eq!(
            queue.received(id).await.unwrap().unwrap().to_vec().unwrap(),
            envelope.to_vec().unwrap()
        );
        assert_eq!(quantity(&pool, tenant, "orders", id).await, None);
    }
    assert!(
        queue
            .dead_letter(archived_id)
            .await
            .unwrap()
            .unwrap()
            .archived_at()
            .is_some()
    );
    assert_eq!(installed_migrations(&pool).await, journal);
    pool.close().await;
}
