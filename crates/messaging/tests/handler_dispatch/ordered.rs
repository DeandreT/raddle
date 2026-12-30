use super::*;
use raddle_messaging::composition::{ChainError, CompositionFailure};
use raddle_messaging::handler_routing::GroupCommit;
use uuid::Uuid;

async fn assert_prefix(pool: &PgPool, id: i32, commits: &[GroupCommit]) {
    let facts = sqlx::query_as::<_, (i32, String, i64)>(
        "SELECT member,phase,tx FROM facts WHERE id=$1 ORDER BY member,phase",
    )
    .bind(id)
    .fetch_all(pool)
    .await
    .unwrap();
    assert_eq!(facts.len(), 2 * commits.len());
    let mut transactions = std::collections::HashSet::new();
    for (index, commit) in commits.iter().enumerate() {
        let member = index as i32 + 1;
        let tx = facts[2 * index].2;
        assert!(transactions.insert(tx));
        assert_eq!(facts[2 * index], (member, "handle".into(), tx));
        assert_eq!(facts[2 * index + 1], (member, "inline".into(), tx));
        assert_eq!(commit.receipt.tenant, "tenant");
        assert_eq!(commit.receipt.jobs.len(), 1);
        let bytes: Vec<u8> = sqlx::query_scalar(
            "SELECT envelope FROM raddle_jobs WHERE id=$1 AND destination='children' AND tenant='tenant'",
        )
        .bind(commit.receipt.jobs[0])
        .fetch_one(pool)
        .await
        .unwrap();
        let outgoing = Envelope::from_slice(&bytes, Default::default()).unwrap();
        assert_eq!(outgoing.causation_id(), Some(commit.envelope_id));
        let Child(work, group) = outgoing.decode().unwrap();
        assert_eq!((work, group), (id, member));
    }
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn ordered_invocation_commits_only_the_declared_prefix(pool: PgPool) {
    schema(&pool).await;
    let log = Arc::new(Mutex::new(Vec::new()));
    let a = Arc::new(Member::<1>::new(&log));
    let b = Arc::new(Member::<2>::new(&log));
    let c = Arc::new(Member::<3>::new(&log));
    a.fail.store(1, Ordering::SeqCst);
    b.fail.store(2, Ordering::SeqCst);
    c.fail.store(3, Ordering::SeqCst);
    b.requires_first.store(true, Ordering::SeqCst);
    let mut builder = builder();
    let mut host = Host::new(Duration::from_secs(5)).unwrap();
    executions(&mut builder, &mut host);
    let (dispatch, plan) = HandlerSet::<Work, _>::new(Then::new(
        Group::new("third", a.clone()),
        Then::new(
            Group::new("second", b.clone()),
            Group::new("first", c.clone()),
        ),
    ))
    .behavior(MultipleHandlerBehavior::Separated)
    .sticky("third", "z")
    .unwrap()
    .sticky("second", "m")
    .unwrap()
    .sticky("first", "a")
    .unwrap()
    .register_ordered(
        &mut builder,
        "orders",
        Store::new(pool.clone()),
        Arc::new(LocalOnlyFlush),
    )
    .unwrap();
    assert!(dispatch.global.is_none());
    assert_eq!(
        plan.selections().collect::<Vec<_>>(),
        [("third", "z"), ("second", "m"), ("first", "a")]
    );
    let bus = builder.build();
    attach(dispatch.owners, &bus, &mut host);
    let stop = host.handle();
    let task = tokio::spawn(host.run());
    let groups = ["third", "second", "first"];
    let mut jobs = 0_i64;
    for id in 1..=4 {
        log.lock().unwrap().clear();
        let trace = Arc::new(Mutex::new(Vec::<Envelope>::new()));
        let mut input = Envelope::encode(&Work(id)).unwrap();
        if id % 2 == 0 {
            input = input.correlated(Uuid::new_v4(), Uuid::new_v4()).unwrap();
        }
        let parent = input.id();
        let correlation = input.correlation_id().unwrap_or(parent);
        let context =
            MessageContext::new(origin(), input, Utc::now()).with_local_data(trace.clone());
        let outcome = bus.invoke_all_scoped(&plan, context).await;
        let count = (id - 1) as usize;
        let commits = if id == 4 {
            outcome.unwrap()
        } else {
            let error = outcome.unwrap_err();
            assert_eq!(error.contract, Work::NAME);
            assert_eq!(error.group, groups[count]);
            assert_eq!(error.unstarted, groups[count + 1..]);
            assert_eq!(error.envelope_id, trace.lock().unwrap()[count].id());
            let Failure::Handler(CompositionFailure(Failure::Handler(cause))) = error.cause else {
                panic!("missing concrete member failure");
            };
            match (id, cause) {
                (1, ChainError::First(Failure::Handler(Fault)))
                | (
                    2,
                    ChainError::Second(Failure::Handler(ChainError::First(Failure::Handler(
                        Fault,
                    )))),
                )
                | (
                    3,
                    ChainError::Second(Failure::Handler(ChainError::Second(Failure::Handler(
                        Fault,
                    )))),
                ) => {}
                other => panic!("unexpected failure: {other:?}"),
            }
            error.committed
        };
        assert_eq!(
            commits.iter().map(|c| c.group.as_str()).collect::<Vec<_>>(),
            groups[..count]
        );
        assert!(commits.iter().all(|c| c.post_commit.is_ok()));
        {
            let envelopes = trace.lock().unwrap();
            let mut ids = std::collections::HashSet::from([parent]);
            assert_eq!(envelopes.len(), id.min(3) as usize);
            for (index, envelope) in envelopes.iter().enumerate() {
                assert!(ids.insert(envelope.id()));
                assert_eq!(envelope.causation_id(), Some(parent));
                assert_eq!(envelope.correlation_id(), Some(correlation));
                if let Some(commit) = commits.get(index) {
                    assert_eq!(envelope.id(), commit.envelope_id);
                }
            }
        }
        let lifecycle: Vec<_> = log
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, phase)| matches!(phase.as_str(), "Create" | "Dispose"))
            .map(|(n, phase)| (*n, phase == "Create"))
            .collect();
        assert_eq!(
            lifecycle,
            (1..=id.min(3))
                .flat_map(|n| [(n, true), (n, false)])
                .collect::<Vec<_>>()
        );
        assert_prefix(&pool, id, &commits).await;
        jobs += count as i64;
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs")
                .fetch_one(&pool)
                .await
                .unwrap(),
            jobs
        );
    }
    // Inject an unknown outcome at COMMIT, after the second member staged its
    // outgoing work. The caller must not treat this as an ordinary rejection.
    sqlx::raw_sql(
        "CREATE FUNCTION uncertain_member() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
           RAISE EXCEPTION 'completion unknown' USING ERRCODE='40003';
         END $$;
         CREATE CONSTRAINT TRIGGER uncertain AFTER INSERT ON facts
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.member=2)
         EXECUTE FUNCTION uncertain_member();",
    )
    .execute(&pool)
    .await
    .unwrap();
    let before = c.created.load(Ordering::SeqCst);
    let error = bus.invoke_all_scoped(&plan, context(5)).await.unwrap_err();
    assert!(matches!(error.cause, Failure::UncertainDatabase(_)));
    assert_eq!(error.group, "second");
    assert_eq!(error.unstarted, ["first"]);
    assert_eq!(error.committed.len(), 1);
    assert_prefix(&pool, 5, &error.committed).await;
    assert_eq!(c.created.load(Ordering::SeqCst), before);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM raddle_jobs")
            .fetch_one(&pool)
            .await
            .unwrap(),
        jobs + 1
    );
    stop.shutdown();
    task.await.unwrap().unwrap();
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn ordered_cancellation_joins_committed_cleanup_without_starting_next(pool: PgPool) {
    schema(&pool).await;
    let log = Arc::new(Mutex::new(Vec::new()));
    let gate = Arc::new(Semaphore::new(0));
    let mut first = Member::<1>::new(&log);
    first.dispose_gate = Some(gate.clone());
    first.after_fail.store(true, Ordering::SeqCst);
    let first = Arc::new(first);
    let second = Arc::new(Member::<2>::new(&log));
    let mut builder = builder();
    let mut host = Host::new(Duration::from_secs(5)).unwrap();
    executions(&mut builder, &mut host);
    let (dispatch, plan) = HandlerSet::<Work, _>::new(Then::new(
        Group::new("a", first.clone()),
        Group::new("b", second.clone()),
    ))
    .behavior(MultipleHandlerBehavior::Classic)
    .register_ordered(
        &mut builder,
        "orders",
        Store::new(pool.clone()),
        Arc::new(LocalOnlyFlush),
    )
    .unwrap();
    assert!(dispatch.global.is_some());
    let bus = builder.build();
    attach(dispatch.owners, &bus, &mut host);
    let stop = host.handle();
    let task = tokio::spawn(host.run());
    let input = context(7);
    let cancel = input.cancellation().clone();
    let call = tokio::spawn(async move { bus.invoke_all_scoped(&plan, input).await });
    tokio::time::timeout(Duration::from_secs(5), first.disposing.notified())
        .await
        .unwrap();
    cancel.cancel();
    assert_eq!(rows(&pool).await, [(7, 1)]);
    assert!(!call.is_finished());
    gate.add_permits(1);
    let error = call.await.unwrap().unwrap_err();
    assert_eq!(error.group, "b");
    assert!(matches!(error.cause, Failure::Cancelled));
    assert_eq!(error.committed.len(), 1);
    assert_eq!(
        error.committed[0].post_commit,
        Err(PostCommitError::Callback)
    );
    assert_prefix(&pool, 7, &error.committed).await;
    assert_eq!(second.created.load(Ordering::SeqCst), 0);
    stop.shutdown();
    task.await.unwrap().unwrap();
}
