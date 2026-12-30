use super::*;
use raddle_batching::postgres::TrackingSession;

#[sqlx::test]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn pending_counts_originals_until_commit_then_only_the_retried_unit(pool: PgPool) {
    setup(&pool).await;
    let batches = BatchStore::new(pool.clone());
    let q = queue("gate");
    assert_eq!(batches.pending("a", &q).await.unwrap(), 0);
    let ids = seed(
        &pool,
        "a",
        Some("group"),
        "gate",
        &[(1, "A", None), (2, "B", None), (3, "A", None)],
    )
    .await;
    let session = TrackingSession::new("a", ids.clone()).unwrap();
    assert_eq!(batches.pending("a", &q).await.unwrap(), 3);
    assemble(&batches, "gate", 3, true).await;
    let claim = batches.claim(&q, now(), lease()).await.unwrap().unwrap();
    let mut execution = batches.execution(&claim, now(), timeout()).await.unwrap();
    assert_eq!(execution.input().len(), 2);
    let originals = execution.members();
    assert_eq!(originals.len(), 3);
    let wire_ids: Vec<Uuid> =
        sqlx::query_scalar("SELECT message_id FROM raddle_jobs WHERE id=ANY($1) ORDER BY sequence")
            .bind(&ids)
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(wire_ids.len(), 3);
    for ((member, id), wire_id) in originals.iter().zip(&ids).zip(wire_ids) {
        assert_eq!(member.context.delivery_id, *id);
        assert_eq!(member.context.id, wire_id);
        assert_eq!(member.context.sent_at, now() - TimeDelta::seconds(1));
        assert_eq!(member.context.attempt, 1);
    }
    let retry_wire_id = originals[1].context.id;
    let resolution = Resolution::named(originals, [(ids[2], Decision::Commit)]).unwrap();

    // The deferred trigger releases the arrival lock only inside COMMIT.
    // A separate transaction holds the gate until observation finishes.
    sqlx::raw_sql(
        "CREATE FUNCTION block_commit() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
           IF NOT pg_advisory_unlock(606,1) THEN RAISE EXCEPTION 'missing arrival lock'; END IF;
           PERFORM pg_advisory_xact_lock(606,2);
           RETURN NEW;
         END $$;
         CREATE CONSTRAINT TRIGGER block_commit AFTER INSERT ON effects
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION block_commit()",
    )
    .execute(&pool)
    .await
    .unwrap();
    let mut gate = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(606,2)")
        .execute(&mut *gate)
        .await
        .unwrap();
    let (_, scope) = execution.parts();
    sqlx::query("SELECT pg_advisory_lock(606,1)")
        .execute(scope.connection())
        .await
        .unwrap();
    sqlx::query("INSERT INTO effects VALUES ($1,3)")
        .bind(ids[2])
        .execute(scope.connection())
        .await
        .unwrap();
    let settlement = tokio::spawn(async move { execution.settle(resolution, now(), now()).await });
    // Use another connection so the gate owner never waits on the committing transaction.
    tokio::time::timeout(
        Duration::from_secs(5),
        sqlx::query("SELECT pg_advisory_xact_lock(606,1)").execute(&pool),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(!settlement.is_finished());
    assert_eq!(batches.pending("a", &q).await.unwrap(), 3);
    assert!(effects(&pool).await.is_empty());
    assert!(matches!(
        session
            .wait(
                &batches,
                Duration::from_millis(5),
                Duration::from_millis(50)
            )
            .await,
        Err(Error::TrackingTimeout)
    ));
    gate.commit().await.unwrap();
    let report = settlement.await.unwrap().unwrap();
    assert_eq!(report.committed, [ids[0], ids[2]]);
    assert_eq!(effects(&pool).await, [3]);
    assert_eq!(batches.pending("a", &q).await.unwrap(), 1);
    let claim = batches.claim(&q, now(), lease()).await.unwrap().unwrap();
    let retry = batches.execution(&claim, now(), timeout()).await.unwrap();
    let [remaining] = retry.members() else {
        panic!("expected only B")
    };
    assert_eq!(remaining.context.delivery_id, ids[1]);
    assert_eq!(remaining.context.id, retry_wire_id);
    assert_eq!(remaining.context.attempt, 2);
    assert_eq!(remaining.context.sent_at, now() - TimeDelta::seconds(1));
    let resolution = Resolution::committed(retry.members());
    retry.settle(resolution, now(), now()).await.unwrap();
    assert_eq!(batches.pending("a", &q).await.unwrap(), 0);
    let mut outcome = session
        .wait(&batches, Duration::from_millis(5), timeout())
        .await
        .unwrap();
    outcome.completed.sort_unstable();
    let mut expected = ids;
    expected.sort_unstable();
    assert_eq!(outcome.completed, expected);
}

#[sqlx::test]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn unbounded_original_keeps_mixed_assembled_members_after_all_finite_deadlines(pool: PgPool) {
    setup(&pool).await;
    let batches = BatchStore::new(pool.clone());
    let q = queue("mixed");
    let ids = seed(
        &pool,
        "a",
        Some("group"),
        "mixed",
        &[
            (0, "expired", Some(now())),
            (1, "early", Some(now() + TimeDelta::seconds(2))),
            (2, "unbounded", None),
            (3, "late", Some(now() + TimeDelta::seconds(6))),
        ],
    )
    .await;
    let batch = assemble(&batches, "mixed", 3, false).await;
    let deadline: Option<DateTime<Utc>> =
        sqlx::query_scalar("SELECT expires_at FROM raddle_batches WHERE id=$1")
            .bind(batch)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(deadline, None);
    assert_eq!(batches.pending("a", &q).await.unwrap(), 3);
    let at = now() + TimeDelta::seconds(3);
    let claim = batches.claim(&q, at, lease()).await.unwrap().unwrap();
    let later = now() + TimeDelta::seconds(9);
    let mut execution = batches.execution(&claim, later, timeout()).await.unwrap();
    let (view, scope) = execution.parts();
    assert_eq!(view.input().len(), 3);
    for (member, id) in view.input().iter().zip(&ids[1..]) {
        assert_eq!(member.context.delivery_id, *id);
        let value = member.value.decode::<Message>().unwrap().value as i32;
        sqlx::query("INSERT INTO effects VALUES($1,$2)")
            .bind(id)
            .bind(value)
            .execute(scope.connection())
            .await
            .unwrap();
    }
    let resolution = Resolution::committed(view.originals());
    execution.settle(resolution, later, later).await.unwrap();
    let canonical = Store::new(pool.clone());
    for (index, id) in ids.iter().enumerate() {
        let job = canonical.inspect("a", *id).await.unwrap().unwrap();
        if index == 0 {
            assert_eq!((job.status, job.attempts), (JobStatus::Dead, 0));
            assert_eq!(job.last_error.as_deref(), Some("expired"));
        } else {
            assert_eq!((job.status, job.attempts), (JobStatus::Completed, 1));
        }
    }
    assert_eq!(effects(&pool).await, [1, 2, 3]);
    assert_eq!(batches.pending("a", &q).await.unwrap(), 0);
}

#[sqlx::test]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn named_poison_commit_and_retry_never_enter_opaque_probing(pool: PgPool) {
    setup(&pool).await;
    let batches = BatchStore::new(pool.clone());
    let canonical = Store::new(pool.clone());
    for position in 0..3 {
        let name = format!("named-{position}");
        let q = queue(&name);
        let ids = seed(
            &pool,
            "a",
            Some("group"),
            &name,
            &[(1, "A", None), (2, "B", None), (3, "C", None)],
        )
        .await;
        assemble(&batches, &name, 3, false).await;
        let poison = ids[position];
        let commit = ids[(position + 1) % 3];
        let retry = ids[(position + 2) % 3];
        for corrected in [false, true] {
            let pass = batches
                .run_once(
                    &q,
                    now(),
                    lease(),
                    timeout(),
                    now(),
                    Isolation::After(1),
                    move |members, scope| {
                        Box::pin(async move {
                            let target = if corrected { retry } else { commit };
                            let originals = members.originals();
                            assert_eq!(originals.len(), if corrected { 1 } else { 3 });
                            let member = originals
                                .iter()
                                .find(|m| m.context.delivery_id == target)
                                .unwrap();
                            assert_eq!(member.context.attempt, if corrected { 2 } else { 1 });
                            let value = member.value.decode::<Message>().unwrap().value as i32;
                            sqlx::query("INSERT INTO effects VALUES($1,$2)")
                                .bind(target)
                                .bind(value)
                                .execute(scope.connection())
                                .await
                                .unwrap();
                            Ok::<_, ()>(if corrected {
                                Resolution::committed(originals)
                            } else {
                                Resolution::named(
                                    originals,
                                    [
                                        (poison, Decision::Poison("invalid".into())),
                                        (commit, Decision::Commit),
                                        (retry, Decision::Retry),
                                    ],
                                )
                                .unwrap()
                            })
                        })
                    },
                    |_| true,
                )
                .await
                .unwrap();
            assert_eq!(
                (pass.probes, pass.handler_failures, pass.timeouts),
                (0, 0, 0)
            );
            let [report] = pass.settlements.as_slice() else {
                panic!("expected one settlement")
            };
            assert_eq!(report.committed, [if corrected { retry } else { commit }]);
            if corrected {
                assert!(report.quarantined.is_empty());
            } else {
                assert_eq!(report.quarantined, [poison]);
            }
            assert_eq!(
                batches.pending("a", &q).await.unwrap(),
                i64::from(!corrected)
            );
        }
        for (id, status, attempts) in [
            (poison, JobStatus::Dead, 1),
            (commit, JobStatus::Completed, 1),
            (retry, JobStatus::Completed, 2),
        ] {
            let job = canonical.inspect("a", id).await.unwrap().unwrap();
            assert_eq!((job.status, job.attempts), (status, attempts));
        }
        let written: Vec<Uuid> = sqlx::query_scalar(
            "SELECT delivery_id FROM effects WHERE delivery_id=ANY($1) ORDER BY delivery_id",
        )
        .bind(&ids)
        .fetch_all(&pool)
        .await
        .unwrap();
        let mut expected = [commit, retry];
        expected.sort_unstable();
        assert_eq!(written, expected);
    }
}
