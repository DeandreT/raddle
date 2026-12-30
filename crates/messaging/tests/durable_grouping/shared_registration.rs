use super::*;
use raddle_messaging::routing::RuleMatch;

fn receiver(store: Store, policy: bool) -> (DurableEndpoint, mpsc::Receiver<i32>) {
    let (committed, results) = mpsc::channel(2);
    let handler = Arc::new(IndividualHandler {
        committed,
        release_first_cleanup: Arc::new(Semaphore::new(1)),
        emit_child: false,
    });
    let mut endpoint =
        DurableEndpoint::new(store, "individual", 1, RetryPolicy::default()).unwrap();
    if policy {
        endpoint
            .policies(raddle_messaging::EndpointPolicies::new(
                raddle_policies::PolicySet::default(),
            ))
            .unwrap();
    }
    endpoint.partitioned("updates", 7).unwrap();
    if policy {
        endpoint
            .handle_policy::<Individual, _>(
                handler,
                Arc::new(LocalOnlyFlush),
                raddle_policies::ReplaySafety::Transactional,
            )
            .unwrap();
    } else {
        endpoint
            .handle::<Individual, _>(handler, Arc::new(LocalOnlyFlush))
            .unwrap();
    }
    (endpoint, results)
}

fn offline() -> Store {
    Store::new(
        PgPoolOptions::new()
            .connect_lazy("postgres://unused/unused")
            .unwrap(),
    )
}

#[tokio::test]
async fn inherits_direct_and_policy_registration_without_opening_a_connection() {
    for policy in [false, true] {
        let store = offline();
        let (endpoint, _results) = receiver(store.clone(), policy);
        let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
        builder.partitioned_durable(&endpoint).unwrap();
        let grouping = builder.batch_for::<Item>("items", "individual").unwrap();
        assert_eq!(grouping.mode(), Mode::Batch);
        assert_eq!((grouping.domain(), grouping.slot_count()), ("updates", 7));
        builder
            .assert_batch_execution_is_sequenced("individual", "items")
            .unwrap();
        builder
            .partitioned_batch::<Item>("manual", store, grouping)
            .unwrap();
        builder
            .assert_batch_execution_is_sequenced("individual", "manual")
            .unwrap();
    }
}

#[tokio::test]
async fn rejects_unbound_owners_and_conflicting_queues_before_work() {
    let store = offline();
    let (endpoint, _results) = receiver(store.clone(), false);
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.durable("plain", store.clone()).unwrap();
    assert!(builder.batch_for::<Item>("items", "plain").is_err());
    assert!(builder.batch_for::<Item>("items", "individual").is_err());
    builder.partitioned_durable(&endpoint).unwrap();
    assert!(
        builder
            .partitioned_batch::<Item>(
                "items",
                store.clone(),
                Grouping::new("updates", 6, Mode::Batch).unwrap()
            )
            .is_err()
    );
    let grouping = builder.batch_for::<Item>("items", "individual").unwrap();
    assert!(builder.batch_for::<Item>("nested", "items").is_err());
    assert!(builder.batch_for::<Item>("items", "individual").is_err());
    // An explicit distinct pool is legal, but URL equality cannot prove schema identity.
    builder
        .partitioned_batch::<Item>("other-pool", offline(), grouping)
        .unwrap();
    builder
        .partitioned_batch::<Item>(
            "opt-out",
            store,
            Grouping::new("separate", 7, Mode::Batch).unwrap(),
        )
        .unwrap();
    for alias in ["absent", "plain", "individual", "other-pool", "opt-out"] {
        assert!(
            builder
                .assert_batch_execution_is_sequenced("individual", alias)
                .is_err()
        );
    }
    assert!(
        builder
            .assert_batch_execution_is_sequenced("items", "individual")
            .is_err()
    );
    builder
        .assert_batch_execution_is_sequenced("individual", "items")
        .unwrap();
}

async fn assemble(batch: &BatchStore, name: &str, grouping: &Grouping, size: usize) {
    batch
        .assemble_grouped(
            name,
            grouping,
            Options::new(size, Duration::from_millis(50), 8).unwrap(),
            Utc::now(),
            |envelope| Ok(Some(envelope.decode::<Item>().unwrap().coalesce)),
        )
        .await
        .unwrap()
        .unwrap();
}

async fn settle(batch: &BatchStore, name: &str, grouping: &Grouping, group: Option<&str>) {
    let claim = batch
        .claim_grouped(name, grouping, Utc::now(), TIMEOUT)
        .await
        .unwrap()
        .unwrap();
    let mut execution = batch.execution(&claim, Utc::now(), TIMEOUT).await.unwrap();
    assert_eq!(execution.parts().0.key().group(), group);
    let resolution = Resolution::committed(execution.members());
    execution
        .settle(resolution, Utc::now(), Utc::now())
        .await
        .unwrap();
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn inherited_batch_holds_the_individual_slot_while_explicit_queue_progresses(pool: PgPool) {
    let store = Store::new(pool.clone());
    store.migrate().await.unwrap();
    sqlx::query("CREATE TABLE business(id integer PRIMARY KEY)")
        .execute(&pool)
        .await
        .unwrap();
    let (direct, mut results) = receiver(store.clone(), false);
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.partitioned_durable(&direct).unwrap();
    let shared = builder.batch_for::<Item>("items", "individual").unwrap();
    let separate = Grouping::new("separate", 7, Mode::Batch).unwrap();
    builder
        .partitioned_batch::<Item>("audit", store, separate.clone())
        .unwrap();
    builder
        .assert_batch_execution_is_sequenced("individual", "items")
        .unwrap();
    assert!(
        builder
            .assert_batch_execution_is_sequenced("individual", "audit")
            .is_err()
    );
    builder.route::<Individual>("individual").unwrap();
    builder.route::<Item>("items").unwrap();
    builder.route::<Item>("audit").unwrap();
    let mut routing = RoutingConfig::default();
    routing
        .declare(MessageDeclaration::of::<Item>(MessageRole::Handled).unwrap())
        .unwrap();
    routing
        .declare(MessageDeclaration::of::<Individual>(MessageRole::Handled).unwrap())
        .unwrap();
    routing
        .grouping()
        .rule(GroupingRule::typed::<Item>(|item| {
            if item.group == "absent" {
                RuleMatch::NoMatch
            } else {
                RuleMatch::Matched(GroupId::new(&item.group))
            }
        }))
        .unwrap();
    routing
        .grouping()
        .rule(GroupingRule::typed::<Individual>(|item| {
            RuleMatch::Matched(GroupId::new(&item.group))
        }))
        .unwrap();
    let bus = builder.build_routed(routing).unwrap();
    let batch = BatchStore::new(pool.clone());
    for id in [10, 20] {
        bus.publish(
            &Item {
                id,
                group: String::new(),
                coalesce: "same".into(),
            },
            origin(),
        )
        .await
        .unwrap();
    }
    assemble(&batch, "items", &shared, 2).await;
    assemble(&batch, "audit", &separate, 2).await;
    let entered = Arc::new(Semaphore::new(0));
    let release = Arc::new(Semaphore::new(0));
    let worker = batch.run_grouped_once::<Infallible, _, _>(
        "items",
        &shared,
        Utc::now(),
        TIMEOUT,
        TIMEOUT,
        Utc::now(),
        Isolation::Disabled,
        |view, scope| {
            let entered = entered.clone();
            let release = release.clone();
            Box::pin(async move {
                assert_eq!(view.key().group(), Some(""));
                let decoded = view.decode::<Item>().unwrap();
                let shape: Vec<_> = decoded.view().input().iter().map(|m| m.value.id).collect();
                assert_eq!(shape, [20]);
                assert_eq!(view.originals().len(), 2);
                sqlx::query("INSERT INTO business VALUES ($1)")
                    .bind(shape[0])
                    .execute(scope.connection())
                    .await
                    .unwrap();
                entered.add_permits(1);
                release.acquire().await.unwrap().forget();
                Ok(Resolution::committed(view.originals()))
            })
        },
        |_| false,
    );
    let check = async {
        entered.acquire().await.unwrap().forget();
        bus.send(
            &Individual {
                id: 30,
                group: String::new(),
            },
            origin(),
        )
        .await
        .unwrap();
        assert_eq!(direct.run_once().await.unwrap(), 0);
        let same: bool = sqlx::query_scalar(
            "SELECT i.attempts=0 AND i.status='ready' AND i.grouping_slot=b.grouping_slot
             AND i.grouping_domain=b.grouping_domain AND i.grouping_group=''::bytea
             FROM raddle_jobs i CROSS JOIN raddle_batches b
             WHERE i.destination='individual' AND b.destination='items' AND b.status='active'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(same);
        settle(&batch, "audit", &separate, Some("")).await;
        release.add_permits(1);
    };
    let (report, ()) = tokio::time::timeout(TIMEOUT, async { tokio::join!(worker, check) })
        .await
        .unwrap();
    assert_eq!(report.unwrap().settlements[0].committed.len(), 2);
    // The server releases the reservation when its dedicated connection closes.
    tokio::time::timeout(TIMEOUT, async {
        while direct.run_once().await.unwrap() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(results.try_recv().unwrap(), 30);
    let effects: Vec<i32> = sqlx::query_scalar("SELECT id FROM business ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(effects, [20, 30]);

    bus.publish(
        &Item {
            id: 40,
            group: "absent".into(),
            coalesce: "one".into(),
        },
        origin(),
    )
    .await
    .unwrap();
    for (name, grouping) in [("items", &shared), ("audit", &separate)] {
        assemble(&batch, name, grouping, 1).await;
        let missing: bool = sqlx::query_scalar(
            "SELECT grouping_group IS NULL AND grouping_slot IS NULL FROM raddle_batches
             WHERE destination=$1 AND status='ready'",
        )
        .bind(name)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(missing);
        settle(&batch, name, grouping, None).await;
    }
}
