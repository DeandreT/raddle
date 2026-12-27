use super::*;

#[derive(Deserialize, Serialize)]
struct StrongId(Uuid);

#[derive(Clone, Copy, Deserialize, Serialize)]
enum Op {
    Start,
    StartOrHandle,
    Existing,
    Follow,
    Complete,
}

#[derive(Deserialize, Serialize)]
struct Command {
    id: Option<StrongId>,
    use_envelope_id: bool,
    op: Op,
}

impl WireMessage for Command {
    const NAME: &'static str = "fixture.saga-lifecycle";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct Independent(u32);

impl SagaState for Independent {
    const NAME: &'static str = "independent";
}

fn selector(message: &Command, envelope: &Envelope) -> Option<Uuid> {
    message
        .id
        .as_ref()
        .map(|id| id.0)
        .or_else(|| message.use_envelope_id.then(|| envelope.id()))
}

fn workflow(queue: &NativeQueue) -> Worker {
    let mut worker = Worker::for_native_queue(queue, WAIT).unwrap();
    worker
        .handle_saga_with_identity::<Command, Purchase, _, _>(
            Codecs::default(),
            selector,
            |message, state, mut scope| {
                Box::pin(async move {
                    let total = match (message.op, state) {
                        (Op::Start, None) => 10,
                        (Op::StartOrHandle, state) => state.map_or(10, |value| value.0 + 1),
                        (Op::Existing, Some(value)) => value.0 + 1,
                        (Op::Follow, Some(value)) => {
                            assert!(scope.envelope().headers().contains_key("saga-id"));
                            value.0 + 10
                        }
                        (Op::Complete, Some(_)) => return Ok(SagaTransition::Complete),
                        _ => return Err(HandlerFailure::Reject),
                    };
                    if matches!(message.op, Op::Start) {
                        let follow = Envelope::encode(&Command {
                            id: None,
                            use_envelope_id: false,
                            op: Op::Follow,
                        })
                        .unwrap();
                        scope.stage_native("follow", &follow).await?;
                    }
                    Ok(SagaTransition::Save(Purchase(total)))
                })
            },
        )
        .unwrap();
    worker
}

fn envelope(id: Option<Uuid>, op: Op, use_envelope_id: bool, header: Option<Uuid>) -> Envelope {
    let message = Command {
        id: id.map(StrongId),
        use_envelope_id,
        op,
    };
    let mut envelope = Envelope::encode(&message)
        .unwrap()
        .with_header("tenant".into(), "misleading".into())
        .unwrap();
    if let Some(header) = header {
        envelope = envelope
            .with_header("saga-id".into(), header.to_string())
            .unwrap();
    }
    envelope
}

async fn send_to(
    store: &Store,
    queue: &NativeQueue,
    tenant: &'static str,
    route: &'static str,
    envelope: Envelope,
) -> Uuid {
    let id = envelope.id();
    store
        .outbox_transaction(tenant, |mut scope| {
            Box::pin(async move { scope.stage_native(route, &envelope).await })
        })
        .await
        .unwrap();
    assert_eq!(queue.handoff_once().await.unwrap(), Some(id));
    assert_eq!(queue.admit_once().await.unwrap(), Some(id));
    id
}

async fn read_state(pool: &MySqlPool, tenant: &str, kind: &str, id: Uuid) -> Option<u32> {
    sqlx::query_scalar::<_, String>(
        "SELECT CAST(state AS CHAR) FROM raddle_mysql_sagas WHERE tenant=? AND kind=? AND correlation_id=?",
    ).bind(tenant.as_bytes()).bind(kind.as_bytes()).bind(id)
        .fetch_optional(pool).await.unwrap()
        .map(|value| serde_json::from_str(&value).unwrap())
}

#[tokio::test]
#[ignore = "requires a task-owned MariaDB 13.1.2 Unix socket"]
async fn ordinary_saga_consumers_follow_creation_identity_cascade_and_terminal_policies() {
    let pool = database().await;
    let independent_pool = MySqlPool::connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    let peer = Store::new(independent_pool);
    store.migrate().await.unwrap();
    let orders = store.native_queue("north", "orders").unwrap();
    let follow = peer.native_queue("north", "follow").unwrap();
    let audit = peer.native_queue("north", "audit").unwrap();
    let south = peer.native_queue("south", "orders").unwrap();
    for queue in [&orders, &follow, &audit, &south] {
        queue.provision().await.unwrap();
    }
    let main = workflow(&orders);
    let continuation = workflow(&follow);
    let other_tenant = workflow(&south);
    let mut other_kind = Worker::for_native_queue(&audit, WAIT).unwrap();
    other_kind
        .handle_saga_with_identity::<Command, Independent, _, _>(
            Codecs::default(),
            selector,
            |_, current, _| {
                Box::pin(async move {
                    assert!(current.is_none());
                    Ok(SagaTransition::Save(Independent(50)))
                })
            },
        )
        .unwrap();

    let id = Uuid::new_v4();
    let misleading = Uuid::new_v4();
    let start = envelope(Some(id), Op::Start, false, Some(misleading));
    let started = send_to(&store, &orders, "north", "orders", start.clone()).await;
    assert_eq!(main.run_once().await.unwrap(), Outcome::Completed(started));
    assert_eq!(read_state(&pool, "north", "purchase", id).await, Some(10));
    assert_eq!(
        read_state(&pool, "north", "purchase", misleading).await,
        None
    );
    assert_eq!(
        send_to(&store, &audit, "north", "audit", start).await,
        started
    );
    assert_eq!(
        other_kind.run_once().await.unwrap(),
        Outcome::Completed(started)
    );
    assert_eq!(
        read_state(&pool, "north", "independent", id).await,
        Some(50)
    );
    let cascaded = follow.handoff_once().await.unwrap().unwrap();
    assert_eq!(follow.admit_once().await.unwrap(), Some(cascaded));
    assert_eq!(
        continuation.run_once().await.unwrap(),
        Outcome::Completed(cascaded)
    );
    assert_eq!(read_state(&pool, "north", "purchase", id).await, Some(20));
    let wrong = send_to(
        &store,
        &south,
        "south",
        "orders",
        envelope(Some(id), Op::Existing, false, None),
    )
    .await;
    assert_eq!(
        other_tenant.run_once().await.unwrap(),
        Outcome::DeadLettered(wrong)
    );
    let other = send_to(
        &store,
        &south,
        "south",
        "orders",
        envelope(Some(id), Op::StartOrHandle, false, None),
    )
    .await;
    assert_eq!(
        other_tenant.run_once().await.unwrap(),
        Outcome::Completed(other)
    );
    assert_eq!(read_state(&pool, "south", "purchase", id).await, Some(10));
    let continued = send_to(
        &store,
        &orders,
        "north",
        "orders",
        envelope(None, Op::StartOrHandle, false, Some(id)),
    )
    .await;
    assert_eq!(
        main.run_once().await.unwrap(),
        Outcome::Completed(continued)
    );
    assert_eq!(read_state(&pool, "north", "purchase", id).await, Some(21));

    for (command, succeeds) in [
        (envelope(Some(id), Op::Start, false, None), false),
        (envelope(None, Op::Existing, false, None), false),
        (envelope(Some(misleading), Op::Existing, false, None), false),
        (envelope(Some(id), Op::Complete, false, None), true),
        (envelope(None, Op::Existing, false, Some(id)), false),
    ] {
        let message_id = send_to(&store, &orders, "north", "orders", command).await;
        let expected = if succeeds {
            Outcome::Completed(message_id)
        } else {
            Outcome::DeadLettered(message_id)
        };
        assert_eq!(main.run_once().await.unwrap(), expected);
    }
    assert_eq!(read_state(&pool, "north", "purchase", id).await, None);
    assert_eq!(
        read_state(&pool, "north", "independent", id).await,
        Some(50)
    );
    assert_eq!(read_state(&pool, "south", "purchase", id).await, Some(10));
    assert_eq!(read_state(&pool, "north", "purchase", id).await, None);
    let from_message = send_to(
        &store,
        &orders,
        "north",
        "orders",
        envelope(None, Op::StartOrHandle, true, None),
    )
    .await;
    assert_eq!(
        main.run_once().await.unwrap(),
        Outcome::Completed(from_message)
    );
    assert_eq!(
        read_state(&pool, "north", "purchase", from_message).await,
        Some(10)
    );
    assert_eq!(follow.handoff_once().await.unwrap(), None);
}
