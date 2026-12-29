use super::*;
use raddle_messaging::effects::{Effect, EffectError};
use raddle_messaging::{ExceptionHooks, PolicyQueueBuilder, TrustedOrigin};
use raddle_policies::MemoryStatus;

#[derive(Serialize, Deserialize)]
struct Notice(i32);
impl WireMessage for Notice {
    const NAME: &'static str = "test.buffered-recovery-notice";
    const VERSION: u32 = 1;
}

#[derive(Serialize, Deserialize)]
struct LargeNotice(String);
impl WireMessage for LargeNotice {
    const NAME: &'static str = "test.large-buffered-notice";
    const VERSION: u32 = 1;
}

fn at_wire_limit() -> Envelope {
    use raddle::wire::{EnvelopeLimits, WireError};
    let limit = EnvelopeLimits::default().max_bytes;
    let id = Uuid::new_v4();
    let now = Utc::now();
    let encode = |size| Envelope::with_identity(id, now, &LargeNotice("x".repeat(size))).unwrap();
    let child = encode(limit - encode(0).to_vec().unwrap().len());
    assert_eq!(child.to_vec().unwrap().len(), limit);
    assert!(matches!(
        child.clone().correlated(Uuid::new_v4(), Uuid::new_v4()),
        Err(WireError::Invalid("envelope exceeds byte limit"))
    ));
    child
}

fn notice(context: &MessageContext, value: i32) -> Result<Effect<()>, EffectError> {
    context
        .returned(&Notice(value), true)
        .map(Effect::Outgoing)
        .map_err(|_| EffectError::Failed("missing notice route"))
}

#[sqlx::test(migrations = false)]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn only_matched_buffered_failures_commit_children_after_cleanup(pool: PgPool) {
    schema(&pool).await;
    let store = Store::new(pool.clone());
    let handler = Arc::new(Handler::new(42));
    let cleanup = handler.clone();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let first = calls.clone();
    let second = calls.clone();
    let mut hooks = ExceptionHooks::<TypedFailure>::default();
    hooks.add(move |_, context| {
        let cleanup = cleanup.clone();
        let first = first.clone();
        Box::pin(async move {
            let count = cleanup.calls.load(Ordering::SeqCst);
            assert_eq!(cleanup.finalized.load(Ordering::SeqCst), count);
            assert_eq!(cleanup.disposed.load(Ordering::SeqCst), count);
            first.lock().await.push((context.envelope().id(), 1));
            match context.origin().username().unwrap() {
                "unmatched" => Ok(None),
                "first" => Err(EffectError::Failed("first hook")),
                _ => Ok(Some((notice(context, 100)?, Some(notice(context, 101)?)))),
            }
        })
    });
    hooks.add(move |_, context| {
        let second = second.clone();
        Box::pin(async move {
            second.lock().await.push((context.envelope().id(), 2));
            let case = context.origin().username().unwrap();
            match case {
                "unmatched" => return Ok(None),
                "second" => return Err(EffectError::Failed("second hook")),
                _ => {}
            }
            let mut last = context.returned(&Notice(103), true).unwrap();
            if case == "stage" {
                last.deliveries[0].destination = "invalid alias".into();
            } else if case == "wire" {
                last.envelope = at_wire_limit();
            }
            Ok(Some(vec![notice(context, 102)?, Effect::Outgoing(last)]))
        })
    });
    let mut builder = PolicyQueueBuilder::new(
        "roots",
        8,
        Duration::from_secs(30),
        policies(Action::Immediate),
    )
    .unwrap();
    builder
        .scoped_with_exception_hooks::<Work, _>(
            handler.clone(),
            store.clone(),
            Arc::new(LocalOnlyFlush),
            ReplaySafety::Transactional,
            hooks,
        )
        .unwrap();
    let (queue, runner) = builder.build().unwrap();
    let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
    bus.policy_queue(queue.clone()).unwrap();
    bus.route::<Work>("roots").unwrap();
    bus.durable("notices", store.clone()).unwrap();
    bus.route::<Notice>("notices").unwrap();
    let bus = bus.build();
    for case in [
        "matched",
        "unmatched",
        "first",
        "second",
        "stage",
        "wire",
        "healthy",
    ] {
        let value = if case == "healthy" { 7 } else { 42 };
        bus.send(
            &Work(value),
            TrustedOrigin::authenticated("tenant", "source", Some(case.into())).unwrap(),
        )
        .await
        .unwrap();
    }
    let grace = Duration::from_secs(5);
    let mut host = Host::new(grace).unwrap();
    runner.attach(&mut host, "roots").unwrap();
    let stop = host.handle();
    let run = tokio::spawn(host.run());
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let states = queue.deliveries().unwrap();
            if states.len() == 7
                && states.iter().all(|s| {
                    matches!(
                        s.status,
                        MemoryStatus::Completed | MemoryStatus::DeadLetter { .. }
                    )
                })
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    stop.shutdown();
    tokio::time::timeout(grace, run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let states = queue.deliveries().unwrap();
    let calls = calls.lock().await;
    for (index, state) in states.iter().enumerate() {
        let trace: Vec<_> = calls
            .iter()
            .filter(|(id, _)| *id == state.envelope.id())
            .map(|(_, hook)| *hook)
            .collect();
        let expected: &[i32] = match index {
            0 => &[1, 2],
            2 => &[1, 1],
            6 => &[],
            _ => &[1, 2, 1, 2],
        };
        assert_eq!(trace, expected);
        if matches!(index, 0 | 6) {
            assert_eq!(state.status, MemoryStatus::Completed);
            assert_eq!(state.attempts.handling, 1);
        } else {
            assert!(matches!(state.status, MemoryStatus::DeadLetter { .. }));
            assert_eq!(state.attempts.handling, 2);
        }
    }
    drop(calls);
    assert_eq!(handler.calls.load(Ordering::SeqCst), 12);
    assert_eq!(handler.exceptions.load(Ordering::SeqCst), 11);
    assert_eq!(handler.after_commit.load(Ordering::SeqCst), 1);
    assert_eq!(
        sqlx::query_scalar::<_, i32>("SELECT id FROM business")
            .fetch_all(&pool)
            .await
            .unwrap(),
        [7]
    );
    let children = store
        .claim_for(DeliveryKind::Local, "notices", 16, grace, Utc::now())
        .await
        .unwrap();
    let mut values = Vec::new();
    for child in children {
        let envelope = child.envelope().unwrap();
        assert_eq!(envelope.causation_id(), Some(states[0].envelope.id()));
        assert_eq!(envelope.correlation_id(), Some(states[0].envelope.id()));
        values.push(envelope.decode::<Notice>().unwrap().0);
    }
    values.sort_unstable();
    assert_eq!(values, [100, 101, 102, 103]);
}
