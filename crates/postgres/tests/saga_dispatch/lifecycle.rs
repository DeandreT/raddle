use std::time::Duration;

use chrono::Utc;
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_postgres::{
    CorrelationKey, Delivery, DeliveryKind, HandlerFailure, JobStatus, RetryPolicy, Saga,
    SagaInitialization, SagaState, SagaTransitionFuture, Scope, Store, Worker,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

#[derive(Deserialize, Serialize)]
struct Strong(String);

#[derive(Deserialize, Serialize)]
enum Id {
    Guid(Uuid),
    Int(i32),
    Long(i64),
    Strong(Strong),
    Envelope,
    Header,
}

#[derive(Deserialize, Serialize)]
struct Lifecycle {
    id: Id,
    follow: bool,
    finish: bool,
}

impl WireMessage for Lifecycle {
    const NAME: &'static str = "fixture.saga-lifecycle";
    const VERSION: u32 = 1;
}

impl Id {
    fn explicit(&self) -> Option<String> {
        match self {
            Self::Guid(id) => Some(id.to_string()),
            Self::Int(id) => Some(id.to_string()),
            Self::Long(id) => Some(id.to_string()),
            Self::Strong(id) => Some(id.0.clone()),
            _ => None,
        }
    }
}

fn select(message: &Lifecycle, envelope: &Envelope) -> Result<CorrelationKey, HandlerFailure> {
    let id = match message.id {
        Id::Envelope => Some(envelope.id().to_string()),
        Id::Header => envelope.headers().get("saga-id").cloned(),
        _ => message.id.explicit(),
    }
    .ok_or(HandlerFailure::Reject)?;
    CorrelationKey::new(id).map_err(|_| HandlerFailure::Reject)
}

#[derive(Default, Deserialize, Serialize)]
struct State(u32);

impl SagaState for State {
    const NAME: &'static str = "lifecycle";
    const VERSION: u32 = 1;
}

#[derive(Default, Deserialize, Serialize)]
struct Audit(u32);

impl SagaState for Audit {
    const NAME: &'static str = "independent-audit";
    const VERSION: u32 = 1;
}

fn transition<'a>(
    message: Lifecycle,
    saga: &'a mut Saga<State>,
    scope: &'a mut Scope<'static>,
) -> SagaTransitionFuture<'a> {
    Box::pin(async move {
        saga.state_mut().0 += 1;
        if message.finish {
            saga.finish();
        }
        if message.follow {
            let tenant = scope.tenant().unwrap().to_owned();
            let outgoing = Envelope::encode(&command(Id::Header)).unwrap();
            scope
                .stage(
                    "cascade",
                    &tenant,
                    &outgoing,
                    &[Delivery::new(DeliveryKind::Local, "follow", Utc::now())],
                )
                .await
                .map_err(|_| HandlerFailure::Retry)?;
        }
        Ok(())
    })
}

fn command(id: Id) -> Lifecycle {
    Lifecycle {
        id,
        follow: false,
        finish: false,
    }
}

fn handler(store: Store) -> Worker {
    Worker::new(
        store,
        RetryPolicy::try_new(
            Duration::from_millis(20),
            Duration::from_secs(1),
            Duration::from_secs(5),
        )
        .unwrap(),
    )
}

async fn enqueue(store: &Store, tenant: &str, route: &str, command: &Lifecycle) -> (Uuid, Uuid) {
    let envelope = Envelope::encode(command)
        .unwrap()
        .with_header("tenant".into(), "untrusted".into())
        .unwrap();
    let now = Utc::now();
    let mut scope = store.begin().await.unwrap();
    let jobs = scope
        .stage(
            "fixture",
            tenant,
            &envelope,
            &[Delivery::new(DeliveryKind::Local, route, now)],
        )
        .await
        .unwrap();
    scope.commit(now).await.unwrap();
    (jobs[0], envelope.id())
}

async fn dispatch(
    store: &Store,
    worker: &Worker,
    tenant: &str,
    route: &str,
    message: &Lifecycle,
    expected: JobStatus,
) -> Uuid {
    let (job, envelope) = enqueue(store, tenant, route, message).await;
    assert_eq!(worker.run_once(1).await.unwrap(), 1);
    assert_eq!(
        store.inspect(tenant, job).await.unwrap().unwrap().status,
        expected
    );
    envelope
}

async fn state(pool: &PgPool, tenant: &str, kind: &str, id: &str) -> Option<(u32, bool)> {
    let row: Option<(serde_json::Value, bool)> = sqlx::query_as(
        "SELECT state, completed FROM raddle_sagas WHERE tenant=$1 AND kind=$2 AND correlation=$3",
    )
    .bind(tenant)
    .bind(kind)
    .bind(id)
    .fetch_optional(pool)
    .await
    .unwrap();
    row.map(|(state, completed)| (serde_json::from_value(state).unwrap(), completed))
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn create_only_and_contextual_transitions_keep_cascades_and_consumers_separate(pool: PgPool) {
    use JobStatus::{Completed, Dead};
    let peer = PgPool::connect_with(pool.connect_options().as_ref().clone())
        .await
        .unwrap();
    let store = Store::new(pool.clone());
    let mut main = handler(store.clone());
    main.handle_saga_start::<Lifecycle, State, _, _>(
        "start",
        Codecs::default(),
        |msg| {
            CorrelationKey::new(msg.id.explicit().ok_or(HandlerFailure::Reject)?)
                .map_err(|_| HandlerFailure::Reject)
        },
        State::default,
        transition,
    )
    .unwrap();
    main.handle_saga_with_envelope::<Lifecycle, State, _, _>(
        "start-or-handle",
        Codecs::default(),
        select,
        SagaInitialization::Start(State::default),
        transition,
    )
    .unwrap();
    let mut continuation = handler(Store::new(peer.clone()));
    continuation
        .handle_saga_with_envelope::<Lifecycle, State, _, _>(
            "follow",
            Codecs::default(),
            select,
            SagaInitialization::ExistingOnly,
            transition,
        )
        .unwrap();
    let mut independent = handler(Store::new(peer));
    independent
        .handle_saga_with_envelope::<Lifecycle, Audit, _, _>(
            "audit",
            Codecs::default(),
            select,
            SagaInitialization::Start(Audit::default),
            |_, saga, _| {
                Box::pin(async move {
                    saga.state_mut().0 = 40;
                    Ok(())
                })
            },
        )
        .unwrap();

    let key = "account/strong";
    let mut start = command(Id::Strong(Strong(key.into())));
    start.follow = true;
    let (start_job, _) = enqueue(&store, "north", "start", &start).await;
    let (duplicate, _) = enqueue(&store, "north", "start", &start).await;
    assert_eq!(main.run_once(2).await.unwrap(), 2);
    let status = [
        store
            .inspect("north", start_job)
            .await
            .unwrap()
            .unwrap()
            .status,
        store
            .inspect("north", duplicate)
            .await
            .unwrap()
            .unwrap()
            .status,
    ];
    assert!(matches!(status, [Completed, Dead] | [Dead, Completed]));
    assert_eq!(continuation.run_once(8).await.unwrap(), 1);
    assert_eq!(
        state(&pool, "north", State::NAME, key).await,
        Some((2, false))
    );
    dispatch(&store, &independent, "north", "audit", &start, Completed).await;
    assert_eq!(
        state(&pool, "north", Audit::NAME, key).await,
        Some((40, false))
    );

    let same = command(Id::Strong(Strong(key.into())));
    dispatch(&store, &continuation, "south", "follow", &same, Completed).await;
    assert_eq!(state(&pool, "south", State::NAME, key).await, None);
    dispatch(&store, &main, "south", "start-or-handle", &same, Completed).await;
    dispatch(&store, &main, "north", "start-or-handle", &same, Completed).await;
    assert_eq!(
        state(&pool, "north", State::NAME, key).await,
        Some((3, false))
    );
    assert_eq!(
        state(&pool, "south", State::NAME, key).await,
        Some((1, false))
    );
    dispatch(
        &store,
        &continuation,
        "north",
        "follow",
        &command(Id::Header),
        Dead,
    )
    .await;

    let mut finish = same;
    finish.finish = true;
    dispatch(&store, &continuation, "north", "follow", &finish, Completed).await;
    dispatch(&store, &main, "north", "start", &start, Dead).await;
    dispatch(&store, &main, "north", "start-or-handle", &start, Completed).await;
    assert_eq!(
        state(&pool, "north", State::NAME, key).await,
        Some((4, true))
    );
    assert_eq!(continuation.run_once(8).await.unwrap(), 0);

    let guid = Uuid::new_v4();
    for id in [Id::Guid(guid), Id::Int(7), Id::Long(4_000_000_001)] {
        let key = id.explicit().unwrap();
        dispatch(
            &store,
            &main,
            "north",
            "start-or-handle",
            &command(id),
            Completed,
        )
        .await;
        assert_eq!(
            state(&pool, "north", State::NAME, &key).await,
            Some((1, false))
        );
    }
    let from_envelope = dispatch(
        &store,
        &main,
        "north",
        "start-or-handle",
        &command(Id::Envelope),
        Completed,
    )
    .await;
    assert_eq!(
        state(&pool, "north", State::NAME, &from_envelope.to_string()).await,
        Some((1, false))
    );
}
