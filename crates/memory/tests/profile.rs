//! Exercise explicit opt-in and independent tenant snapshots.
#![allow(clippy::unwrap_used)]

use std::{
    num::NonZeroUsize,
    sync::{Arc, Barrier},
    thread,
};

use raddle::{
    ExecutionError, Request, Runtime, RuntimeBuilder, SubscriptionName,
    storage::{ProviderMap, ProviderSelectionError, StorageAction},
    wire::{Codecs, WireMessage},
};
use raddle_memory::{Deployment, Error, Mode, PrototypePolicy, Store};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Count(u32);

impl WireMessage for Count {
    const NAME: &'static str = "memory.count";
    const VERSION: u32 = 1;
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Other(u32);

impl WireMessage for Other {
    const NAME: &'static str = "memory.other";
    const VERSION: u32 = 1;
}

#[test]
fn prototype_uses_shared_actions_and_optimistic_tenant_streams() {
    let capacity = NonZeroUsize::new(8).unwrap();
    let codecs = Codecs::default();
    let policy = PrototypePolicy::new(Deployment::NonProduction);
    assert!(matches!(
        Store::open(Mode::default(), policy, capacity),
        Err(Error::Disabled)
    ));
    let store = Store::open(Mode::Prototype, policy, capacity).unwrap();
    assert!(matches!(
        store.apply("north", "same-id", StorageAction::Store(Count(77))),
        Err(Error::Missing)
    ));
    for (tenant, value) in [("north", 1), ("south", 2)] {
        assert!(
            store
                .apply(tenant, "same-id", StorageAction::Insert(Count(value)))
                .unwrap()
        );
    }
    assert!(matches!(
        store.apply("north", "same-id", StorageAction::Insert(Count(99))),
        Err(Error::Exists)
    ));
    store
        .apply("north", "same-id", StorageAction::Update(Count(3)))
        .unwrap();
    store
        .apply("north", "same-id", StorageAction::Upsert(Other(4)))
        .unwrap();
    for (tenant, value) in [("north", 3), ("south", 2)] {
        assert_eq!(
            store.document(tenant, "same-id", &codecs).unwrap(),
            Some(Count(value))
        );
    }
    assert_eq!(
        store.document("north", "same-id", &codecs).unwrap(),
        Some(Other(4))
    );

    let stream = Uuid::new_v4();
    store.append("north", stream, 0, &[Count(5)]).unwrap();
    store.append("south", stream, 0, &[Count(9)]).unwrap();
    let barrier = Barrier::new(2);
    thread::scope(|threads| {
        let attempts: Vec<_> = [6, 7]
            .into_iter()
            .map(|value| {
                let store = store.clone();
                let barrier = &barrier;
                threads.spawn(move || {
                    barrier.wait();
                    store.append("north", stream, 1, &[Count(value)])
                })
            })
            .collect();
        let results: Vec<_> = attempts
            .into_iter()
            .map(|attempt| attempt.join().unwrap())
            .collect();
        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(result, Ok(2)))
                .count(),
            1
        );
        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(result, Err(Error::Conflict)))
                .count(),
            1
        );
    });
    assert_eq!(
        store
            .events::<Count>("north", stream, 0, 1, &codecs)
            .unwrap(),
        [Count(5)]
    );
    assert_eq!(
        store
            .events::<Count>("south", stream, 0, 2, &codecs)
            .unwrap(),
        [Count(9)]
    );
    let page = store
        .events::<Count>("north", stream, 1, 1, &codecs)
        .unwrap();
    assert!(matches!(page.as_slice(), [Count(6 | 7)]));
    assert!(matches!(
        store.append("north", stream, 2, &[Other(1)]),
        Err(Error::Conflict)
    ));
    assert!(matches!(
        store.append("north", stream, 2, &[Count(10), Count(11), Count(12)]),
        Err(Error::Capacity)
    ));
    assert!(
        store
            .events::<Count>("north", stream, 2, 1, &codecs)
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .apply("north", "same-id", StorageAction::Delete(Other(0)))
            .unwrap()
    );
    assert_eq!(
        store
            .append("north", stream, 2, &[Count(10), Count(11), Count(12)])
            .unwrap(),
        5
    );

    let reopened = Store::open(Mode::Prototype, policy, capacity).unwrap();
    assert!(
        reopened
            .document::<Count>("north", "same-id", &codecs)
            .unwrap()
            .is_none()
    );
    assert!(
        reopened
            .events::<Count>("north", stream, 0, 8, &codecs)
            .unwrap()
            .is_empty()
    );
}

struct ReadCount;

#[derive(Debug, thiserror::Error)]
enum ReadError {
    #[error(transparent)]
    Selection(#[from] ProviderSelectionError),
    #[error(transparent)]
    Storage(#[from] Error),
}

impl Request for ReadCount {
    type Reply = Option<Count>;
    type Error = ReadError;
}

fn configure_runtime(
    mode: Option<Mode>,
    policy: PrototypePolicy,
    initial: Option<Count>,
) -> Result<Runtime, Error> {
    let mut providers = ProviderMap::default();
    let name = SubscriptionName::try_new("prototype").unwrap();
    if let Some(mode) = mode {
        let store = Store::open(mode, policy, NonZeroUsize::new(8).unwrap())?;
        if let Some(value) = initial {
            store.apply("north", "count", StorageAction::Insert(value))?;
        }
        providers
            .register::<Count>(name.clone(), Some("north"), store)
            .unwrap();
    }
    let providers = Arc::new(providers);
    let mut runtime = RuntimeBuilder::default();
    runtime
        .handle(move |_: ReadCount| {
            let providers = providers.clone();
            let name = name.clone();
            async move {
                let store = providers.resolve::<Count>("north", Some(&name))?;
                Ok(store.document("north", "count", &Codecs::default())?)
            }
        })
        .unwrap();
    Ok(runtime.build())
}

#[tokio::test]
async fn declared_production_requires_separate_permission_before_runtime_startup() {
    let local = PrototypePolicy::new(Deployment::NonProduction);
    let production = PrototypePolicy::new(Deployment::Production);
    assert!(matches!(
        configure_runtime(Some(Mode::Prototype), production, Some(Count(1))),
        Err(Error::ProductionRefused)
    ));

    let allowed = production.allow_volatile_in_production();
    assert!(matches!(
        configure_runtime(Some(Mode::Disabled), allowed, None),
        Err(Error::Disabled)
    ));
    let unselected = configure_runtime(None, allowed, None).unwrap();
    assert!(matches!(
        unselected.invoke(ReadCount).await,
        Err(ExecutionError::Handler(ReadError::Selection(
            ProviderSelectionError::Unmapped
        )))
    ));

    for policy in [local, allowed] {
        let running = configure_runtime(Some(Mode::Prototype), policy, Some(Count(1))).unwrap();
        assert_eq!(running.invoke(ReadCount).await.unwrap(), Some(Count(1)));
        let reopened = configure_runtime(Some(Mode::Prototype), policy, None).unwrap();
        assert_eq!(reopened.invoke(ReadCount).await.unwrap(), None);
    }
}
