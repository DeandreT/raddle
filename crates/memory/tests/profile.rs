//! Exercise explicit opt-in and independent tenant snapshots.
#![allow(clippy::unwrap_used)]

use std::{num::NonZeroUsize, sync::Barrier, thread};

use raddle::{
    storage::StorageAction,
    wire::{Codecs, WireMessage},
};
use raddle_memory::{Error, Mode, Store};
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
    assert!(matches!(
        Store::open(Mode::default(), capacity),
        Err(Error::Disabled)
    ));
    let store = Store::open(Mode::Prototype, capacity).unwrap();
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

    let reopened = Store::open(Mode::Prototype, capacity).unwrap();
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
