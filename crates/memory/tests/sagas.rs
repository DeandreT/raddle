//! Register ordinary typed handlers over an explicitly selected prototype.
#![allow(clippy::unwrap_used)]

use std::num::NonZeroUsize;

use raddle::{
    ExecutionError, Request, Runtime, RuntimeBuilder,
    wire::{Codecs, WireMessage},
};
use raddle_memory::{Deployment, Error, Mode, PrototypePolicy, Saga, Store};
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
struct Shipment(u32);

impl WireMessage for Shipment {
    const NAME: &'static str = "prototype.shipment";
    const VERSION: u32 = 1;
}

#[derive(Clone, Copy)]
struct Key {
    tenant: &'static str,
    correlation: &'static str,
}

struct Start(Key, u32);
struct Pack(Key, u32);
struct Deliver(Key, u32);

#[derive(Debug, thiserror::Error)]
enum Rejected {
    #[error(transparent)]
    Storage(#[from] Error),
    #[error("shipment cannot be packed or delivered")]
    Invalid,
}

impl Request for Start {
    type Reply = ();
    type Error = Error;
}

impl Request for Pack {
    type Reply = u32;
    type Error = Rejected;
}

impl Request for Deliver {
    type Reply = u32;
    type Error = Rejected;
}

fn prototype() -> Store {
    Store::open(
        Mode::Prototype,
        PrototypePolicy::new(Deployment::NonProduction),
        NonZeroUsize::new(3).unwrap(),
    )
    .unwrap()
}

fn register(store: Store) -> Runtime {
    let mut builder = RuntimeBuilder::default();
    let start = store.clone();
    builder
        .handle(move |Start(key, items)| {
            let start = start.clone();
            async move { start.start_saga(key.tenant, key.correlation, Shipment(items)) }
        })
        .unwrap();
    let pack = store.clone();
    builder
        .handle(move |Pack(key, items)| {
            let pack = pack.clone();
            async move {
                pack.handle_saga(
                    key.tenant,
                    key.correlation,
                    &Codecs::default(),
                    |saga: &mut Saga<Shipment>| {
                        saga.state_mut().0 += items;
                        if saga.state().0 > 20 {
                            return Err(Rejected::Invalid);
                        }
                        Ok(saga.state().0)
                    },
                )
            }
        })
        .unwrap();
    builder
        .handle(move |Deliver(key, expected)| {
            let store = store.clone();
            async move {
                store.handle_saga(
                    key.tenant,
                    key.correlation,
                    &Codecs::default(),
                    |saga: &mut Saga<Shipment>| {
                        saga.finish();
                        let items = saga.state().0;
                        if items != expected {
                            return Err(Rejected::Invalid);
                        }
                        Ok(items)
                    },
                )
            }
        })
        .unwrap();
    builder.build()
}

#[tokio::test]
async fn registered_prototype_saga_runs_correlated_lifecycle_and_loses_state_on_reopen() {
    let runtime = register(prototype());
    let north = Key {
        tenant: "north",
        correlation: "first",
    };
    let south = Key {
        tenant: "south",
        ..north
    };
    let other = Key {
        correlation: "second",
        ..north
    };
    assert!(matches!(
        runtime.invoke(Pack(north, 1)).await,
        Err(ExecutionError::Handler(Rejected::Storage(Error::Missing)))
    ));
    for (key, initial) in [(north, 2), (south, 5), (other, 8)] {
        runtime.invoke(Start(key, initial)).await.unwrap();
    }
    assert!(matches!(
        runtime.invoke(Start(north, 3)).await,
        Err(ExecutionError::Handler(Error::Exists))
    ));
    assert_eq!(runtime.invoke(Pack(north, 3)).await.unwrap(), 5);
    assert!(matches!(
        runtime.invoke(Pack(north, 20)).await,
        Err(ExecutionError::Handler(Rejected::Invalid))
    ));
    assert!(matches!(
        runtime.invoke(Deliver(north, 25)).await,
        Err(ExecutionError::Handler(Rejected::Invalid))
    ));
    assert_eq!(runtime.invoke(Deliver(north, 5)).await.unwrap(), 5);
    assert!(matches!(
        runtime.invoke(Pack(north, 1)).await,
        Err(ExecutionError::Handler(Rejected::Storage(Error::Missing)))
    ));
    runtime.invoke(Start(north, 11)).await.unwrap();
    assert_eq!(runtime.invoke(Pack(south, 1)).await.unwrap(), 6);
    assert_eq!(runtime.invoke(Pack(other, 1)).await.unwrap(), 9);

    let fresh = register(prototype());
    for key in [north, south, other] {
        assert!(matches!(
            fresh.invoke(Pack(key, 1)).await,
            Err(ExecutionError::Handler(Rejected::Storage(Error::Missing)))
        ));
    }
    assert_eq!(runtime.invoke(Deliver(north, 11)).await.unwrap(), 11);
}

#[test]
fn stale_saga_completion_cannot_remove_a_restarted_identity() {
    let store = prototype();
    let codecs = Codecs::default();
    store.start_saga("north", "first", Shipment(3)).unwrap();
    let stale: Result<(), Error> =
        store.handle_saga("north", "first", &codecs, |saga: &mut Saga<Shipment>| {
            store.handle_saga("north", "first", &codecs, |current: &mut Saga<Shipment>| {
                current.finish();
                Ok::<_, Error>(())
            })?;
            store.start_saga("north", "first", Shipment(3))?;
            saga.finish();
            Ok(())
        });
    assert!(matches!(stale, Err(Error::SagaConflict)));
    assert_eq!(
        store
            .document::<Shipment>("north", "first", &codecs)
            .unwrap()
            .unwrap()
            .0,
        3
    );
}
