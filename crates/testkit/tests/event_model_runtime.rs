//! Observing the actual local registry is independent of invoking it.
#![cfg(feature = "event-model")]
#![allow(clippy::unwrap_used)]

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use raddle::wire::WireMessage;
use raddle::{Request, RuntimeBuilder};
use raddle_testkit::event_model::runtime::{
    Contract, Declared, Disagreement, Error, Registered, Role, describe,
};
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
struct Place;

impl WireMessage for Place {
    const NAME: &'static str = "orders.place";
    const VERSION: u32 = 2;
}

impl Request for Place {
    type Reply = ();
    type Error = Infallible;
}

#[derive(Deserialize, Serialize)]
struct Read;

impl WireMessage for Read {
    const NAME: &'static str = "orders.read";
    const VERSION: u32 = 1;
}

impl Request for Read {
    type Reply = Card;
    type Error = Infallible;
}

#[derive(Deserialize, Serialize, PartialEq, Eq, Debug)]
struct Card;

impl WireMessage for Card {
    const NAME: &'static str = "orders.card";
    const VERSION: u32 = 3;
}

#[derive(Deserialize, Serialize)]
struct Unregistered;

impl WireMessage for Unregistered {
    const NAME: &'static str = Place::NAME;
    const VERSION: u32 = Place::VERSION;
}

impl Request for Unregistered {
    type Reply = ();
    type Error = Infallible;
}

#[tokio::test]
async fn registered_request_roles_join_exact_slices_and_report_module_disagreement_offline() {
    let calls = Arc::new(AtomicUsize::new(0));
    let invoked = Arc::clone(&calls);
    let mut builder = RuntimeBuilder::default();
    builder
        .handle(move |_: Place| {
            invoked.fetch_add(1, Ordering::Relaxed);
            async { Ok(()) }
        })
        .unwrap();
    builder.handle(|_: Read| async { Ok(Card) }).unwrap();
    let runtime = builder.build();
    assert!(
        Registered::command::<Unregistered>(&runtime, "orders.missing", "ordering")
            .unwrap()
            .is_none()
    );

    let declared = [
        Declared {
            slice: "orders.request",
            module: "ordering",
            role: Role::Command {
                input: Contract::of::<Place>().unwrap(),
            },
        },
        Declared {
            slice: "orders.find",
            module: "ordering",
            role: Role::Query {
                input: Contract::of::<Read>().unwrap(),
                read_model: Contract::of::<Card>().unwrap(),
            },
        },
        Declared {
            slice: "orders.missing",
            module: "other",
            role: Role::Command {
                input: Contract::of::<Unregistered>().unwrap(),
            },
        },
    ];
    let actual = [
        Registered::command::<Place>(&runtime, "orders.request", "fulfillment")
            .unwrap()
            .unwrap(),
        Registered::query::<Read>(&runtime, "orders.find", "ordering")
            .unwrap()
            .unwrap(),
    ];
    let reports = describe(&declared, &actual, Some("ordering")).unwrap();
    assert_eq!(reports.len(), 2);
    assert_eq!(reports[0].slice, "orders.find");
    assert_eq!(reports[0].disagreement, None);
    assert_eq!(reports[1].slice, "orders.request");
    assert_eq!(reports[1].disagreement, Some(Disagreement::Different));
    let content = serde_json::to_value(reports).unwrap();
    assert_eq!(content[0]["registered"]["role"]["kind"], "query");
    assert_eq!(
        content[0]["registered"]["role"]["read_model"]["name"],
        "orders.card"
    );
    assert_eq!(content[0]["registered"]["role"]["read_model"]["version"], 3);
    assert_eq!(content[1]["declared"]["module"], "ordering");
    assert_eq!(content[1]["registered"]["module"], "fulfillment");
    assert_eq!(content[1]["registered"]["role"]["input"]["version"], 2);
    assert!(
        content[1]["registered"]["role"]
            .get("emitted_events")
            .is_none()
    );
    assert_eq!(
        describe(&declared, &actual, Some("other")).unwrap()[0].disagreement,
        Some(Disagreement::Unregistered)
    );

    let duplicate = [
        Registered::query::<Read>(&runtime, "orders.find", "ordering")
            .unwrap()
            .unwrap(),
        Registered::query::<Read>(&runtime, "orders.find", "fulfillment")
            .unwrap()
            .unwrap(),
    ];
    assert!(matches!(
        describe(&declared, &duplicate, None),
        Err(Error::DuplicateSlice("orders.find"))
    ));
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    runtime.invoke(Place).await.unwrap();
    assert_eq!(runtime.invoke(Read).await.unwrap(), Card);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
}
