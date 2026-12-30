//! Observing the actual local registry is independent of invoking it.
#![cfg(feature = "event-model")]
#![allow(clippy::unwrap_used)]

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use raddle::wire::WireMessage;
use raddle::{Event, Request, RuntimeBuilder, SubscriptionName};
use raddle_testkit::event_model::runtime::{
    Contract, Declared, Disagreement, Error, Registered, Role, describe,
    describe_with_specifications,
};
use raddle_testkit::event_model::scaffold::{Declaration, Shape, Status, Trigger, write_missing};
use raddle_testkit::event_model::{Binding, Issue, Slice, reconcile};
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

impl Event for Card {
    type Error = Infallible;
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

#[derive(Deserialize, Serialize)]
struct ForeignCard;

impl WireMessage for ForeignCard {
    const NAME: &'static str = Card::NAME;
    const VERSION: u32 = Card::VERSION;
}

impl Event for ForeignCard {
    type Error = Infallible;
}

#[tokio::test]
async fn model_subscriber_role_uses_exact_native_event_type_and_subscription() {
    let calls = Arc::new(AtomicUsize::new(0));
    let invoked = Arc::clone(&calls);
    let subscribed = SubscriptionName::try_new("audit-card").unwrap();
    let missing = SubscriptionName::try_new("other-card").unwrap();
    let mut builder = RuntimeBuilder::default();
    builder
        .subscribe::<Card, _, _>(subscribed.clone(), move |_| {
            invoked.fetch_add(1, Ordering::Relaxed);
            async { Ok(()) }
        })
        .unwrap();
    let runtime = builder.build();
    let actual =
        [
            Registered::subscriber::<Card>(&runtime, "orders.audit", "ordering", &subscribed)
                .unwrap()
                .unwrap(),
        ];
    assert!(
        Registered::subscriber::<ForeignCard>(&runtime, "orders.audit", "ordering", &subscribed)
            .unwrap()
            .is_none()
    );
    assert!(
        Registered::subscriber::<Card>(&runtime, "orders.audit", "ordering", &missing)
            .unwrap()
            .is_none()
    );
    let declared = [Declared {
        slice: "orders.audit",
        module: "ordering",
        role: Role::EventSubscriber {
            input: Contract::of::<Card>().unwrap(),
            subscription: missing.as_str().to_owned(),
        },
    }];
    let report = describe(&declared, &actual, Some("ordering")).unwrap();
    let report = serde_json::to_value(report).unwrap();
    assert_eq!(report[0]["disagreement"], "different");
    assert_eq!(report[0]["declared"]["role"]["subscription"], "other-card");
    let role = &report[0]["registered"]["role"];
    assert_eq!(role["kind"], "event_subscriber");
    assert_eq!(role["subscription"], "audit-card");
    assert_eq!(
        role["input"],
        serde_json::json!({"name": Card::NAME, "version": Card::VERSION})
    );
    assert!(role.get("emitted_events").is_none());
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    let actual = runtime.publish(Card).await;
    let mut outcomes = actual.outcomes();
    assert_eq!(outcomes.len(), 1);
    let handled = outcomes.next().unwrap();
    assert_eq!(handled.name(), &subscribed);
    assert!(handled.result().is_ok());
    assert_eq!(calls.load(Ordering::Relaxed), 1);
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

    // Scaffold from the whole prepared application. A disagreement is still an
    // implemented slice; filtering it out by declared module could duplicate it.
    let model = describe(&declared, &actual, None).unwrap();
    let implemented: Vec<_> = model
        .iter()
        .filter(|report| report.registered.is_some())
        .map(|report| report.slice)
        .collect();
    let slices = declared.each_ref().map(|declaration| Slice {
        id: declaration.slice,
        specifications: &[],
    });
    let declarations = [
        Declaration {
            slice: &slices[0],
            shape: Shape::Command(Some(Trigger::Message)),
        },
        Declaration {
            slice: &slices[1],
            shape: Shape::Query(Some(Trigger::Http)),
        },
        Declaration {
            slice: &slices[2],
            shape: Shape::Command(Some(Trigger::Message)),
        },
    ];
    let output = tempfile::tempdir().unwrap();
    let notices = write_missing(output.path(), &declarations, &implemented).unwrap();
    assert_eq!(notices[0].slice, "orders.find");
    assert_eq!(notices[0].status, Status::Implemented);
    assert_eq!(notices[1].slice, "orders.missing");
    assert_eq!(
        notices[1].status,
        Status::Written {
            file: "slice-orders.missing.rs".to_owned(),
        }
    );
    assert_eq!(notices[2].slice, "orders.request");
    assert_eq!(notices[2].status, Status::Implemented);
    assert_eq!(std::fs::read_dir(output.path()).unwrap().count(), 1);
    let stub = std::fs::read_to_string(output.path().join("slice-orders.missing.rs")).unwrap();
    assert!(stub.contains("Err(Unimplemented)"));
    assert!(!runtime.has_request::<Unregistered>());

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

#[test]
fn module_filter_preserves_ambiguous_spec_links() {
    let mut builder = RuntimeBuilder::default();
    builder.handle(|_: Place| async { Ok(()) }).unwrap();
    builder.handle(|_: Read| async { Ok(Card) }).unwrap();
    let runtime = builder.build();
    let declared =
        [("orders.place", "ordering"), ("stock.reserve", "stock")].map(|(slice, module)| {
            Declared {
                slice,
                module,
                role: Role::Command {
                    input: Contract::of::<Place>().unwrap(),
                },
            }
        });
    let actual = [
        Registered::command::<Place>(&runtime, "orders.place", "fulfillment")
            .unwrap()
            .unwrap(),
        Registered::query::<Read>(&runtime, "orders.read", "ordering")
            .unwrap()
            .unwrap(),
    ];
    let mut slices = [
        Slice {
            id: "orders.place",
            specifications: &["valid", "shared", "twice", "wrong", "missing", "accepted"],
        },
        Slice {
            id: "stock.reserve",
            specifications: &["shared"],
        },
    ];
    let mut bindings = [
        ("valid", "orders.place"),
        ("shared", "orders.place"),
        ("twice", "orders.place"),
        ("twice", "stock.reserve"),
        ("wrong", "stock.reserve"),
        ("accepted", "orders.place"),
        ("extra", "orders.read"),
    ]
    .map(|(specification, slice)| Binding {
        specification,
        slice,
    });
    let module = Some("ordering");
    let report =
        describe_with_specifications(&declared, &actual, &slices, &bindings, module).unwrap();
    assert_eq!(report.issues, reconcile(&slices, &bindings));
    assert!(report.issues.contains(&Issue::DuplicateModelSpecification {
        specification: "shared",
    }));
    assert!(report.issues.contains(&Issue::DuplicateBinding {
        specification: "twice",
    }));
    assert!(report.issues.contains(&Issue::WrongSlice {
        specification: "wrong",
        expected: "orders.place",
        actual: "stock.reserve",
    }));
    assert_eq!(report.slices.len(), 2);
    let placed = &report.slices[0];
    assert_eq!(placed.runtime.slice, "orders.place");
    assert_eq!(placed.runtime.disagreement, Some(Disagreement::Different));
    assert_eq!(placed.specifications, ["accepted", "valid"]);
    let read = &report.slices[1];
    assert_eq!(read.runtime.slice, "orders.read");
    assert_eq!(read.runtime.disagreement, Some(Disagreement::Undeclared));
    assert!(read.specifications.is_empty());

    let original = serde_json::to_value(describe(&declared, &actual, module).unwrap()).unwrap();
    let joined = serde_json::to_value(&report).unwrap();
    for (i, row) in original.as_array().unwrap().iter().enumerate() {
        assert_eq!(&joined["slices"][i]["runtime"], row);
        assert!(row.get("specifications").is_none());
    }
    slices.reverse();
    bindings.reverse();
    let reversed =
        describe_with_specifications(&declared, &actual, &slices, &bindings, module).unwrap();
    assert_eq!(serde_json::to_value(reversed).unwrap(), joined);
    let stock = describe_with_specifications(&declared, &actual, &slices, &bindings, Some("stock"))
        .unwrap();
    assert_eq!(stock.issues, report.issues);
    assert_eq!(stock.slices.len(), 1);
    assert!(stock.slices[0].specifications.is_empty());
    assert_eq!(
        stock.slices[0].runtime.disagreement,
        Some(Disagreement::Unregistered)
    );

    // A unique ID on a repeated model slice still has no unique target.
    slices[0].id = "orders.place";
    let duplicate =
        describe_with_specifications(&declared, &actual, &slices, &bindings, None).unwrap();
    assert!(duplicate.issues.contains(&Issue::DuplicateSlice {
        slice: "orders.place"
    }));
    assert!(
        duplicate
            .slices
            .iter()
            .all(|row| row.specifications.is_empty())
    );
}

#[cfg(feature = "event-model-monitor")]
#[tokio::test]
async fn monitor_receives_offline_model_json_as_put_and_rejects_non_success() {
    use std::time::Duration;

    use axum::Router;
    use axum::body::Bytes;
    use axum::http::{HeaderMap, StatusCode, header};
    use axum::routing::put;
    use raddle_testkit::event_model::monitor::{PublishError, publish};

    let mut builder = RuntimeBuilder::default();
    builder.handle(|_: Read| async { Ok(Card) }).unwrap();
    let runtime = builder.build();
    let registered = [
        Registered::query::<Read>(&runtime, "orders.find", "ordering")
            .unwrap()
            .unwrap(),
    ];
    let report = describe(&[], &registered, None).unwrap();
    let offline = serde_json::to_vec(&report).unwrap();
    let (received, mut requests) = tokio::sync::mpsc::unbounded_channel();
    let app = Router::new()
        .route(
            "/report",
            put(move |headers: HeaderMap, body: Bytes| async move {
                received.send((headers, body)).unwrap();
                StatusCode::NO_CONTENT
            }),
        )
        .route(
            "/redirect",
            put(|| async {
                (
                    StatusCode::TEMPORARY_REDIRECT,
                    [(header::LOCATION, "/report")],
                )
            }),
        )
        .route(
            "/rejected",
            put(|| async { (StatusCode::SERVICE_UNAVAILABLE, "private monitor response") }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (stop, shutdown) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = shutdown.await;
            })
            .await
    });

    let budget = Duration::from_secs(5);
    publish(&format!("{base}/report"), &report, budget)
        .await
        .unwrap();
    let (headers, bytes) = requests.try_recv().unwrap();
    assert_eq!(headers[header::CONTENT_TYPE], "application/json");
    assert_eq!(bytes.as_ref(), offline);
    for (route, code) in [("redirect", 307), ("rejected", 503)] {
        let error = publish(&format!("{base}/{route}"), &report, budget)
            .await
            .unwrap_err();
        assert!(matches!(error, PublishError::Rejected(status) if status == code));
        assert!(!error.to_string().contains("private monitor response"));
    }
    assert!(matches!(
        publish(&format!("{base}/report#fragment"), &report, budget).await,
        Err(PublishError::InvalidUrl)
    ));
    assert!(requests.try_recv().is_err());
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
}
