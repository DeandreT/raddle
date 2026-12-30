//! Actual publication, ingress and intent paths over one compiled native resolver.
#![allow(clippy::unwrap_used)]

use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use chrono::{TimeZone, Utc};
use raddle::routing::EndpointAlias;
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle::{Request, RequestFamily, RuntimeBuilder};
use raddle_messaging::routing::{
    LocalRouting, MessageDeclaration, MessageRole, MessageSelector, RoutingConfig, RoutingError,
    SourceOptions,
};
use raddle_messaging::{
    BoxFuture, BusBuilder, BusError, JsonIngress, LocalQueue, MessageContext, QueueMode,
    QueueSettings, RemoteInvoker, TrustedOrigin,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Order(i32);
impl WireMessage for Order {
    const NAME: &'static str = "routing.order";
    const VERSION: u32 = 1;
}
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Other(i32);
impl WireMessage for Other {
    const NAME: &'static str = "routing.other";
    const VERSION: u32 = 1;
}
#[derive(Clone, Debug, Serialize, Deserialize)]
struct V2(i32);
impl WireMessage for V2 {
    const NAME: &'static str = "routing.order";
    const VERSION: u32 = 2;
}
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Reply(i32);
impl WireMessage for Reply {
    const NAME: &'static str = "routing.reply";
    const VERSION: u32 = 1;
}
impl Request for Order {
    type Reply = Reply;
    type Error = Infallible;
}

type History = Arc<Mutex<Vec<(String, Envelope)>>>;
#[derive(Clone, Default)]
struct Recorder(History);
impl Transport for Recorder {
    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        self.0
            .lock()
            .unwrap()
            .push((destination.into(), envelope.clone()));
        if destination == "broken" {
            Err(TransportError::Transient)
        } else {
            Ok(())
        }
    }
}
fn origin() -> TrustedOrigin {
    TrustedOrigin::authenticated("tenant-a", "source-a", None).unwrap()
}
fn alias(name: &str) -> EndpointAlias {
    EndpointAlias::try_new(name).unwrap()
}
fn config() -> RoutingConfig {
    let mut config = RoutingConfig::default();
    config
        .declare(
            MessageDeclaration::of::<Order>(MessageRole::Outgoing)
                .unwrap()
                .module("app::orders::events")
                .unwrap()
                .family("orders")
                .unwrap(),
        )
        .unwrap();
    config
        .declare(
            MessageDeclaration::of::<Other>(MessageRole::PublishOnly)
                .unwrap()
                .module("app::orders_extra")
                .unwrap(),
        )
        .unwrap();
    config
        .declare(
            MessageDeclaration::of::<V2>(MessageRole::PublishOnly)
                .unwrap()
                .module("app::orders")
                .unwrap()
                .family("orders")
                .unwrap(),
        )
        .unwrap();
    config
}
fn builder(recorder: &Recorder) -> BusBuilder {
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    for name in ["custom", "explicit", "convention", "projected", "broken"] {
        builder.remote(name, recorder.clone()).unwrap();
    }
    let (queue, _runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 8,
        parallelism: 1,
    })
    .unwrap();
    builder.local("local", queue).unwrap();
    let captured = recorder.clone();
    builder
        .handle::<Order, _, _>("local", move |_, context| {
            let captured = captured.clone();
            async move {
                captured
                    .0
                    .lock()
                    .unwrap()
                    .push(("local".into(), context.envelope().clone()));
                Ok(())
            }
        })
        .unwrap();
    builder
}
fn names(recorder: &Recorder) -> Vec<String> {
    recorder
        .0
        .lock()
        .unwrap()
        .iter()
        .map(|(name, _)| name.clone())
        .collect()
}
fn rule(config: &mut RoutingConfig, target: &str) {
    config
        .rule(
            "order-rule",
            "Exact order publication",
            MessageSelector::exact::<Order>().unwrap(),
            vec![alias(target)],
        )
        .unwrap();
}
fn conventions(config: &mut RoutingConfig) {
    config
        .convention(
            "external-convention",
            "Declared external convention",
            |_: &MessageDeclaration| Ok(vec![alias("convention")]),
        )
        .unwrap();
}

#[tokio::test]
async fn offline_json_uses_frozen_full_contract_plans_without_opening_connections() {
    let recorder = Recorder::default();
    let mut builder = builder(&recorder);
    let database = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let options = sqlx::postgres::PgConnectOptions::new()
        .host("127.0.0.1")
        .port(database.local_addr().unwrap().port())
        .password("fixture-private-password");
    let pool = sqlx::postgres::PgPoolOptions::new().connect_lazy_with(options);
    builder
        .durable("offline", raddle_postgres::Store::new(pool.clone()))
        .unwrap();
    let mut config = config();
    rule(&mut config, "explicit");
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    config
        .source(
            "observe",
            "Configured startup selection",
            SourceOptions::PASS_THROUGH,
            move |_: &MessageDeclaration| {
                counter.fetch_add(1, Ordering::Relaxed);
                Ok(Vec::new())
            },
        )
        .unwrap();
    config
        .rule(
            "other-rule",
            "Publish-only rule",
            MessageSelector::exact::<Other>().unwrap(),
            vec![alias("offline")],
        )
        .unwrap();
    let bus = builder.build_routed(config).unwrap();
    let initial_calls = calls.load(Ordering::Relaxed);
    assert!(initial_calls > 0);
    let order = bus.explain_contract(Order::NAME, Order::VERSION).unwrap();
    assert_eq!(order, &bus.explain::<Order>().unwrap());
    assert!(
        bus.explain_contract("unknown-partial-name", Order::VERSION)
            .is_none()
    );
    assert!(bus.explain_contract(Order::NAME, 0).is_none());
    let unbound = bus.explain_contract(V2::NAME, V2::VERSION).unwrap();
    assert!(unbound.routes.is_empty());
    let other = bus.explain_contract(Other::NAME, Other::VERSION).unwrap();
    assert_eq!(other.routes[0].endpoint, "offline");
    assert!(other.invocation.is_empty());
    let dump = serde_json::to_value(bus.routing_plans().collect::<Vec<_>>()).unwrap();
    assert_eq!(
        dump,
        serde_json::to_value(bus.routing_plans().collect::<Vec<_>>()).unwrap()
    );
    assert_eq!(dump.as_array().unwrap().len(), 3);
    let published = dump
        .as_array()
        .unwrap()
        .iter()
        .find(|plan| plan["routes"][0]["endpoint"] == "explicit")
        .unwrap();
    assert!(
        published["steps"]
            .as_array()
            .unwrap()
            .iter()
            .any(|step| { step["source"] == "observe" && step["options"]["pass_through"] == true })
    );
    assert!(!dump.to_string().contains("fixture-private-password"));
    assert!(names(&recorder).is_empty());
    assert_eq!(calls.load(Ordering::Relaxed), initial_calls);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), database.accept())
            .await
            .is_err()
    );
    pool.close().await;
}

#[tokio::test]
async fn custom_accumulation_pass_through_and_empty_terminating_stages() {
    for (options, expected) in [
        (SourceOptions::ADDITIVE, vec!["custom"]),
        (SourceOptions::TERMINATING, vec!["custom"]),
        (SourceOptions::PASS_THROUGH, vec!["custom", "explicit"]),
    ] {
        let recorder = Recorder::default();
        let builder = builder(&recorder);
        let mut config = config();
        config
            .source(
                "custom-source",
                "An application source",
                options,
                |_: &MessageDeclaration| Ok(vec![alias("custom")]),
            )
            .unwrap();
        rule(&mut config, "explicit");
        conventions(&mut config);
        let bus = builder.build_routed(config).unwrap();
        let explanation = bus.explain::<Order>().unwrap();
        assert_eq!(
            explanation
                .routes
                .iter()
                .map(|r| r.endpoint.as_str())
                .collect::<Vec<_>>(),
            expected
        );
        bus.send(&Order(1), origin()).await.unwrap();
        bus.publish(&Order(2), origin()).await.unwrap();
        let encoded = Envelope::encode(&Order(3)).unwrap();
        bus.receive(
            &JsonIngress::new(Default::default()),
            &encoded.to_vec().unwrap(),
            origin(),
            Utc::now(),
            true,
        )
        .await
        .unwrap();
        assert_eq!(names(&recorder), expected.repeat(3));
        let parent =
            MessageContext::new(origin(), Envelope::encode(&Other(0)).unwrap(), Utc::now());
        let intents = bus.intents(&Order(4), &parent, true).unwrap();
        assert_eq!(intents.len(), 1);
        assert_eq!(
            intents[0]
                .deliveries
                .iter()
                .map(|d| d.destination.as_str())
                .collect::<Vec<_>>(),
            expected
        );
        if options == SourceOptions::ADDITIVE {
            let transforms = explanation
                .steps
                .iter()
                .find(|step| step.source == "transforms")
                .unwrap();
            assert!(!transforms.skipped);
            assert_eq!(transforms.contributions, 0);
            assert_eq!(transforms.blocking, 1);
            assert!(
                explanation
                    .steps
                    .iter()
                    .find(|step| step.source == "explicit")
                    .unwrap()
                    .skipped
            );
        }
    }
}

#[tokio::test]
async fn no_match_pass_through_empty_chain_and_no_subscriber_defaults() {
    for contributes in [false, true] {
        let recorder = Recorder::default();
        let builder = builder(&recorder);
        let mut config = config();
        config
            .source(
                "empty-or-pass",
                "Pass through never blocks",
                SourceOptions::PASS_THROUGH,
                move |_: &MessageDeclaration| {
                    Ok(if contributes {
                        vec![alias("custom")]
                    } else {
                        Vec::new()
                    })
                },
            )
            .unwrap();
        conventions(&mut config);
        let bus = builder.build_routed(config).unwrap();
        bus.send(&Order(1), origin()).await.unwrap();
        assert_eq!(
            names(&recorder),
            if contributes {
                vec!["custom", "convention"]
            } else {
                vec!["convention"]
            }
        );
    }
    let bus = BusBuilder::new(RuntimeBuilder::default().build())
        .build_routed(config())
        .unwrap();
    assert!(matches!(
        bus.send(&Order(1), origin()).await,
        Err(BusError::NoRoute)
    ));
    bus.publish(&Order(1), origin()).await.unwrap();
    assert!(bus.explain::<Order>().unwrap().routes.is_empty());
}

#[tokio::test]
async fn duplicates_count_before_dedup_and_frozen_callbacks_do_not_run_during_execution() {
    let recorder = Recorder::default();
    let calls = Arc::new(AtomicUsize::new(0));
    let mut config = config();
    config
        .source(
            "pass",
            "First pass contribution",
            SourceOptions::PASS_THROUGH,
            |_: &MessageDeclaration| Ok(vec![alias("custom")]),
        )
        .unwrap();
    let count = Arc::clone(&calls);
    config
        .source(
            "normal",
            "Duplicate blocking contribution",
            SourceOptions::ADDITIVE,
            move |_: &MessageDeclaration| {
                count.fetch_add(1, Ordering::SeqCst);
                Ok(vec![alias("custom"), alias("custom")])
            },
        )
        .unwrap();
    conventions(&mut config);
    let bus = builder(&recorder).build_routed(config).unwrap();
    let before = calls.load(Ordering::SeqCst);
    let explanation = bus.explain::<Order>().unwrap();
    assert_eq!(explanation.routes.len(), 1);
    assert_eq!(explanation.routes[0].sources, ["pass", "normal"]);
    assert_eq!(explanation.steps[1].contributions, 2);
    assert_eq!(explanation.steps[2].blocking, 2);
    bus.publish(&Order(1), origin()).await.unwrap();
    assert_eq!(names(&recorder), ["custom"]);
    assert_eq!(calls.load(Ordering::SeqCst), before);
}

#[tokio::test]
async fn explicit_local_additive_and_disabled_semantics() {
    for (mode, explicit, expected) in [
        (LocalRouting::Terminating, false, vec!["local"]),
        (LocalRouting::Additive, false, vec!["local", "convention"]),
        (LocalRouting::Disabled, false, vec!["convention"]),
        (LocalRouting::Additive, true, vec!["explicit"]),
    ] {
        let recorder = Recorder::default();
        let mut config = config();
        config.local_route::<Order>("local").unwrap();
        config.local_routing(mode);
        if explicit {
            rule(&mut config, "explicit");
        }
        conventions(&mut config);
        let bus = builder(&recorder).build_routed(config).unwrap();
        bus.publish(&Order(1), origin()).await.unwrap();
        assert_eq!(names(&recorder), expected);
    }
    // Disabled conventional local does not disable an explicit local queue route.
    let recorder = Recorder::default();
    let mut builder = builder(&recorder);
    let (queue, _runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap();
    builder.local("actual-local", queue).unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let called = count.clone();
    builder
        .handle::<Order, _, _>("actual-local", move |_, _| {
            let called = called.clone();
            async move {
                called.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }
        })
        .unwrap();
    builder.route::<Order>("actual-local").unwrap();
    let mut config = config();
    config.local_routing(LocalRouting::Disabled);
    builder
        .build_routed(config)
        .unwrap()
        .send(&Order(1), origin())
        .await
        .unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn grouped_send_and_publish_exclude_nested_module_before_inclusion() {
    use raddle::grouping::GroupId;
    use raddle_messaging::routing::{GroupingRule, RuleMatch};

    struct Grouped(Recorder);
    impl Transport for Grouped {
        fn preflight_dispatch(&self, _: &str, envelope: &Envelope) -> Result<(), TransportError> {
            assert!(envelope.dispatch().unwrap().is_resolved());
            Ok(())
        }

        async fn publish(&self, name: &str, envelope: &Envelope) -> Result<(), TransportError> {
            self.0.publish(name, envelope).await
        }
    }

    let recorder = Recorder::default();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    for name in ["orders", "events"] {
        builder
            .grouped_remote(name, Grouped(recorder.clone()))
            .unwrap();
    }
    let mut routing = config();
    let events = MessageSelector::module("app::orders::events").unwrap();
    routing
        .topology(
            "orders",
            MessageSelector::predicate(|message| {
                assert_ne!(message.module_name(), Some("app::orders::events"));
                message.in_family("orders")
            }),
            vec![events.clone()],
            vec![GroupingRule::custom(|envelope, _| {
                assert_eq!(envelope.version(), V2::VERSION);
                Ok(RuleMatch::Matched(GroupId::new("order-group")))
            })],
            vec![alias("orders")],
        )
        .unwrap();
    routing
        .topology(
            "events",
            events,
            vec![],
            vec![GroupingRule::tenant()],
            vec![alias("events")],
        )
        .unwrap();
    let bus = builder.build_routed(routing).unwrap();
    bus.send(&Order(1), origin()).await.unwrap();
    bus.publish(&Order(2), origin()).await.unwrap();
    bus.send(&V2(3), origin()).await.unwrap();
    bus.publish(&Other(4), origin()).await.unwrap();

    let history = recorder.0.lock().unwrap();
    assert_eq!(history.len(), 3);
    for (index, expected) in [(0, 1), (1, 2)] {
        let (name, envelope) = &history[index];
        assert_eq!(name, "events");
        assert_eq!(envelope.decode::<Order>().unwrap().0, expected);
        let group = envelope.dispatch().unwrap().group().unwrap();
        assert_eq!(group.as_str(), "tenant-a");
    }
    let (name, envelope) = &history[2];
    assert_eq!(name, "orders");
    assert_eq!(envelope.decode::<V2>().unwrap().0, 3);
    let group = envelope.dispatch().unwrap().group().unwrap();
    assert_eq!(group.as_str(), "order-group");
}

#[tokio::test]
async fn selectors_are_finite_concrete_versioned_and_module_boundary_aware() {
    for selector in [
        MessageSelector::family("orders").unwrap(),
        MessageSelector::module("app::orders").unwrap(),
        MessageSelector::predicate(|message| message.role() == MessageRole::PublishOnly),
    ] {
        let recorder = Recorder::default();
        let mut config = config();
        config
            .rule(
                "selection",
                "Bounded declared selection",
                selector,
                vec![alias("explicit")],
            )
            .unwrap();
        let bus = builder(&recorder).build_routed(config).unwrap();
        bus.publish(&Order(1), origin()).await.unwrap();
        bus.publish(&Other(2), origin()).await.unwrap();
        bus.publish(&V2(3), origin()).await.unwrap();
        bus.publish(&Reply(4), origin()).await.unwrap(); // undeclared
        let contracts: Vec<_> = recorder
            .0
            .lock()
            .unwrap()
            .iter()
            .map(|(_, e)| (e.contract().to_owned(), e.version()))
            .collect();
        assert_eq!(contracts.len(), 2);
        assert!(contracts.contains(&("routing.order".into(), 2)));
        assert!(!contracts.contains(&("routing.reply".into(), 1)));
    }
    let recorder = Recorder::default();
    let mut config = config();
    rule(&mut config, "explicit");
    let bus = builder(&recorder).build_routed(config).unwrap();
    bus.publish(&V2(1), origin()).await.unwrap();
    assert!(names(&recorder).is_empty());
}

#[tokio::test]
async fn publish_only_selectors_route_exact_versions_before_filtered_conventions() {
    let recorder = Recorder::default();
    let mut config = config();
    let nested = "app::orders::events::paid";
    let sibling = "app::orders_extra::events";
    for message in [
        MessageDeclaration::of::<Version<3>>(MessageRole::PublishOnly)
            .unwrap()
            .module(nested)
            .unwrap()
            .family("orders")
            .unwrap(),
        MessageDeclaration::of::<Version<4>>(MessageRole::PublishOnly)
            .unwrap()
            .module(nested)
            .unwrap(),
        MessageDeclaration::of::<Version<5>>(MessageRole::PublishOnly)
            .unwrap()
            .module(sibling)
            .unwrap()
            .family("orders")
            .unwrap(),
        MessageDeclaration::of::<Version<6>>(MessageRole::Outgoing)
            .unwrap()
            .module(sibling)
            .unwrap(),
    ] {
        config.declare(message).unwrap();
    }
    for (id, selector, destination) in [
        (
            "family",
            MessageSelector::family("orders").unwrap(),
            "explicit",
        ),
        (
            "module",
            MessageSelector::module("app::orders").unwrap(),
            "projected",
        ),
        (
            "predicate",
            MessageSelector::predicate(|m| {
                m.role() == MessageRole::PublishOnly && m.contract().name() == Version::<3>::NAME
            }),
            "custom",
        ),
    ] {
        config
            .rule(
                id,
                "Declared publication selection",
                selector,
                vec![alias(destination)],
            )
            .unwrap();
    }
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    config
        .convention(
            "fallback",
            "Publish-only fallback",
            move |m: &MessageDeclaration| {
                count.fetch_add(1, Ordering::SeqCst);
                Ok(if m.role() == MessageRole::PublishOnly {
                    vec![alias("convention")]
                } else {
                    vec![]
                })
            },
        )
        .unwrap();
    let bus = builder(&recorder).build_routed(config).unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 7);
    let frozen = bus.routing_plans().cloned().collect::<Vec<_>>();

    async fn check<M: WireMessage>(
        bus: &raddle_messaging::MessageBus,
        recorder: &Recorder,
        message: M,
        expected: &[(&str, &str)],
    ) {
        let plan = bus.explain::<M>().unwrap();
        assert_eq!(plan.routes.len(), expected.len());
        for (route, &(alias, source)) in plan.routes.iter().zip(expected) {
            assert_eq!(route.endpoint, alias);
            assert_eq!(
                (route.contract.as_str(), route.version),
                (M::NAME, M::VERSION)
            );
            assert_eq!(route.sources, [source]);
        }
        bus.publish(&message, origin()).await.unwrap();
        let mut history = recorder.0.lock().unwrap();
        assert_eq!(history.len(), expected.len());
        for ((alias, envelope), &(destination, _)) in history.drain(..).zip(expected) {
            assert_eq!(alias, destination);
            assert_eq!(
                (envelope.contract(), envelope.version()),
                (M::NAME, M::VERSION)
            );
            assert_eq!(
                serde_json::to_value(envelope.decode::<M>().unwrap()).unwrap(),
                serde_json::to_value(&message).unwrap()
            );
        }
    }

    let family = ("explicit", "family");
    let module = ("projected", "module");
    let predicate = ("custom", "predicate");
    check(&bus, &recorder, V2(12), &[family, module]).await;
    check(
        &bus,
        &recorder,
        Version::<3>(13),
        &[family, module, predicate],
    )
    .await;
    check(&bus, &recorder, Version::<4>(14), &[module, predicate]).await;
    check(&bus, &recorder, Version::<5>(15), &[family, predicate]).await;
    check(&bus, &recorder, Version::<6>(16), &[]).await;
    check(&bus, &recorder, Other(17), &[("convention", "fallback")]).await;
    bus.publish(&Reply(18), origin()).await.unwrap();
    assert!(bus.explain_contract(Reply::NAME, Reply::VERSION).is_none());
    assert!(names(&recorder).is_empty());

    bus.send_to("explicit", &Other(19), origin()).await.unwrap();
    assert_eq!(names(&recorder), ["explicit"]);
    assert_eq!(
        recorder.0.lock().unwrap()[0].1.decode::<Other>().unwrap().0,
        19
    );
    assert_eq!(bus.routing_plans().cloned().collect::<Vec<_>>(), frozen);
    assert_eq!(calls.load(Ordering::SeqCst), 7);
}

#[tokio::test]
async fn transform_priority_mixed_intents_stable_identity_and_origin_namespace() {
    let recorder = Recorder::default();
    let mut config = config();
    config
        .source(
            "pass",
            "Retain original publication",
            SourceOptions::PASS_THROUGH,
            |message: &MessageDeclaration| {
                Ok(
                    if message.contract().name() == Order::NAME
                        && message.contract().version().get() == 1
                    {
                        vec![alias("custom")]
                    } else {
                        Vec::new()
                    },
                )
            },
        )
        .unwrap();
    config
        .transform::<Order, Other>("to-other", 1, |m| Ok(Other(m.0 * 2)))
        .unwrap();
    rule(&mut config, "explicit");
    config
        .rule(
            "target",
            "Target publication",
            MessageSelector::exact::<Other>().unwrap(),
            vec![alias("projected")],
        )
        .unwrap();
    let mut builder = builder(&recorder);
    for header in [
        "application",
        "raddle-reply-to",
        "raddle-request-token",
        "raddle-reply-mode",
    ] {
        builder.propagate_header(header).unwrap();
    }
    let bus = builder.build_routed(config).unwrap();
    let time = Utc.timestamp_opt(1_700_000_000, 0).unwrap();
    let mut root = Envelope::with_identity(Uuid::from_u128(1), time, &Order(3))
        .unwrap()
        .correlated(Uuid::from_u128(2), Uuid::from_u128(3))
        .unwrap();
    for header in [
        "application",
        "unlisted",
        "raddle-reply-to",
        "raddle-request-token",
        "raddle-reply-mode",
    ] {
        root = root.with_header(header.into(), "value".into()).unwrap();
    }
    for _ in 0..2 {
        bus.dispatch(MessageContext::new(origin(), root.clone(), time), true)
            .await
            .unwrap();
    }
    let first_id = {
        let observations = recorder.0.lock().unwrap();
        assert_eq!(
            observations
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>(),
            ["custom", "projected", "custom", "projected"]
        );
        let projected = &observations[1].1;
        assert_eq!(projected.id(), observations[3].1.id());
        assert_ne!(projected.id(), root.id());
        assert_eq!(projected.decode::<Other>().unwrap().0, 6);
        assert_eq!(projected.created_at(), time);
        assert_eq!(projected.correlation_id(), root.correlation_id());
        assert_eq!(projected.causation_id(), root.causation_id());
        assert_eq!(
            projected
                .headers()
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["application"]
        );
        let first_id = projected.id();
        assert_eq!(
            first_id,
            Uuid::parse_str("eeb38438-06d6-879b-8a55-551e2808b970").unwrap()
        );
        first_id
    };
    for other_origin in [
        TrustedOrigin::authenticated("tenant-b", "source-a", None).unwrap(),
        TrustedOrigin::authenticated("tenant-a", "source-b", None).unwrap(),
    ] {
        bus.dispatch(MessageContext::new(other_origin, root.clone(), time), true)
            .await
            .unwrap();
        assert_ne!(first_id, recorder.0.lock().unwrap().last().unwrap().1.id());
    }
    let parent = MessageContext::new(origin(), Envelope::encode(&Reply(0)).unwrap(), time);
    assert!(matches!(
        bus.intent(&Order(3), &parent, true),
        Err(BusError::Routing(RoutingError::MultipleEnvelopes))
    ));
    let intents = bus.intents(&Order(3), &parent, true).unwrap();
    assert_eq!(intents.len(), 2);
    assert_eq!(
        intents[1].envelope.causation_id(),
        Some(parent.envelope().id())
    );
    let explanation = bus.explain::<Order>().unwrap();
    assert_eq!(explanation.routes[1].projections, ["to-other@1"]);
    assert_eq!(
        explanation
            .routes
            .iter()
            .map(|r| r.endpoint.as_str())
            .collect::<Vec<_>>(),
        ["custom", "projected"]
    );
}

#[tokio::test]
async fn unresolvable_transform_falls_through_and_failed_inputs_do_not_stop_neighbors() {
    let recorder = Recorder::default();
    let mut config = config();
    config
        .transform::<Order, Other>("to-other", 1, |m| Ok(Other(m.0)))
        .unwrap();
    rule(&mut config, "explicit");
    let bus = builder(&recorder).build_routed(config).unwrap();
    bus.send(&Order(1), origin()).await.unwrap();
    assert_eq!(names(&recorder), ["explicit"]);

    for failed in [1, 2, 3] {
        let recorder = Recorder::default();
        let mut config = self::config();
        config
            .transform::<Order, Other>("fallible", 1, move |m| {
                if m.0 == failed {
                    return Err(RoutingError::Projection);
                }
                if m.0 == -1 {
                    panic!("input-specific projection panic");
                }
                Ok(Other(m.0))
            })
            .unwrap();
        config
            .rule(
                "target",
                "Target publication",
                MessageSelector::exact::<Other>().unwrap(),
                vec![alias("projected")],
            )
            .unwrap();
        let bus = builder(&recorder).build_routed(config).unwrap();
        for id in [1, 2, 3, -1, 4] {
            assert_eq!(
                bus.send(&Order(id), origin()).await.is_ok(),
                id != failed && id != -1
            );
        }
        assert_eq!(names(&recorder).len(), 3);
        // Invalid typed source content is also scoped to the input.
        let malformed = Envelope::with_identity(Uuid::new_v4(), Utc::now(), &Order(5)).unwrap();
        let mut value = serde_json::to_value(&malformed).unwrap();
        value["payload"] = serde_json::json!({"wrong":true});
        let malformed =
            Envelope::from_slice(&serde_json::to_vec(&value).unwrap(), Default::default()).unwrap();
        assert!(
            bus.receive(
                &JsonIngress::new(Default::default()),
                &malformed.to_vec().unwrap(),
                origin(),
                Utc::now(),
                true
            )
            .await
            .is_err()
        );
        bus.send(&Order(6), origin()).await.unwrap();
        assert_eq!(names(&recorder).len(), 4);
    }
}

#[tokio::test]
async fn failing_destinations_do_not_skip_healthy_siblings_or_new_work() {
    for broken in 0..3 {
        let recorder = Recorder::default();
        let mut builder = builder(&recorder);
        let mut routes = vec!["explicit", "projected"];
        routes.insert(broken, "broken");
        for route in routes {
            builder.route::<Order>(route).unwrap();
        }
        let bus = builder.build_routed(config()).unwrap();
        for id in [1, 2] {
            assert!(bus.send(&Order(id), origin()).await.is_err());
        }
        assert_eq!(names(&recorder).len(), 6);
    }
}

#[tokio::test]
async fn malformed_and_unroutable_inputs_at_every_position_leave_current_and_new_work_healthy() {
    for failed in 0..3 {
        for failure in 0..3 {
            let recorder = Recorder::default();
            let mut config = self::config();
            config
                .transform::<Order, Other>("canonical", 1, |m| Ok(Other(m.0)))
                .unwrap();
            config
                .rule(
                    "target",
                    "Canonical target",
                    MessageSelector::exact::<Other>().unwrap(),
                    vec![alias("projected")],
                )
                .unwrap();
            let bus = builder(&recorder).build_routed(config).unwrap();
            for position in 0..3 {
                let root = Envelope::encode(&Order(position)).unwrap();
                let bytes = if position == failed {
                    if failure == 0 {
                        b"not-json".to_vec()
                    } else if failure == 1 {
                        Envelope::from_parts(
                            root.metadata(),
                            serde_json::json!({"wrong":"shape"}),
                            Default::default(),
                        )
                        .unwrap()
                        .to_vec()
                        .unwrap()
                    } else {
                        Envelope::encode(&Reply(position))
                            .unwrap()
                            .to_vec()
                            .unwrap()
                    }
                } else {
                    root.to_vec().unwrap()
                };
                assert_eq!(
                    bus.receive(
                        &JsonIngress::new(Default::default()),
                        &bytes,
                        origin(),
                        Utc::now(),
                        true
                    )
                    .await
                    .is_ok(),
                    position != failed
                );
            }
            bus.send(&Order(4), origin()).await.unwrap();
            let history = recorder.0.lock().unwrap();
            assert_eq!(history.len(), 3);
            let numbers: Vec<_> = history
                .iter()
                .map(|(_, e)| e.decode::<Other>().unwrap().0)
                .collect();
            assert!(!numbers.contains(&failed));
            assert_eq!(numbers.last(), Some(&4));
        }
    }
}

#[test]
fn startup_rejects_cycles_undeclared_unknown_conflicting_and_unbounded_sources() {
    let recorder = Recorder::default();
    let mut config = config();
    config
        .transform::<Order, Other>("a", 1, |m| Ok(Other(m.0)))
        .unwrap();
    config
        .transform::<Other, Order>("b", 1, |m| Ok(Order(m.0)))
        .unwrap();
    assert!(builder(&recorder).build_routed(config).is_err());
    let mut config = self::config();
    config
        .source(
            "unknown",
            "Even suppressed outputs must be valid",
            SourceOptions::ADDITIVE,
            |_: &MessageDeclaration| Ok(vec![alias("not-configured")]),
        )
        .unwrap();
    assert!(builder(&recorder).build_routed(config).is_err());
    let mut config = self::config();
    config
        .source(
            "large",
            "Bound each source",
            SourceOptions::ADDITIVE,
            |_: &MessageDeclaration| Ok(vec![alias("explicit"); 17]),
        )
        .unwrap();
    assert!(builder(&recorder).build_routed(config).is_err());
    let mut config = self::config();
    config
        .source(
            "panic",
            "Startup panic is an error",
            SourceOptions::ADDITIVE,
            |_: &MessageDeclaration| -> Result<Vec<EndpointAlias>, RoutingError> {
                panic!("startup callback");
            },
        )
        .unwrap();
    assert!(builder(&recorder).build_routed(config).is_err());
    let mut config = self::config();
    assert!(
        config
            .declare(MessageDeclaration::of::<Order>(MessageRole::Handled).unwrap())
            .is_err()
    );
    assert!(MessageSelector::module("app::::orders").is_err());
    assert!(config.local_route::<Reply>("local").is_err());
}

struct Rpc(Arc<AtomicUsize>);
impl RemoteInvoker for Rpc {
    fn request<'a>(
        &'a self,
        destination: &'a str,
        _: &'a MessageContext,
        _: &'a str,
    ) -> BoxFuture<'a, Result<Envelope, BusError>> {
        Box::pin(async move {
            assert_eq!(destination, "explicit");
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(Envelope::encode(&Reply(99))?)
        })
    }
}
#[tokio::test]
async fn local_family_and_exact_remote_invoke_are_not_publication_routing() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut family =
        RequestFamily::new(|m: Order, _| async move { Ok::<_, Infallible>(Reply(m.0)) });
    family.member::<Order>(|m| m).unwrap();
    let mut runtime = RuntimeBuilder::default();
    runtime.handle_family(family).unwrap();
    for local in [true, false] {
        let recorder = Recorder::default();
        let mut builder = if local {
            BusBuilder::new(runtime.build())
        } else {
            builder(&recorder)
        };
        if local {
            for name in ["explicit", "custom"] {
                builder.remote(name, recorder.clone()).unwrap();
            }
        }
        builder.route::<Order>("explicit").unwrap();
        builder.remote_invoker(Arc::new(Rpc(calls.clone())), true);
        let mut config = self::config();
        config
            .source(
                "publication-only",
                "Do not rewrite requests",
                SourceOptions::TERMINATING,
                |_: &MessageDeclaration| Ok(vec![alias("custom")]),
            )
            .unwrap();
        let bus = builder.build_routed(config).unwrap();
        assert_eq!(
            bus.invoke(Order(7), origin()).await.unwrap().0,
            if local { 7 } else { 99 }
        );
        assert_eq!(bus.explain::<Order>().unwrap().invocation, ["explicit"]);
        bus.publish(&Order(8), origin()).await.unwrap();
        assert_eq!(names(&recorder), ["custom"]);
        // RuntimeBuilder is consumed; use an empty runtime for the second pass.
        runtime = RuntimeBuilder::default();
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn direct_destination_uses_configured_alias_not_selectors() {
    let recorder = Recorder::default();
    let mut config = config();
    rule(&mut config, "explicit");
    let bus = builder(&recorder).build_routed(config).unwrap();
    bus.send_to("custom", &Order(1), origin()).await.unwrap();
    assert_eq!(names(&recorder), ["custom"]);
    assert!(
        bus.send_to("tcp://untrusted", &Order(2), origin())
            .await
            .is_err()
    );
}

#[derive(Serialize, Deserialize)]
struct Version<const V: u32>(i32);
impl<const V: u32> WireMessage for Version<V> {
    const NAME: &'static str = "routing.chain";
    const VERSION: u32 = V;
}

#[tokio::test]
async fn bounded_multi_hop_projection_keeps_ordered_path_and_target_body() {
    let recorder = Recorder::default();
    let mut config = RoutingConfig::default();
    config
        .declare(MessageDeclaration::of::<Version<1>>(MessageRole::Outgoing).unwrap())
        .unwrap();
    config
        .declare(MessageDeclaration::of::<Version<2>>(MessageRole::Outgoing).unwrap())
        .unwrap();
    config
        .declare(MessageDeclaration::of::<Version<3>>(MessageRole::PublishOnly).unwrap())
        .unwrap();
    config
        .transform::<Version<1>, Version<2>>("first", 1, |m| Ok(Version(m.0 + 1)))
        .unwrap();
    config
        .transform::<Version<2>, Version<3>>("second", 2, |m| Ok(Version(m.0 * 2)))
        .unwrap();
    config
        .rule(
            "target",
            "Final target",
            MessageSelector::exact::<Version<3>>().unwrap(),
            vec![alias("projected")],
        )
        .unwrap();
    let bus = builder(&recorder).build_routed(config).unwrap();
    bus.send(&Version::<1>(3), origin()).await.unwrap();
    assert_eq!(
        recorder.0.lock().unwrap()[0]
            .1
            .decode::<Version<3>>()
            .unwrap()
            .0,
        8
    );
    let explanation = bus.explain::<Version<1>>().unwrap();
    assert_eq!(explanation.routes[0].projections, ["first@1", "second@2"]);
    assert_eq!(explanation.sources["target"], "Final target");
}

#[test]
fn depth_effective_fanout_and_source_limits_are_enforced_independently() {
    let mut config = RoutingConfig::default();
    macro_rules! declarations { ($($v:literal),*) => { $(config.declare(MessageDeclaration::of::<Version<$v>>(MessageRole::Outgoing).unwrap()).unwrap();)* }; }
    declarations!(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17);
    macro_rules! transitions { ($(($from:literal,$to:literal)),*) => { $(config.transform::<Version<$from>,Version<$to>>(&format!("step-{}",$from),1,|m| Ok(Version(m.0))).unwrap();)* }; }
    transitions!(
        (1, 2),
        (2, 3),
        (3, 4),
        (4, 5),
        (5, 6),
        (6, 7),
        (7, 8),
        (8, 9),
        (9, 10),
        (10, 11),
        (11, 12),
        (12, 13),
        (13, 14),
        (14, 15),
        (15, 16),
        (16, 17)
    );
    assert!(
        BusBuilder::new(RuntimeBuilder::default().build())
            .build_routed(config)
            .is_err()
    );

    let recorder = Recorder::default();
    let mut builder = builder(&recorder);
    let mut config = self::config();
    let names: Vec<_> = (0..17).map(|i| format!("endpoint-{i}")).collect();
    for name in &names {
        builder.remote(name, recorder.clone()).unwrap();
    }
    let targets: Vec<_> = names[..16].iter().map(|name| alias(name)).collect();
    config
        .source(
            "sixteen",
            "Sixteen pass-through outputs",
            SourceOptions::PASS_THROUGH,
            move |_: &MessageDeclaration| Ok(targets.clone()),
        )
        .unwrap();
    config
        .source(
            "seventeenth",
            "One more distinct output",
            SourceOptions::PASS_THROUGH,
            |_: &MessageDeclaration| Ok(vec![alias("endpoint-16")]),
        )
        .unwrap();
    assert!(builder.build_routed(config).is_err());
    let mut config = RoutingConfig::default();
    for id in 0..32 {
        config
            .source(
                &format!("source-{id}"),
                "Bounded source",
                SourceOptions::ADDITIVE,
                |_: &MessageDeclaration| Ok(Vec::new()),
            )
            .unwrap();
    }
    assert!(
        config
            .source(
                "too-many",
                "Capacity failure",
                SourceOptions::ADDITIVE,
                |_: &MessageDeclaration| Ok(Vec::new())
            )
            .is_err()
    );
    assert!(
        RoutingConfig::default()
            .source(
                "explicit",
                "Reserved name",
                SourceOptions::ADDITIVE,
                |_: &MessageDeclaration| Ok(Vec::new())
            )
            .is_err()
    );
}
