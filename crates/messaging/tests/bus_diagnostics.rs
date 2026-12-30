//! The frozen bus can be inspected without executing its policies or routes.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use raddle::RuntimeBuilder;
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle_messaging::{BusBuilder, EndpointPolicies, PolicyQueueBuilder};
use raddle_policies::{
    Action, ErrorFilter, Jitter, Plan, PolicySet, ReplaySafety, Rule, Step, Tail,
};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct Inspectable;

#[tokio::test]
async fn outbox_and_custody_are_separate_roles_even_on_one_pool() {
    use raddle_host::{Host, RuntimeMode};
    use raddle_postgres::{RetryPolicy, Store};
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

    let host = Host::with_mode(RuntimeMode::ServerlessWithOutbox, Duration::from_secs(1)).unwrap();
    let pool = PgPoolOptions::new().connect_lazy_with(PgConnectOptions::new());
    pool.close().await;
    let mut builder = BusBuilder::serverless_with_outbox(
        RuntimeBuilder::default().build(),
        &host.handle(),
        Store::new(pool),
        RetryPolicy::default(),
    )
    .unwrap();
    builder.serverless_local("orders").unwrap();
    let report = serde_json::to_value(builder.build().describe_configuration()).unwrap();
    assert_eq!(report["mode"], "serverless_with_outbox");
    assert_eq!(
        report["stores"],
        serde_json::json!([
            {"provider": "postgres", "role": "serverless_outbox", "endpoint": null},
            {"provider": "postgres", "role": "durable_custody", "endpoint": "orders"}
        ])
    );
}

impl WireMessage for Inspectable {
    const NAME: &'static str = "diagnostics.inspectable";
    const VERSION: u32 = 1;
}

struct NoNetwork;

impl Transport for NoNetwork {
    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        panic!("describing a route must not publish");
    }
}

#[tokio::test]
async fn describe_reports_frozen_routes_and_declarative_plans_without_executing_them() {
    let plan = Plan::new(
        vec![Step::new(Action::Schedule(Duration::from_secs(3)))],
        Tail::Terminal(Action::DeadLetter),
        Jitter::None,
    )
    .unwrap();
    let rule = || Rule {
        filter: ErrorFilter::predicate(|_| {
            panic!("describing a plan must not evaluate its filter")
        }),
        plan: plan.clone(),
    };
    let mut policies = PolicySet::default();
    policies.global(rule());
    policies.endpoint("orders", rule());
    policies.message(Inspectable::NAME, rule());
    policies.terminal(rule().filter);
    policies.terminal_for_message(Inspectable::NAME, rule().filter);
    policies.terminal_for_message("other", rule().filter);
    let mut queue = PolicyQueueBuilder::new(
        "orders",
        4,
        Duration::from_secs(2),
        EndpointPolicies::new(policies),
    )
    .unwrap();
    queue
        .handle::<Inspectable, std::io::Error, _, _>(
            |_, _| async { panic!("describing a handler must not run it") },
            ReplaySafety::Idempotent,
        )
        .unwrap();
    let (queue, _runner) = queue.build().unwrap();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.policy_queue(queue).unwrap();
    builder.remote("audit", NoNetwork).unwrap();
    builder.route::<Inspectable>("orders").unwrap();
    builder.route::<Inspectable>("audit").unwrap();
    let bus = builder.build();

    let description = bus.describe();
    let contract = description.lookup("inspectable@1").unwrap();
    assert_eq!(contract.handlers, ["orders"]);
    let mut endpoints: Vec<_> = contract
        .routes
        .iter()
        .map(|route| route.endpoint.as_str())
        .collect();
    endpoints.sort_unstable();
    assert_eq!(endpoints, ["audit", "orders"]);
    let [audit, orders] = description.endpoints.as_slice() else {
        panic!("unexpected endpoint inventory");
    };
    assert_eq!((audit.alias.as_str(), audit.mode), ("audit", "remote"));
    assert!(audit.policy.is_none());
    assert_eq!(
        (orders.alias.as_str(), orders.mode),
        ("orders", "volatile_policy")
    );
    let described = serde_json::to_value(orders.policy.as_ref().unwrap()).unwrap();
    assert_eq!(
        described["handlers"][0]["terminal_filters"],
        serde_json::json!(["message", "global"])
    );
    let rules = described["handlers"][0]["rules"].as_array().unwrap();
    let expected = serde_json::to_value(&plan).unwrap();
    assert_eq!(rules.len(), 3);
    for (rule, scope) in rules.iter().zip(["message", "endpoint", "global"]) {
        assert_eq!(rule["scope"], scope);
        assert_eq!(rule["plan"], expected);
    }
    assert_eq!(
        serde_json::to_value(bus.describe()).unwrap(),
        serde_json::to_value(&description).unwrap()
    );
    let report = description.explain_handlers("orders").unwrap();
    let selected = &report.matches[0];
    assert_eq!(selected.handlers[0].identity, &contract.identity);
    assert_eq!(serde_json::to_value(selected.policy).unwrap(), described);
    let sender = description.explain_handlers("audit").unwrap();
    assert!(sender.matches[0].handlers.is_empty());
}

#[tokio::test]
async fn handler_aliases_choose_one_tier_and_keep_every_matching_registration() {
    use raddle_messaging::diagnostics::{HandlerEvidence, HandlerLookupError, HandlerMatch};
    use raddle_messaging::{LocalQueue, QueueMode, QueueSettings};

    #[derive(Serialize, Deserialize)]
    struct Revised;
    impl WireMessage for Revised {
        const NAME: &'static str = Inspectable::NAME;
        const VERSION: u32 = 2;
    }

    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    for alias in ["west.orders", "orders-copy", "east.orders", "east"] {
        let (queue, _runner) = LocalQueue::new(QueueSettings {
            mode: QueueMode::Inline,
            capacity: 1,
            parallelism: 1,
        })
        .unwrap();
        builder.local(alias, queue).unwrap();
        builder
            .handle::<Revised, _, _>(alias, |_, _| async { panic!("offline revision") })
            .unwrap();
        builder
            .handle::<Inspectable, _, _>(alias, |_, _| async { panic!("offline handler") })
            .unwrap();
    }
    builder.remote("external.east", NoNetwork).unwrap();
    builder.remote("orders-sender", NoNetwork).unwrap();
    let bus = builder.build();
    let snapshot = bus.describe();
    let exact = snapshot.explain_handlers("east").unwrap();
    assert_eq!(exact.match_kind, HandlerMatch::Exact);
    assert_eq!(exact.matches.len(), 1);
    assert_eq!(exact.matches[0].alias, "east");
    let short = snapshot.explain_handlers("orders").unwrap();
    assert_eq!(short.match_kind, HandlerMatch::Short);
    assert_eq!(short.matches.len(), 2);
    for (endpoint, alias) in short.matches.iter().zip(["east.orders", "west.orders"]) {
        assert_eq!(endpoint.alias, alias);
        assert_eq!(endpoint.evidence, HandlerEvidence::Registered);
        let versions: Vec<_> = endpoint
            .handlers
            .iter()
            .map(|handler| handler.identity.version)
            .collect();
        assert_eq!(versions, [1, 2]);
    }
    let partial = snapshot.explain_handlers("order").unwrap();
    assert_eq!(partial.match_kind, HandlerMatch::Contains);
    let aliases: Vec<_> = partial.matches.iter().map(|item| item.alias).collect();
    assert_eq!(
        aliases,
        ["east.orders", "orders-copy", "orders-sender", "west.orders"]
    );
    assert_eq!(partial.matches[2].evidence, HandlerEvidence::EndpointOnly);
    assert_eq!(
        serde_json::to_vec(&partial).unwrap(),
        serde_json::to_vec(&bus.describe().explain_handlers("order").unwrap()).unwrap()
    );
    assert!(matches!(
        snapshot.explain_handlers(Inspectable::NAME),
        Err(HandlerLookupError::Unknown)
    ));
    assert!(
        matches!(snapshot.lookup("inspectable"), Err(raddle_messaging::diagnostics::ContractLookupError::Ambiguous(entries)) if entries.len() == 2)
    );
    assert_eq!(
        snapshot.lookup("inspectable@2").unwrap().identity.version,
        2
    );
}
