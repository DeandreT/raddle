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
    let rules = described["handlers"][0]["rules"].as_array().unwrap();
    let expected = serde_json::to_value(&plan).unwrap();
    assert_eq!(rules.len(), 3);
    for (rule, scope) in rules.iter().zip(["message", "endpoint", "global"]) {
        assert_eq!(rule["scope"], scope);
        assert_eq!(rule["plan"], expected);
    }
    assert_eq!(
        serde_json::to_value(bus.describe()).unwrap(),
        serde_json::to_value(description).unwrap()
    );
}
