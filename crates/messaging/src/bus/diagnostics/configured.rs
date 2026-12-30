use std::time::Duration;

use serde::Serialize;

use super::super::BusMode;
use super::{ContractIdentity, Endpoint, MessageBus};

/// Additional frozen settings for the configured application report.
/// Store entries describe bindings, not distinct physical databases.
#[derive(Serialize)]
pub struct BusConfiguration {
    mode: &'static str,
    stores: Vec<StoreBinding>,
    endpoints: Vec<EndpointSettings>,
    local_handler_budgets: Vec<HandlerBudget>,
}

#[derive(Serialize)]
struct StoreBinding {
    provider: &'static str,
    role: &'static str,
    endpoint: Option<String>,
}

#[derive(Serialize)]
struct EndpointSettings {
    alias: String,
    system: bool,
    convention_created: bool,
    admission_deadline: Option<Duration>,
}

#[derive(Serialize)]
struct HandlerBudget {
    endpoint: String,
    contract: ContractIdentity,
    timeout: Duration,
    source: &'static str,
}

impl MessageBus {
    /// Reads the settings retained after startup policies have run. The
    /// local execution budget is independent of the endpoint admission limit.
    pub fn describe_configuration(&self) -> BusConfiguration {
        let bus = &self.0;
        let mut stores = Vec::new();
        let mode = match &bus.mode {
            BusMode::Managed => "managed",
            BusMode::Mediator => "mediator",
            BusMode::Serverless => "serverless",
            BusMode::ServerlessWithOutbox { .. } => {
                stores.push(StoreBinding {
                    provider: "postgres",
                    role: "serverless_outbox",
                    endpoint: None,
                });
                "serverless_with_outbox"
            }
        };
        let mut endpoints = Vec::new();
        for (alias, endpoint) in &bus.endpoints {
            if matches!(endpoint, Endpoint::Durable(_)) {
                stores.push(StoreBinding {
                    provider: "postgres",
                    role: "durable_custody",
                    endpoint: Some(alias.clone()),
                });
            }
            let config = &bus.endpoint_configuration[alias];
            endpoints.push(EndpointSettings {
                alias: alias.clone(),
                system: config.system,
                convention_created: config.convention_created,
                admission_deadline: config.deadline.map(|deadline| deadline.0),
            });
        }
        let local_handler_budgets = bus
            .handlers
            .keys()
            .map(|binding| {
                let (endpoint, key) = binding;
                let (timeout, source) = if let Some(timeout) = bus.endpoint_timeouts.get(binding) {
                    (*timeout, "endpoint")
                } else if let Some(timeout) = bus.timeouts.get(key) {
                    (*timeout, "message")
                } else {
                    (bus.timeout, "default")
                };
                HandlerBudget {
                    endpoint: endpoint.clone(),
                    contract: key.into(),
                    timeout,
                    source,
                }
            })
            .collect();
        BusConfiguration {
            mode,
            stores,
            endpoints,
            local_handler_budgets,
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use raddle::RuntimeBuilder;
    use raddle::wire::WireMessage;
    use serde::{Deserialize, Serialize};

    use crate::endpoint_policy::{EndpointDeadline, EndpointSelection};
    use crate::{BusBuilder, LocalQueue, QueueMode, QueueSettings};

    #[derive(Serialize, Deserialize)]
    struct Notice<const VERSION: u32>;

    impl<const V: u32> WireMessage for Notice<V> {
        const NAME: &'static str = "sales.notice";
        const VERSION: u32 = V;
    }

    #[tokio::test]
    async fn frozen_admission_limits_and_local_budgets_are_independent() {
        let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
        let calls = Arc::new(AtomicUsize::new(0));
        for seconds in [4, 5] {
            let calls = Arc::clone(&calls);
            builder
                .endpoint_policy(EndpointSelection::All, move |_| {
                    calls.fetch_add(1, Ordering::Relaxed);
                    Some(EndpointDeadline::new(Duration::from_secs(seconds)).unwrap())
                })
                .unwrap();
        }
        for alias in ["system", "orders", "audit"] {
            let (queue, _runner) = LocalQueue::new(QueueSettings {
                mode: QueueMode::Inline,
                capacity: 1,
                parallelism: 1,
            })
            .unwrap();
            builder.local(alias, queue).unwrap();
            builder
                .handle::<Notice<1>, _, _>(alias, |_, _| async { panic!("offline handler") })
                .unwrap();
        }
        builder
            .handle::<Notice<2>, _, _>("audit", |_, _| async { panic!("offline handler") })
            .unwrap();
        builder.system_endpoint("system").unwrap();
        builder
            .endpoint_deadline(
                "orders",
                EndpointDeadline::new(Duration::from_secs(6)).unwrap(),
            )
            .unwrap();
        builder.timeout(Duration::from_secs(30)).unwrap();
        builder
            .message_timeout::<Notice<1>>(Duration::from_secs(20))
            .unwrap();
        builder
            .endpoint_timeout::<Notice<1>>("orders", Duration::from_secs(10))
            .unwrap();
        let bus = builder.build();
        let frozen = calls.load(Ordering::Relaxed);
        assert_eq!(frozen, 4);
        let view = bus.describe_configuration();
        let [audit, orders, system] = view.endpoints.as_slice() else {
            panic!("unexpected endpoints");
        };
        assert_eq!(audit.admission_deadline, Some(Duration::from_secs(5)));
        assert_eq!(orders.admission_deadline, Some(Duration::from_secs(6)));
        assert!(system.system && system.admission_deadline.is_none());
        let budgets: Vec<_> = view
            .local_handler_budgets
            .iter()
            .map(|budget| {
                (
                    budget.endpoint.as_str(),
                    budget.contract.version,
                    budget.timeout.as_secs(),
                    budget.source,
                )
            })
            .collect();
        assert_eq!(
            budgets,
            [
                ("audit", 1, 20, "message"),
                ("audit", 2, 30, "default"),
                ("orders", 1, 10, "endpoint"),
                ("system", 1, 20, "message"),
            ]
        );
        assert_eq!(
            serde_json::to_value(view).unwrap(),
            serde_json::to_value(bus.describe_configuration()).unwrap()
        );
        assert_eq!(calls.load(Ordering::Relaxed), frozen);
    }
}
