//! Opt-in Standard queues on two independent disposable loopback endpoints.
#![allow(clippy::unwrap_used)]

use std::sync::{Arc, Mutex};

use aws_sdk_sqs::Client;
use aws_sdk_sqs::config::interceptors::BeforeTransmitInterceptorContextRef;
use aws_sdk_sqs::config::{ConfigBag, Credentials, Intercept, Region, RuntimeComponents};
use aws_sdk_sqs::types::QueueAttributeName;
use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle_messaging::{
    BusBuilder, BusError, LocalQueue, MessageBus, MessageContext, QueueMode, QueueSettings,
    TrustedOrigin,
};
use raddle_sqs::{
    Delivery, Error, QueueDefinition, QueueName, ReceiveSettings, Receiver, Redrive,
    StandardBinding, StandardPublisher, TenantSelection, Timing, Topology, UnmatchedTenant,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Clone, Debug, Default)]
struct Traffic(Arc<Mutex<Vec<String>>>);

impl Intercept for Traffic {
    fn name(&self) -> &'static str {
        "StandardTraffic"
    }

    fn read_before_transmit(
        &self,
        ctx: &BeforeTransmitInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let action = ctx.request().headers().get("x-amz-target").unwrap();
        self.0.lock().unwrap().push(action.to_owned());
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct Reading(u32);

impl WireMessage for Reading {
    const NAME: &'static str = "test.standard.reading";
    const VERSION: u32 = 1;
}

struct Side {
    binding: StandardBinding,
    source: Receiver,
    dead: Receiver,
    traffic: Traffic,
}

impl Side {
    async fn new(root: &str, tenant: &str, client_name: &str, nonce: &str) -> Self {
        let url = url::Url::parse(root).unwrap();
        assert_eq!(url.scheme(), "http");
        assert_eq!(url.host_str(), Some("127.0.0.1"));
        assert!(url.port().is_some());
        assert_eq!(url.path(), "/");
        let traffic = Traffic::default();
        let client = Client::from_conf(
            aws_sdk_sqs::Config::builder()
                .behavior_version_latest()
                .region(Region::new("us-east-1"))
                .credentials_provider(Credentials::new("ignore", "ignore", None, None, "floci"))
                .endpoint_url(root)
                .interceptor(traffic.clone())
                .build(),
        );
        let timing = Timing::default();
        let topology = Topology::new(client.clone(), timing);
        let dlq = topology
            .declare(QueueDefinition::new(
                QueueName::new(format!("dead-{nonce}")).unwrap(),
            ))
            .await
            .unwrap();
        let key = QueueAttributeName::QueueArn;
        let attrs = topology.attributes(&dlq, vec![key.clone()]).await.unwrap();
        let name = QueueName::new(format!("source-{nonce}")).unwrap();
        let mut definition = QueueDefinition::new(name.clone());
        definition.redrive = Some(Redrive {
            target_arn: attrs[&key].clone(),
            max_receives: 2,
        });
        topology.declare(definition).await.unwrap();
        let binding = StandardBinding::resolve(tenant, client_name, client.clone(), &name, timing)
            .await
            .unwrap();
        let settings = ReceiveSettings {
            wait_seconds: 0,
            batch_size: 1,
            visibility_seconds: 90,
            ..Default::default()
        };
        let source = binding.receiver(settings.clone()).unwrap();
        let dead = Receiver::new(client, dlq, settings).unwrap();
        Self {
            binding,
            source,
            dead,
            traffic,
        }
    }

    fn calls(&self) -> usize {
        self.traffic.0.lock().unwrap().len()
    }

    async fn handle(&self, consumer: &MessageBus, delivery: &Delivery) {
        let ingress = consumer
            .receiving_endpoint(
                "inbox",
                origin(self.binding.tenant(), self.binding.client_name()),
            )
            .unwrap();
        ingress.require_inline_handler::<Reading>().unwrap();
        ingress
            .dispatch(delivery.envelope().unwrap().clone())
            .await
            .unwrap();
    }

    fn sends(&self) -> usize {
        let calls = self.traffic.0.lock().unwrap();
        assert!(!calls.iter().any(|a| a.ends_with(".SendMessageBatch")));
        calls.iter().filter(|a| a.ends_with(".SendMessage")).count()
    }
}

fn origin(tenant: &str, source: &str) -> TrustedOrigin {
    TrustedOrigin::authenticated(tenant, source, None).unwrap()
}

// Observe retries above the SDK as well as actual request attempts below it.
type Attempts = Arc<Mutex<Vec<&'static str>>>;

struct Counted(StandardPublisher, Attempts);

impl Transport for Counted {
    fn preflight_publish(&self, alias: &str, tenant: Option<&str>) -> Result<(), TransportError> {
        self.1.lock().unwrap().push("preflight");
        self.0.preflight_publish(alias, tenant)
    }

    fn preflight_dispatch(&self, alias: &str, envelope: &Envelope) -> Result<(), TransportError> {
        self.0.preflight_dispatch(alias, envelope)
    }

    async fn publish(&self, alias: &str, envelope: &Envelope) -> Result<(), TransportError> {
        self.1.lock().unwrap().push("unscoped");
        self.0.publish(alias, envelope).await
    }

    async fn publish_scoped(
        &self,
        alias: &str,
        tenant: Option<&str>,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        self.1.lock().unwrap().push("scoped");
        self.0.publish_scoped(alias, tenant, envelope).await
    }
}

fn bus(publisher: impl Transport + 'static) -> MessageBus {
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.remote("readings", publisher).unwrap();
    builder.route::<Reading>("readings").unwrap();
    builder.build()
}

async fn take(receiver: &mut Receiver, id: Uuid) -> Delivery {
    let mut deliveries = receiver.receive().await.unwrap();
    assert_eq!(deliveries.len(), 1);
    let delivery = deliveries.remove(0);
    assert_eq!(delivery.envelope().unwrap().id(), id);
    delivery
}

#[tokio::test]
#[ignore = "requires two independent disposable Floci endpoints"]
async fn trusted_standard_routes_keep_originals_effects_and_redrive_on_their_own_clients() {
    let a = std::env::var("RADDLE_FLOCI_ENDPOINT").unwrap();
    let b = std::env::var("RADDLE_FLOCI_SECOND_ENDPOINT").unwrap();
    assert_ne!(
        url::Url::parse(&a).unwrap().port(),
        url::Url::parse(&b).unwrap().port()
    );
    let nonce = Uuid::new_v4().simple().to_string();
    let mut left = Side::new(&a, "a", "left", &nonce).await;
    let mut right = Side::new(&b, "b", "right", &nonce).await;
    let bindings = [left.binding.clone(), right.binding.clone()];
    let publisher = |policy| StandardPublisher::new("readings", bindings.clone(), policy);
    let required = publisher(UnmatchedTenant::Required).unwrap();
    let ignore = publisher(UnmatchedTenant::Ignore).unwrap();
    let fallback = publisher(UnmatchedTenant::Default("b".into())).unwrap();
    let rejected = TransportError::Rejected;
    let ignored = TransportError::Unroutable;
    let before = [left.calls(), right.calls()];
    assert!(matches!(
        publisher(UnmatchedTenant::Default("absent".into())),
        Err(Error::Configuration)
    ));
    assert!(matches!(
        StandardPublisher::new(
            "readings",
            [bindings[0].clone(), bindings[0].clone()],
            UnmatchedTenant::Ignore
        ),
        Err(Error::Configuration)
    ));
    let probe = Envelope::encode(&Reading(0)).unwrap();
    for selector in [None, Some(""), Some("unknown")] {
        assert!(matches!(
            ignore.select("readings", selector),
            Ok(TenantSelection::Ignored)
        ));
        for (route, error) in [(&required, rejected), (&ignore, ignored)] {
            assert_eq!(route.preflight_publish("readings", selector), Err(error));
            assert_eq!(
                route.publish_scoped("readings", selector, &probe).await,
                Err(error)
            );
        }
    }
    for route in [&required, &ignore, &fallback] {
        assert!(matches!(
            route.select("readings", Some("a")),
            Ok(TenantSelection::Bound(binding)) if binding.client_name() == "left"
        ));
        assert_eq!(
            route.preflight_publish("wrong", Some("unknown")),
            Err(rejected)
        );
        assert_eq!(
            route.publish_scoped("wrong", Some("unknown"), &probe).await,
            Err(rejected)
        );
        for key in [
            "raddle-reply-to",
            "raddle-request-token",
            "raddle-reply-mode",
        ] {
            let rpc = probe.clone().with_header(key.into(), "rpc".into()).unwrap();
            assert_eq!(route.preflight_dispatch("readings", &rpc), Err(rejected));
            assert_eq!(
                route.publish_scoped("readings", Some("a"), &rpc).await,
                Err(rejected)
            );
        }
    }
    let attempts = Attempts::default();
    let strict = bus(Counted(required, attempts.clone()));
    let skip = bus(Counted(ignore, attempts.clone()));
    for (app, error) in [(&strict, rejected), (&skip, ignored)] {
        let result = app.send(&Reading(0), origin("unknown", "caller")).await;
        assert!(matches!(result, Err(BusError::Transport(actual)) if actual == error));
        assert_eq!(
            attempts.lock().unwrap().drain(..).collect::<Vec<_>>(),
            ["preflight"]
        );
    }
    assert_eq!([left.calls(), right.calls()], before);
    let effects = Arc::new(Mutex::new(Vec::new()));
    let observed = effects.clone();
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    let (queue, _runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap();
    builder.local("inbox", queue).unwrap();
    builder
        .handle("inbox", move |Reading(n), ctx| {
            observed.lock().unwrap().push((
                n,
                ctx.envelope().id(),
                ctx.origin().tenant().to_owned(),
                ctx.origin().source().to_owned(),
            ));
            async { Ok(()) }
        })
        .unwrap();
    let consumer = builder.build();
    let mut expected = Vec::new();
    let mut held = None;
    // Switch back twice on the same route that just ignored an unknown tenant.
    for (n, tenant, spoof) in [(1, "a", "b"), (2, "b", "a"), (3, "a", "b"), (4, "b", "a")] {
        let envelope = Envelope::encode(&Reading(n))
            .unwrap()
            .with_header("tenant-id".into(), spoof.into())
            .unwrap();
        let id = envelope.id();
        skip.dispatch(
            MessageContext::new(origin(tenant, "caller"), envelope, Utc::now()),
            true,
        )
        .await
        .unwrap();
        let (side, source) = if tenant == "a" {
            (&mut left, "left")
        } else {
            (&mut right, "right")
        };
        let mut d = take(&mut side.source, id).await;
        assert_eq!(d.receive_count(), Some(1));
        assert_eq!(d.envelope().unwrap().headers()["tenant-id"], spoof);
        assert_eq!(d.envelope().unwrap().decode::<Reading>().unwrap().0, n);
        if n == 1 {
            held = Some((id, d));
            continue;
        }
        side.handle(&consumer, &d).await;
        expected.push((n, id, tenant.to_owned(), source.to_owned()));
        assert_eq!(*effects.lock().unwrap(), expected);
        side.source.complete(&mut d).await.unwrap();
    }
    assert_eq!(*effects.lock().unwrap(), expected);
    assert_eq!([left.sends(), right.sends()], [2, 2]);
    let (id, mut first) = held.unwrap();
    let native = first.message_id().unwrap().to_owned();
    left.source.retry_after(&mut first, 0).await.unwrap();
    let mut retry = take(&mut left.source, id).await;
    assert_eq!(retry.message_id(), Some(native.as_str()));
    assert_eq!(retry.receive_count(), Some(2));
    left.source.retry_after(&mut retry, 0).await.unwrap();
    assert!(left.source.receive().await.unwrap().is_empty());
    let mut dead = take(&mut left.dead, id).await;
    assert_eq!(dead.envelope().unwrap().decode::<Reading>().unwrap().0, 1);
    left.dead.complete(&mut dead).await.unwrap();
    assert!(right.dead.receive().await.unwrap().is_empty());
    assert_eq!([left.sends(), right.sends()], [2, 2]);

    assert_eq!(*attempts.lock().unwrap(), ["preflight", "scoped"].repeat(4));
    let default_bus = bus(fallback.clone());
    for selector in [None, Some(""), Some("unknown")] {
        let msg = Envelope::encode(&Reading(5)).unwrap();
        let id = msg.id();
        fallback.preflight_publish("readings", selector).unwrap();
        if let Some("unknown") = selector {
            default_bus
                .dispatch(
                    MessageContext::new(origin("unknown", "caller"), msg, Utc::now()),
                    true,
                )
                .await
                .unwrap();
        } else {
            fallback
                .publish_scoped("readings", selector, &msg)
                .await
                .unwrap();
        }
        let mut d = take(&mut right.source, id).await;
        right.handle(&consumer, &d).await;
        expected.push((5, id, "b".to_owned(), "right".to_owned()));
        assert_eq!(*effects.lock().unwrap(), expected);
        right.source.complete(&mut d).await.unwrap();
    }
    for side in [&mut left, &mut right] {
        assert!(side.source.receive().await.unwrap().is_empty());
        assert!(side.dead.receive().await.unwrap().is_empty());
    }
    assert_eq!([left.sends(), right.sends()], [2, 5]);
    assert_eq!(*effects.lock().unwrap(), expected);
}
