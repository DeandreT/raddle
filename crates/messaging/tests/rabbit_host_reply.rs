//! Plain hosted invocation through an owned RabbitMQ reply queue.
#![cfg(feature = "rabbitmq-hosted-system")]
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use raddle::wire::WireMessage;
use raddle::{Request, RuntimeBuilder};
use raddle_host::{Host, RuntimeMode};
use raddle_messaging::{
    BusBuilder, BusError, InvokeError, RabbitReplyAddress, RabbitReplyRoute, RabbitReplySettings,
    RemoteResponder, TrustedOrigin,
};
use raddle_postgres::{RetryPolicy, Store};
use raddle_rabbitmq::{Connection, Queue, Receiver, Route, Topology};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::time::{sleep, timeout};
use uuid::Uuid;

#[cfg(feature = "rabbitmq-agent-control")]
#[path = "rabbit_host_reply/control.rs"]
mod control;
#[path = "rabbit_host_reply/stub_startup.rs"]
mod stub_startup;

const WAIT: Duration = Duration::from_secs(20);
const TENANT: &str = "rabbit-reply-test";

#[derive(Serialize, Deserialize)]
struct Query(u32);

impl Request for Query {
    type Reply = Answer;
    type Error = Refused;
}

impl WireMessage for Query {
    const NAME: &'static str = "fixture.rabbit-host-query";
    const VERSION: u32 = 1;
}

#[derive(Debug, Serialize, Deserialize)]
struct Answer(u32);

impl WireMessage for Answer {
    const NAME: &'static str = "fixture.rabbit-host-answer";
    const VERSION: u32 = 1;
}

#[derive(Debug, thiserror::Error)]
#[error("request refused")]
struct Refused;

fn origin(source: &str) -> TrustedOrigin {
    TrustedOrigin::authenticated(TENANT, source, None).unwrap()
}

fn route(alias: &str, queue: &str) -> Route {
    Route {
        alias: alias.into(),
        exchange: String::new(),
        routing_key: queue.into(),
    }
}

fn settings() -> RabbitReplySettings {
    RabbitReplySettings {
        origin: origin("peer"),
        capacity: 8,
    }
}

async fn queue_present(uri: &str, queue: &str) -> bool {
    let connection = lapin::Connection::connect(uri, lapin::ConnectionProperties::default())
        .await
        .unwrap();
    let channel = connection.create_channel().await.unwrap();
    let present = channel
        .queue_declare(
            queue.into(),
            lapin::options::QueueDeclareOptions {
                passive: true,
                ..Default::default()
            },
            Default::default(),
        )
        .await
        .is_ok();
    connection.close(200, "checked".into()).await.unwrap();
    present
}

async fn active(address: &RabbitReplyAddress) -> RabbitReplyRoute {
    timeout(WAIT, async {
        loop {
            if let Some(route) = address.active_route() {
                break route;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

async fn read_publication(observed: &mut Receiver, value: u32) {
    let mut delivery = observed.receive(WAIT).await.unwrap().unwrap();
    let envelope = delivery.decode().unwrap();
    assert_eq!(envelope.decode::<Query>().unwrap().0, value);
    assert!(!envelope.headers().contains_key("raddle-reply-to"));
    assert!(!envelope.headers().contains_key("raddle-request-token"));
    delivery.complete().await.unwrap();
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable loopback RabbitMQ and PostgreSQL"]
async fn plain_hosted_reply_uses_normal_invocation_and_preserves_independent_sends(pool: PgPool) {
    let uri = std::env::var("RADDLE_RABBITMQ_TEST_URI").unwrap();
    let independent = Connection::connect(&uri).await.unwrap();
    let prefix = format!("reply-{}", Uuid::new_v4().simple());
    let setup = independent.with_identifier_prefix(&prefix).unwrap();
    setup
        .declare_topology(
            &Topology::new(
                [],
                ["requests", "observation"].map(|name| Queue {
                    name: name.into(),
                    durable: true,
                }),
                [],
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let mut observed = setup.receiver("observation", 1).await.unwrap();
    let mut retired = Vec::new();
    for mode in [RuntimeMode::Solo, RuntimeMode::Balanced] {
        let connection = Connection::connect(&uri).await.unwrap();
        let mut caller_host = Host::with_mode(mode, WAIT).unwrap();
        let stop = caller_host.handle();
        let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
        bus.timeout(WAIT).unwrap();
        let address = bus
            .rabbitmq(
                &mut caller_host,
                "rabbit-replies",
                connection.with_identifier_prefix(&prefix).unwrap(),
                [route("peer", "requests")],
                Some(settings()),
            )
            .await
            .unwrap();
        bus.route::<Query>("peer").unwrap();
        let bus = bus.build();
        assert!(address.active_route().is_none());
        assert!(matches!(
            bus.invoke(Query(0), origin("caller")).await,
            Err(InvokeError::Bus(BusError::RemoteDisabled))
        ));
        let caller = tokio::spawn(caller_host.run());
        let returned = active(&address).await;
        assert_eq!(returned.queue, format!("{prefix}-{}", returned.alias));
        assert!(queue_present(&uri, &returned.queue).await);
        assert!(!retired.contains(&returned.queue));

        let mut runtime = RuntimeBuilder::default();
        runtime
            .handle(|query: Query| async move {
                match query.0 {
                    13 => Err(Refused),
                    value => Ok(Answer(value * 2)),
                }
            })
            .unwrap();
        let mut responder = RemoteResponder::new(
            independent
                .publisher([route(&returned.alias, &returned.queue)])
                .await
                .unwrap(),
            runtime.build(),
            [returned.alias.clone()],
        )
        .unwrap();
        responder.handle::<Query>().unwrap();
        let mut peer_host = Host::new(WAIT).unwrap();
        let peer_stop = peer_host.handle();
        responder
            .attach_rabbitmq(
                &mut peer_host,
                "rabbit-requests",
                setup.clone(),
                "requests".into(),
                origin("caller"),
            )
            .unwrap();
        let peer = tokio::spawn(peer_host.run());
        assert_eq!(bus.invoke(Query(21), origin("caller")).await.unwrap().0, 42);
        assert!(matches!(
            bus.invoke(Query(13), origin("caller")).await,
            Err(InvokeError::Bus(BusError::RemoteFailure))
        ));
        let other_tenant = TrustedOrigin::authenticated("other", "caller", None).unwrap();
        assert!(matches!(
            bus.invoke(Query(22), other_tenant).await,
            Err(InvokeError::Bus(BusError::RemoteDisabled))
        ));

        stop.shutdown();
        timeout(WAIT, caller).await.unwrap().unwrap().unwrap();
        assert!(address.active_route().is_none());
        assert!(!queue_present(&uri, &returned.queue).await);
        retired.push(returned.queue);
        assert!(queue_present(&uri, &format!("{prefix}-requests")).await);
        assert!(!peer.is_finished());
        peer_stop.shutdown();
        timeout(WAIT, peer).await.unwrap().unwrap().unwrap();
        connection.close().await.unwrap();
    }

    for (mode, replies) in [
        (RuntimeMode::Balanced, None),
        (RuntimeMode::Serverless, Some(settings())),
        (RuntimeMode::ServerlessWithOutbox, Some(settings())),
    ] {
        let mut host = Host::with_mode(mode, WAIT).unwrap();
        let stop = host.handle();
        let runtime = RuntimeBuilder::default().build();
        let mut bus = match mode {
            RuntimeMode::Serverless => BusBuilder::serverless(runtime),
            RuntimeMode::ServerlessWithOutbox => BusBuilder::serverless_with_outbox(
                runtime,
                &stop,
                Store::new(pool.clone()),
                RetryPolicy::default(),
            )
            .unwrap(),
            _ => BusBuilder::new(runtime),
        };
        let address = bus
            .rabbitmq(
                &mut host,
                "rabbit-replies",
                setup.clone(),
                [route("observe", "observation")],
                replies,
            )
            .await
            .unwrap();
        bus.route::<Query>("observe").unwrap();
        let bus = bus.build();
        let task = tokio::spawn(host.run());
        assert!(matches!(
            bus.invoke(Query(1), origin("caller")).await,
            Err(InvokeError::Bus(BusError::RemoteDisabled))
        ));
        bus.send_to("observe", &Query(2), origin("caller"))
            .await
            .unwrap();
        read_publication(&mut observed, 2).await;
        assert!(address.active_route().is_none());
        assert!(stop.snapshot().services.is_empty());
        stop.shutdown();
        timeout(WAIT, task).await.unwrap().unwrap().unwrap();
    }
    observed.close().await.unwrap();
    independent.close().await.unwrap();
}
