//! One unpinned hosted subscription receiver advances through broker grants.

#[path = "support/pinned_sessions.rs"]
#[allow(dead_code)] // This binary reuses the fixture messages and broker observations.
mod pinned_sessions;

use std::net::SocketAddr;
use std::time::Duration;

use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::transport::Transport;
use raddle_host::{Host, RestartPolicy, ServiceFailure, ServiceState};
use raddle_messaging::{
    BusBuilder, LocalQueue, MessageContext, QueueError, QueueMode, QueueSettings, TrustedOrigin,
};
use raddle_servicebus::{Connection, NextSessionSubscription};
use tokio::sync::mpsc;
use tracing_subscriber::layer::SubscriberExt;

use pinned_sessions::{
    BLUE, BrokerEvents, Event, Order, RED, SUBSCRIPTION, TOPIC, TestResult, WAIT, event, message,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires independent Switchyard with an empty session-required fulfillment subscription"]
async fn host_accepts_and_settles_two_broker_selected_sessions() -> TestResult {
    let amqp: SocketAddr = std::env::var("RADDLE_SESSION_FIXTURE_AMQP")?.parse()?;
    if !amqp.ip().is_loopback() {
        return Err("fixture AMQP address must be loopback".into());
    }
    let connection = std::fs::read_to_string(
        std::env::var_os("RADDLE_SESSION_FIXTURE_CONNECTION_FILE")
            .ok_or("missing connection file")?,
    )?;
    let sender = Connection::emulator(connection.trim(), amqp).await?;
    let listener = Connection::emulator(connection.trim(), amqp).await?;
    let publisher = sender.publisher([("orders".into(), TOPIC.into())]).await?;
    let red = message(1, RED)?;
    let blue = message(2, BLUE)?;

    let (events_tx, mut events) = mpsc::unbounded_channel();
    tracing::subscriber::set_global_default(
        tracing_subscriber::registry()
            .with(BrokerEvents(events_tx.clone(), |_: &str, _: &str, _| {})),
    )?;
    let origin = TrustedOrigin::authenticated("fulfillment-tenant", "orders", None)?;
    let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
    let (queue, _) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })?;
    bus.local("orders", queue)?;
    bus.route::<Order>("orders")?;
    bus.handle::<Order, _, _>("orders", move |order, context| {
        let events = events_tx.clone();
        async move {
            assert_eq!(context.origin().tenant(), "fulfillment-tenant");
            assert_eq!(context.origin().source(), "orders");
            assert_eq!(
                context.header::<String>("tenant").as_deref(),
                Ok("wire-tenant")
            );
            assert_eq!(
                context.header::<String>("destination").as_deref(),
                Ok("wire-route")
            );
            let session = match order.0 {
                1 => RED.session,
                2 => BLUE.session,
                _ => return Err(QueueError::Handler),
            };
            assert_eq!(
                context.header::<String>("session-id").as_deref(),
                Ok(session)
            );
            events
                .send(Event::Effect(session, context.envelope().id(), order.0))
                .map_err(|_| QueueError::Handler)
        }
    })?;
    let bus = bus.build();
    let mut host = Host::new(WAIT)?;
    NextSessionSubscription {
        topic: TOPIC.into(),
        subscription: SUBSCRIPTION.into(),
        session_idle_timeout: Duration::from_millis(500),
        operation_timeout: Duration::from_secs(3),
    }
    .attach(
        &mut host,
        "orders",
        RestartPolicy::NEVER,
        listener.clone(),
        move |envelope| {
            let (bus, origin) = (bus.clone(), origin.clone());
            async move {
                bus.dispatch(MessageContext::new(origin, envelope, Utc::now()), true)
                    .await
                    .map_err(|error| {
                        eprintln!("registered dispatch failed: {error}");
                        ServiceFailure::Permanent
                    })
            }
        },
    )?;
    let handle = host.handle();
    let task = tokio::spawn(host.run());
    let observed: TestResult = async {
        assert_eq!(event(&mut events).await?, Event::Unavailable);
        println!("empty_accept_observed_before_publication=true");
        publisher.publish("orders", &red).await?;
        publisher.publish("orders", &blue).await?;
        let mut granted = Vec::new();
        for _ in 0..2 {
            let next = tokio::time::timeout(WAIT, async {
                loop {
                    let next = events.recv().await.ok_or("listener events closed")?;
                    if next != Event::Unavailable {
                        return Ok::<_, &str>(next);
                    }
                }
            }).await??;
            let Event::Grant(session) = next else {
                return Err(format!("expected a broker grant, got {next:?}").into());
            };
            assert!(!granted.contains(&session));
            granted.push(session);
            let (id, number) = match session {
                "red" => (red.id(), 1),
                "blue" => (blue.id(), 2),
                _ => return Err("unexpected session granted".into()),
            };
            assert_eq!(event(&mut events).await?, Event::Effect(session, id, number));
            assert_eq!(event(&mut events).await?, Event::Settled(session, id));
            assert_eq!(event(&mut events).await?, Event::Released(session));
            println!("broker_grant={session}; handled_original={id}; broker_settled=true; idle_link_closed=true");
        }
        assert_eq!(event(&mut events).await?, Event::Unavailable);
        assert_eq!(handle.snapshot().services[0].attempt, 1);
        println!("empty_accept_observed_after_idle_release=true; configured_idle_ms=500");
        Ok(())
    }.await;
    handle.shutdown();
    let stopped = tokio::time::timeout(WAIT + Duration::from_secs(1), task).await?;
    observed?;
    stopped??;
    assert_eq!(handle.snapshot().services[0].state, ServiceState::Stopped);
    listener.close().await?;
    publisher.close().await?;
    sender.close().await?;
    println!(
        "registered_services=1; configured_session_ids=0; tenant=fulfillment-tenant; same_host_attempt=true; host_joined=true; all_links_closed=true"
    );
    Ok(())
}
