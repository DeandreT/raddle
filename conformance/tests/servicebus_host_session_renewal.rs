//! A registered handler crosses the original broker grant's deadline in real time.

#[path = "support/pinned_sessions.rs"]
mod pinned_sessions;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use raddle::transport::Transport;
use raddle_host::{Host, RestartPolicy, ServiceFailure, ServiceState};
use raddle_messaging::{MessageContext, TrustedOrigin};
use raddle_servicebus::{Connection, PinnedSubscription, Source};
use tokio::sync::{Notify, mpsc};
use tracing_subscriber::layer::SubscriberExt;

use pinned_sessions::{
    BrokerEvents, Event, RED, SUBSCRIPTION, TOPIC, TestResult, WAIT, event, message,
};

#[derive(Debug, PartialEq, Eq)]
enum Lease {
    Grant(i64),
    Renewed { deadline: i64, observed_at: i64 },
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires independent Switchyard with a session-required, short-lease fulfillment subscription"]
async fn host_renews_session_while_registered_handler_holds_original_delivery() -> TestResult {
    let amqp: SocketAddr = std::env::var("RADDLE_SESSION_FIXTURE_AMQP")?.parse()?;
    if !amqp.ip().is_loopback() {
        return Err("fixture AMQP address must be loopback".into());
    }
    let connection = std::fs::read_to_string(
        std::env::var_os("RADDLE_SESSION_FIXTURE_CONNECTION_FILE")
            .ok_or("missing connection file")?,
    )?;
    let sender = Connection::emulator(connection.trim(), amqp).await?;
    let listeners = Connection::emulator(connection.trim(), amqp).await?;
    let publisher = sender.publisher([("orders".into(), TOPIC.into())]).await?;
    let first = message(1, RED)?;
    let follower = message(2, RED)?;
    publisher.publish("orders", &first).await?;
    publisher.publish("orders", &follower).await?;

    let (tx, mut events) = mpsc::unbounded_channel();
    let (lease_tx, mut leases) = mpsc::unbounded_channel();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(BrokerEvents(
        tx.clone(),
        move |name: &str, session: &str, deadline| {
            if session == RED.session {
                let observed = match name {
                    "pinned_session_granted" => Lease::Grant(deadline),
                    "pinned_session_renewed" => Lease::Renewed {
                        deadline,
                        observed_at: Utc::now().timestamp_millis(),
                    },
                    _ => return,
                };
                let _ = lease_tx.send(observed);
            }
        },
    )))?;
    let release = Arc::new(Notify::new());
    let bus = RED.bus(tx, release.clone())?;
    let origin = TrustedOrigin::authenticated(RED.tenant, RED.endpoint, None)?;
    let mut host = Host::new(WAIT)?;
    PinnedSubscription {
        topic: TOPIC.into(),
        subscription: SUBSCRIPTION.into(),
        session_id: RED.session.into(),
        operation_timeout: Duration::from_secs(3),
    }
    .attach_with_session_renewal(
        &mut host,
        RED.endpoint,
        RestartPolicy::NEVER,
        listeners.clone(),
        Duration::from_secs(25),
        move |envelope| {
            let (bus, origin) = (bus.clone(), origin.clone());
            async move {
                bus.dispatch(MessageContext::new(origin, envelope, Utc::now()), true)
                    .await
                    .map_err(|error| {
                        eprintln!("configured inline dispatch failed: {error}");
                        ServiceFailure::Permanent
                    })
            }
        },
    )?;
    let handle = host.handle();
    let task = tokio::spawn(host.run());
    let observed: TestResult<i64> = async {
        assert_eq!(event(&mut events).await?, Event::Grant(RED.session));
        let Some(Lease::Grant(original)) = leases.recv().await else {
            return Err("missing original broker deadline".into());
        };
        let original_remaining = original - Utc::now().timestamp_millis();
        assert!((1..=10_000).contains(&original_remaining));
        assert_eq!(
            event(&mut events).await?,
            Event::Started(RED.session, first.id(), 1)
        );
        let handler_active = Utc::now().timestamp_millis();
        let Some(Lease::Renewed {
            deadline: renewed,
            observed_at: renewed_at,
        }) = tokio::time::timeout(WAIT, leases.recv()).await?
        else {
            return Err("missing broker-confirmed renewal".into());
        };
        assert!(handler_active < renewed_at && renewed_at < original);
        assert!(renewed > original + 500);
        assert!(
            events.try_recv().is_err(),
            "handler or follower advanced before release"
        );

        let release_at = original + 300;
        let wait = u64::try_from((release_at - Utc::now().timestamp_millis()).max(0))?;
        tokio::time::sleep(Duration::from_millis(wait)).await;
        let released = Utc::now().timestamp_millis();
        assert!(released > original && released < renewed);
        assert!(
            events.try_recv().is_err(),
            "follower started while first delivery was held"
        );
        release.notify_one();
        for expected in [
            Event::Effect(RED.session, first.id(), 1),
            Event::Settled(RED.session, first.id()),
            Event::Started(RED.session, follower.id(), 2),
            Event::Effect(RED.session, follower.id(), 2),
            Event::Settled(RED.session, follower.id()),
        ] {
            assert_eq!(event(&mut events).await?, expected);
        }
        let settled = Utc::now().timestamp_millis();
        assert!(settled > original && settled < renewed);
        println!(
            "original_grant_ms={original}; handler_active_ms={handler_active}; \
             renewal_confirmed_ms={renewed_at}; broker_renewed_grant_ms={renewed}; \
             handler_released_ms={released}; both_deliveries_settled_by_ms={settled}; \
             original_id={}; follower_id={}",
            first.id(),
            follower.id()
        );
        Ok(renewed)
    }
    .await;
    release.notify_one();
    handle.shutdown();
    tokio::time::timeout(WAIT + Duration::from_secs(1), task).await???;
    assert_eq!(handle.snapshot().services[0].state, ServiceState::Stopped);
    assert_eq!(handle.snapshot().services[0].attempt, 1);
    let renewed = observed?;

    let receiver = tokio::time::timeout(
        WAIT,
        sender.receiver(
            Source::Subscription {
                topic: TOPIC.into(),
                subscription: SUBSCRIPTION.into(),
            },
            Some(RED.session),
            0,
        ),
    )
    .await??;
    assert_eq!(receiver.session_id(), Some(RED.session));
    assert!(
        Utc::now().timestamp_millis() < renewed,
        "grant was not reacquired before the renewed deadline"
    );
    receiver.close().await?;
    listeners.close().await?;
    publisher.close().await?;
    sender.close().await?;
    println!(
        "host_joined=true; grant_reacquired_before_renewed_deadline=true; all_links_closed=true"
    );
    Ok(())
}
