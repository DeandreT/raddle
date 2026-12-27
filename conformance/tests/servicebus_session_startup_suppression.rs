//! The same configured fixed session on normal and transport-suppressed hosts.

use std::{error::Error, net::SocketAddr, time::Duration};

use azservicebus::core::BasicRetryPolicy;
use azservicebus::{ServiceBusClient, ServiceBusClientOptions, ServiceBusRetryOptions};
use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::transport::Transport;
use raddle::wire::{Envelope, WireMessage};
use raddle_host::{Host, RestartPolicy, ServiceFailure, ServiceState};
use raddle_messaging::{
    BusBuilder, LocalQueue, MessageContext, QueueError, QueueMode, QueueSettings, TrustedOrigin,
};
use raddle_servicebus::{Connection, PinnedSubscription};
use serde::{Deserialize, Serialize};
use tokio::{sync::mpsc, time::timeout};
use uuid::Uuid;

type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;
const TOPIC: &str = "session-orders";
const SUBSCRIPTION: &str = "fulfillment";
const SESSION: &str = "red";
const LISTENER: &str = "fixed-session";
const LOCAL: &str = "local-work";
const WAIT: Duration = Duration::from_secs(6);

#[derive(Serialize, Deserialize)]
struct Order(u32);

impl WireMessage for Order {
    const NAME: &'static str = "fixture.session-startup-order";
    const VERSION: u32 = 1;
}

async fn run_application(
    connection: &Connection,
    sdk: &mut ServiceBusClient<BasicRetryPolicy>,
    original: Uuid,
    suppressed: bool,
) -> TestResult {
    let (effects, mut observed) = mpsc::unbounded_channel();
    let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
    let (queue, _) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })?;
    bus.local("orders", queue)?;
    bus.route::<Order>("orders")?;
    bus.handle::<Order, _, _>("orders", move |order, context| {
        let effects = effects.clone();
        async move {
            effects
                .send((
                    order.0,
                    context.envelope().id(),
                    context.origin().source().to_owned(),
                ))
                .map_err(|_| QueueError::Handler)
        }
    })?;
    let bus = bus.build();
    let local = Envelope::encode(&Order(0))?;
    let local_id = local.id();
    let local_origin = TrustedOrigin::authenticated("fixture", LOCAL, None)?;
    let broker_origin = TrustedOrigin::authenticated("fixture", LISTENER, None)?;

    let mut host = Host::new(WAIT)?;
    let local_bus = bus.clone();
    host.service(LOCAL, RestartPolicy::NEVER, move |mut context| {
        let (bus, local, origin) = (local_bus.clone(), local.clone(), local_origin.clone());
        async move {
            context.set_ready(true);
            bus.dispatch(MessageContext::new(origin, local, Utc::now()), true)
                .await
                .map_err(|_| ServiceFailure::Permanent)?;
            context.cancelled().await;
            Ok(())
        }
    })?;
    PinnedSubscription {
        topic: TOPIC.into(),
        subscription: SUBSCRIPTION.into(),
        session_id: SESSION.into(),
        operation_timeout: Duration::from_secs(3),
    }
    .attach(
        &mut host,
        LISTENER,
        RestartPolicy::NEVER,
        connection.clone(),
        move |envelope| {
            let (bus, origin) = (bus.clone(), broker_origin.clone());
            async move {
                bus.dispatch(MessageContext::new(origin, envelope, Utc::now()), true)
                    .await
                    .map_err(|_| ServiceFailure::Permanent)
            }
        },
    )?;

    if suppressed {
        host.suppress_external_startup();
    }
    let handle = host.handle();
    let task = tokio::spawn(host.run());
    let outcome: TestResult = async {
        let expected = if suppressed {
            &[LOCAL][..]
        } else {
            &[LOCAL, LISTENER][..]
        };
        let mut effects = Vec::new();
        for _ in expected {
            effects.push(
                timeout(WAIT, observed.recv())
                    .await?
                    .ok_or("handler effects closed")?,
            );
        }
        assert!(effects.contains(&(0, local_id, LOCAL.to_owned())));
        if !suppressed {
            assert!(effects.contains(&(1, original, LISTENER.to_owned())));
        }
        let snapshot = handle.snapshot();
        assert!(snapshot.running && snapshot.ready);
        assert_eq!(
            snapshot
                .services
                .iter()
                .map(|service| service.name.as_str())
                .collect::<Vec<_>>(),
            expected
        );
        assert!(
            snapshot
                .services
                .iter()
                .all(|service| service.state == ServiceState::Ready && service.attempt == 1)
        );

        if suppressed {
            // A real independent claim during startup proves the framework did
            // not hold the grant. Close without reading the queued original.
            let receiver = timeout(
                WAIT,
                sdk.accept_session_for_subscription(
                    TOPIC,
                    SUBSCRIPTION,
                    SESSION,
                    Default::default(),
                ),
            )
            .await??;
            assert_eq!(receiver.session_id(), SESSION);
            receiver.dispose().await?;
        }
        Ok(())
    }
    .await;
    handle.shutdown();
    timeout(WAIT + Duration::from_secs(1), task).await???;
    outcome?;
    assert!(observed.try_recv().is_err());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an owned Switchyard with a session-required fulfillment subscription"]
async fn fixed_session_startup_honors_external_transport_suppression() -> TestResult {
    let amqp: SocketAddr = std::env::var("RADDLE_SESSION_FIXTURE_AMQP")?.parse()?;
    if !amqp.ip().is_loopback() {
        return Err("fixture AMQP address must be loopback".into());
    }
    let credentials = std::fs::read_to_string(
        std::env::var_os("RADDLE_SESSION_FIXTURE_CONNECTION_FILE")
            .ok_or("missing connection file")?,
    )?;
    // This connection is deliberately opened by the caller before either Host.
    let connection = Connection::emulator(credentials.trim(), amqp).await?;
    let publisher = connection
        .publisher([("orders".into(), TOPIC.into())])
        .await?;
    let original = Envelope::encode(&Order(1))?.with_header("session-id".into(), SESSION.into())?;
    publisher.publish("orders", &original).await?;

    let options = ServiceBusClientOptions {
        custom_endpoint_address: Some(format!("amqp://{amqp}").parse()?),
        retry_options: ServiceBusRetryOptions {
            max_retries: 0,
            try_timeout: Duration::from_secs(3),
            ..Default::default()
        },
        ..Default::default()
    };
    let mut sdk = ServiceBusClient::unsecured()
        .new_from_connection_string(credentials.trim(), options)
        .await?;
    run_application(&connection, &mut sdk, original.id(), true).await?;
    run_application(&connection, &mut sdk, original.id(), false).await?;

    let mut receiver = timeout(
        WAIT,
        sdk.accept_session_for_subscription(TOPIC, SUBSCRIPTION, SESSION, Default::default()),
    )
    .await??;
    assert_eq!(receiver.session_id(), SESSION);
    assert!(
        receiver
            .receive_message_with_max_wait_time(Duration::from_millis(500))
            .await?
            .is_none()
    );
    receiver.dispose().await?;
    sdk.dispose().await?;
    publisher.close().await?;
    connection.close().await?;
    println!(
        "suppressed_local_ready=true; suppressed_session_grant_available=true; normal_local_and_fixed_session_ready=true; original_settled={}; caller_connection_reused=true; hosts_joined=true",
        original.id()
    );
    Ok(())
}
