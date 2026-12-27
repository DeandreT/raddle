//! Application-owned topic routing over one configured Service Bus namespace.

use std::{
    net::SocketAddr,
    process::Stdio,
    sync::{Arc, RwLock},
    time::Duration,
};

use chrono::Utc;
use raddle::{
    RuntimeBuilder,
    transport::{Transport, TransportError},
    wire::{Envelope, EnvelopeLimits, WireMessage},
};
use raddle_messaging::{BusBuilder, BusError, MessageContext, TrustedOrigin};
use raddle_servicebus::{Connection, Publisher, Receiver, Source};
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
    time::timeout,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;
const ENDPOINT: &str = "tenant-orders";
const SUBSCRIPTION: &str = "orders";
// Public test credentials for the fixture's ephemeral loopback namespace.
const CONNECTION: &str = "Endpoint=sb://raddle.servicebus.windows.net/;SharedAccessKeyName=topic-fixture;SharedAccessKey=raddle-public-topic-fixture-data-key";

#[derive(Clone, Copy)]
enum Topic {
    North,
    South,
}

impl Topic {
    fn alias(self) -> &'static str {
        match self {
            Self::North => "north",
            Self::South => "south",
        }
    }

    fn entity(self) -> &'static str {
        match self {
            Self::North => "north-orders",
            Self::South => "south-orders",
        }
    }
}

#[derive(Clone)]
struct TenantPublisher {
    publisher: Arc<Publisher>,
    north: Arc<RwLock<Topic>>,
}

impl TenantPublisher {
    fn topic(&self, destination: &str, tenant: Option<&str>) -> Result<Topic, TransportError> {
        if destination != ENDPOINT {
            return Err(TransportError::Unroutable);
        }
        match tenant {
            Some("north") => self
                .north
                .read()
                .map(|topic| *topic)
                .map_err(|_| TransportError::Rejected),
            Some("south") => Ok(Topic::South),
            _ => Err(TransportError::Rejected),
        }
    }
}

impl Transport for TenantPublisher {
    fn preflight_publish(
        &self,
        destination: &str,
        tenant: Option<&str>,
    ) -> Result<(), TransportError> {
        self.topic(destination, tenant).map(|_| ())
    }

    async fn publish_scoped(
        &self,
        destination: &str,
        tenant: Option<&str>,
        envelope: &Envelope,
    ) -> Result<(), TransportError> {
        let topic = self.topic(destination, tenant)?;
        // These approved topics are ordinary (non-session) bindings. Do not
        // project an untrusted session claim into the broker's AMQP group ID.
        if !envelope.headers().contains_key("session-id") {
            return self.publisher.publish(topic.alias(), envelope).await;
        }
        let mut metadata = envelope.metadata();
        metadata.headers.remove("session-id");
        let payload = envelope
            .plaintext_payload()
            .map_err(|_| TransportError::Rejected)?;
        let ordinary = Envelope::from_parts_with_dispatch(
            metadata,
            payload.clone(),
            envelope.dispatch().cloned(),
            EnvelopeLimits::default(),
        )
        .map_err(|_| TransportError::Rejected)?;
        self.publisher.publish(topic.alias(), &ordinary).await
    }

    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        Err(TransportError::Rejected)
    }
}

#[derive(Deserialize, Serialize)]
struct Order {
    number: u32,
    claimed_tenant: String,
}

impl WireMessage for Order {
    const NAME: &'static str = "fixture.tenant-order";
    const VERSION: u32 = 1;
}

fn order(number: u32, claimed_tenant: &str) -> Order {
    Order {
        number,
        claimed_tenant: claimed_tenant.to_owned(),
    }
}

async fn receive(
    receiver: &mut Receiver,
    number: u32,
    claimed_tenant: &str,
    expected_original: Option<&Envelope>,
) -> TestResult {
    let mut held = receiver
        .receive(1, Duration::from_secs(5))
        .await?
        .pop()
        .ok_or("expected an order in the approved subscription")?;
    let envelope = held.decode()?;
    let order = envelope.decode::<Order>()?;
    assert_eq!(
        (order.number, order.claimed_tenant.as_str()),
        (number, claimed_tenant)
    );
    let message_id = envelope.id().to_string();
    assert_eq!(
        held.native_message_id().as_deref(),
        Some(message_id.as_str())
    );
    if let Some(expected) = expected_original {
        let mut metadata = expected.metadata();
        metadata.headers.remove("session-id");
        assert_eq!(
            envelope.to_vec()?,
            Envelope::from_parts(
                metadata,
                expected.plaintext_payload()?.clone(),
                EnvelopeLimits::default(),
            )?
            .to_vec()?
        );
    }
    receiver.complete(&mut held).await?;
    assert!(held.is_settled());
    println!("settled order={number} message={message_id}");
    Ok(())
}

async fn empty(receiver: &mut Receiver) -> TestResult {
    assert!(
        receiver
            .receive(1, Duration::from_millis(350))
            .await?
            .is_empty()
    );
    Ok(())
}

async fn exercise(address: SocketAddr) -> TestResult {
    if !address.ip().is_loopback() {
        return Err("fixture AMQP address must be loopback".into());
    }
    let connection = Connection::emulator(CONNECTION, address).await?;
    let publisher = Arc::new(
        connection
            .publisher(
                [Topic::North, Topic::South]
                    .map(|topic| (topic.alias().into(), topic.entity().into())),
            )
            .await?,
    );
    let north_route = Arc::new(RwLock::new(Topic::North));
    let transport = TenantPublisher {
        publisher: Arc::clone(&publisher),
        north: Arc::clone(&north_route),
    };
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.remote(ENDPOINT, transport.clone())?;
    builder.route::<Order>(ENDPOINT)?;
    let bus = builder.build();
    let north = TrustedOrigin::authenticated("north", "fixture", None)?;
    let south = TrustedOrigin::authenticated("south", "fixture", None)?;
    let unknown = TrustedOrigin::authenticated("unknown", "fixture", None)?;
    let forged = Envelope::encode(&order(0, "south"))?
        .with_header("tenant-id".into(), "south".into())?
        .with_header("session-id".into(), "south".into())?;
    let subscription = |topic: Topic| Source::Subscription {
        topic: topic.entity().into(),
        subscription: SUBSCRIPTION.into(),
    };
    let mut north_orders = connection
        .receiver(subscription(Topic::North), None, 0)
        .await?;
    let mut south_orders = connection
        .receiver(subscription(Topic::South), None, 0)
        .await?;

    assert!(TrustedOrigin::authenticated("", "fixture", None).is_err());
    assert!(matches!(
        transport.preflight_publish(ENDPOINT, None),
        Err(TransportError::Rejected)
    ));
    assert!(matches!(
        transport.preflight_publish("unapproved", Some("north")),
        Err(TransportError::Unroutable)
    ));
    assert!(matches!(
        transport.preflight_publish(ENDPOINT, Some("unknown")),
        Err(TransportError::Rejected)
    ));
    assert!(matches!(
        transport.publish(ENDPOINT, &forged).await,
        Err(TransportError::Rejected)
    ));
    assert!(matches!(
        transport.publish_scoped(ENDPOINT, None, &forged).await,
        Err(TransportError::Rejected)
    ));
    assert!(matches!(
        transport
            .publish_scoped(ENDPOINT, Some("unknown"), &forged)
            .await,
        Err(TransportError::Rejected)
    ));
    assert!(matches!(
        bus.publish(&order(0, "north"), unknown).await,
        Err(BusError::Transport(TransportError::Rejected))
    ));
    empty(&mut north_orders).await?;
    empty(&mut south_orders).await?;

    bus.publish(&order(1, "south"), north.clone()).await?;
    bus.publish(&order(2, "north"), south.clone()).await?;
    bus.dispatch(
        MessageContext::new(north.clone(), forged.clone(), Utc::now()),
        true,
    )
    .await?;
    receive(&mut north_orders, 1, "south", None).await?;
    receive(&mut north_orders, 0, "south", Some(&forged)).await?;
    receive(&mut south_orders, 2, "north", None).await?;
    empty(&mut north_orders).await?;
    empty(&mut south_orders).await?;

    *north_route.write().map_err(|_| "tenant catalog poisoned")? = Topic::South;
    bus.publish(&order(3, "north"), north).await?;
    bus.publish(&order(4, "north"), south).await?;
    receive(&mut south_orders, 3, "north", None).await?;
    receive(&mut south_orders, 4, "north", None).await?;
    empty(&mut north_orders).await?;
    empty(&mut south_orders).await?;
    println!(
        "one namespace: trusted origin chose the topic despite contradictory claims; absent and unknown origin refused; the warmed Bus used the explicit remap on its next publish"
    );

    north_orders.close().await?;
    south_orders.close().await?;
    drop(bus);
    drop(transport);
    Arc::try_unwrap(publisher)
        .map_err(|_| "publisher still in use")?
        .close()
        .await?;
    connection.close().await?;
    Ok(())
}

#[tokio::test]
async fn typed_publish_uses_trusted_tenant_and_explicit_warm_remap() -> TestResult {
    let mut broker = Command::new(env!("CARGO_BIN_EXE_switchyard_topic_per_tenant_fixture"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let pid = broker.id().ok_or("missing broker PID")?;
    let mut output = BufReader::new(broker.stdout.take().ok_or("missing broker stdout")?).lines();
    let result = timeout(Duration::from_secs(45), async {
        let ready = output
            .next_line()
            .await?
            .ok_or("broker exited before ready")?;
        let address = ready
            .strip_prefix("READY ")
            .ok_or("invalid ready receipt")?
            .parse()?;
        exercise(address).await
    })
    .await;
    drop(broker.stdin.take());
    let (closed, status) = timeout(Duration::from_secs(10), async {
        tokio::try_join!(output.next_line(), broker.wait())
    })
    .await??;
    assert_eq!(closed.as_deref(), Some("CLOSED"));
    assert!(status.success());
    println!("fixture_process_reaped={pid} exit={status}");
    result?
}
