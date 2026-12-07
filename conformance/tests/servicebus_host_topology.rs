//! Starter-owned topology through the separate Atom HTTPS interface.

#[path = "support/host_topology_deduplication.rs"]
mod deduplication;

use std::error::Error;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use raddle::transport::Transport;
use raddle::wire::{Envelope, WireMessage};
use raddle_host::{Host, RestartPolicy, ServiceFailure};
use raddle_servicebus::topology::{AtomAdministration, Definition, Topology, TopologyError};
use raddle_servicebus::{Connection, Source};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[path = "support/host_external_topic.rs"]
mod external_topic;

type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

const CONNECTION: &str = "Endpoint=sb://raddle.servicebus.windows.net/;SharedAccessKeyName=data;SharedAccessKey=raddle-topology-fixture-data-key";

#[derive(Serialize, Deserialize)]
struct Order;

impl WireMessage for Order {
    const NAME: &'static str = "fixtures.provisioned-order";
    const VERSION: u32 = 1;
}

struct Fixture {
    admin: AtomAdministration,
    bearer: String,
    amqp: SocketAddr,
}

impl Fixture {
    fn from_environment() -> TestResult<Arc<Self>> {
        let origin: url::Url = std::env::var("RADDLE_TOPOLOGY_ATOM_URL")?.parse()?;
        let amqp: SocketAddr = std::env::var("RADDLE_TOPOLOGY_AMQP")?.parse()?;
        if origin.host_str() != Some("localhost") || !amqp.ip().is_loopback() {
            return Err("conformance requires explicit loopback endpoints".into());
        }
        let root =
            std::fs::read(std::env::var_os("RADDLE_TOPOLOGY_CA_FILE").ok_or("missing CA file")?)?;
        let bearer = std::fs::read_to_string(
            std::env::var_os("RADDLE_TOPOLOGY_BEARER_FILE").ok_or("missing bearer file")?,
        )?;
        Ok(Arc::new(Self {
            admin: AtomAdministration::new(origin, Some(&root))?,
            bearer: bearer.trim().to_owned(),
            amqp,
        }))
    }
}

struct Application {
    queue: String,
    topic: String,
}

impl Application {
    fn topology(&self, history: u32) -> Result<Topology, TopologyError> {
        Topology::new([
            Definition::Subscription {
                topic: self.topic.clone(),
                name: "billing".into(),
            },
            Definition::Topic {
                name: self.topic.clone(),
                duplicate_history_seconds: Some(60),
            },
            Definition::Queue {
                name: self.queue.clone(),
                duplicate_history_seconds: Some(history),
            },
        ])
    }

    async fn publish(&self, connection: &Connection, envelope: &Envelope) -> TestResult {
        let publisher = connection
            .publisher([
                ("queue".into(), self.queue.clone()),
                ("topic".into(), self.topic.clone()),
            ])
            .await?;
        for alias in ["queue", "topic"] {
            publisher.publish(alias, envelope).await?;
        }
        publisher.close().await?;
        Ok(())
    }

    async fn receive(&self, connection: &Connection, envelope: &Envelope) -> TestResult {
        for source in [
            Source::Queue(self.queue.clone()),
            Source::Subscription {
                topic: self.topic.clone(),
                subscription: "billing".into(),
            },
        ] {
            let mut receiver = connection.receiver(source, None, 0).await?;
            let mut batch = receiver.receive(1, Duration::from_secs(4)).await?;
            let held = batch
                .first_mut()
                .ok_or("no pending AMQP message after repeated startup")?;
            assert_eq!(held.decode()?.id(), envelope.id());
            assert_eq!(held.decode()?.to_vec()?, envelope.to_vec()?);
            receiver.complete(held).await?;
            assert!(held.is_settled());
            receiver.close().await?;
        }
        Ok(())
    }
}

async fn run_startup(fixture: &Arc<Fixture>, topology: Topology) -> TestResult {
    let mut host = Host::new(Duration::from_secs(5))?;
    let fixture = fixture.clone();
    let topology = Arc::new(topology);
    host.service("orders", RestartPolicy::NEVER, move |context| {
        let fixture = fixture.clone();
        let topology = topology.clone();
        async move {
            fixture
                .admin
                .ensure(&topology, &fixture.bearer)
                .await
                .map_err(|error| {
                    eprintln!("orders startup failed: {error}");
                    ServiceFailure::Permanent
                })?;
            context.set_ready(true);
            Ok(())
        }
    })?;
    host.run().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an empty local Switchyard with documented Atom HTTPS and a separate AMQP SAS listener"]
async fn explicitly_configured_host_provisions_then_reuses_ordinary_topology() -> TestResult {
    let fixture = Fixture::from_environment()?;
    let suffix = Uuid::new_v4().simple();
    let application = Application {
        queue: format!("orders-{suffix}"),
        topic: format!("events-{suffix}"),
    };
    let envelope = Envelope::encode(&Order)?;

    tokio::time::timeout(Duration::from_secs(45), async {
        let topology = application.topology(60)?;
        assert!(matches!(
            fixture.admin.ensure(&topology, "invalid").await,
            Err(TopologyError::Status(401))
        ));
        run_startup(&fixture, topology).await?;
        let connection = Connection::emulator(CONNECTION, fixture.amqp).await?;
        application.publish(&connection, &envelope).await?;
        connection.close().await?;
        eprintln!(
            "first host startup provisioned queue/topic/subscription; AMQP accepted {}",
            envelope.id()
        );
        let conflicting = application.topology(120)?;
        assert!(matches!(
            fixture.admin.ensure(&conflicting, &fixture.bearer).await,
            Err(TopologyError::DefinitionMismatch)
        ));
        eprintln!("invalid management credential refused; conflicting repeat refused without reconciliation");
        run_startup(&fixture, application.topology(60)?).await?;
        let connection = Connection::emulator(CONNECTION, fixture.amqp).await?;
        application.receive(&connection, &envelope).await?;
        connection.close().await?;
        eprintln!(
            "second host startup reused the same topology and settled unchanged queued and subscribed copies"
        );
        Ok(())
    })
    .await?
}
