//! Application-selected system queue names over real Atom HTTPS and AMQP.

use std::error::Error;
use std::net::SocketAddr;
use std::time::Duration;

use raddle::transport::Transport;
use raddle::wire::{Envelope, WireMessage};
use raddle_servicebus::topology::{
    AtomAdministration, Definition, SystemQueuePrefix, Topology, TopologyError,
};
use raddle_servicebus::{Connection, Source};
use serde::{Deserialize, Serialize};

type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

const CONNECTION: &str = "Endpoint=sb://raddle.servicebus.windows.net/;SharedAccessKeyName=data;SharedAccessKey=raddle-topology-fixture-data-key";
const SHARED: &str = "orders";
const SYSTEM: [&str; 4] = ["response.node", "retries", "node-control", "dead-letter"];

#[derive(Serialize, Deserialize)]
struct Payload(String);

impl WireMessage for Payload {
    const NAME: &'static str = "fixtures.system-queue";
    const VERSION: u32 = 1;
}

fn queue(name: String) -> Definition {
    Definition::Queue {
        name,
        duplicate_history_seconds: Some(60),
    }
}

fn routes(scope: &str, dead_letter_override: Option<&str>) -> TestResult<Vec<(String, String)>> {
    let prefix = SystemQueuePrefix::new(scope)?;
    let mut routes = Vec::new();
    for role in SYSTEM {
        let explicit = if role == "dead-letter" {
            dead_letter_override
        } else {
            None
        };
        routes.push((role.to_owned(), prefix.resolve(role, explicit)?));
    }
    routes.push((SHARED.to_owned(), SHARED.to_owned()));
    Ok(routes)
}

async fn publish(
    connection: &Connection,
    routes: &[(String, String)],
    message: &Envelope,
) -> TestResult {
    let publisher = connection.publisher(routes.iter().cloned()).await?;
    for (alias, _) in routes {
        publisher.publish(alias, message).await?;
    }
    publisher.close().await?;
    Ok(())
}

async fn read(connection: &Connection, queue: &str, expected: &[&Envelope]) -> TestResult {
    let mut receiver = connection
        .receiver(Source::Queue(queue.to_owned()), None, 0)
        .await?;
    for original in expected {
        let mut batch = receiver.receive(1, Duration::from_secs(4)).await?;
        let held = batch.first_mut().ok_or("expected a Service Bus original")?;
        assert_eq!(held.decode()?.to_vec()?, original.to_vec()?);
        receiver.complete(held).await?;
        assert!(held.is_settled());
    }
    assert!(
        receiver
            .receive(1, Duration::from_millis(180))
            .await?
            .is_empty()
    );
    receiver.close().await?;
    Ok(())
}

#[test]
fn system_queue_names_preserve_defaults_and_validate_physical_names() -> TestResult {
    assert_eq!(
        SystemQueuePrefix::default().resolve("response.node", None)?,
        "response.node"
    );
    let prefix = SystemQueuePrefix::new("account-a")?;
    assert_eq!(
        prefix.resolve("response.node", None)?,
        "account-a.response.node"
    );
    assert_eq!(
        prefix.resolve("dead-letter", Some("already-scoped"))?,
        "already-scoped"
    );
    assert!(matches!(
        SystemQueuePrefix::new("../invalid"),
        Err(TopologyError::Invalid(_))
    ));
    assert!(matches!(
        prefix.resolve("retries", Some("a/b")),
        Err(TopologyError::Invalid(_))
    ));
    assert!(matches!(
        prefix.resolve(&"a".repeat(260), None),
        Err(TopologyError::Invalid(_))
    ));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a disposable localhost Switchyard Atom HTTPS and AMQP fixture"]
async fn prefixed_system_destinations_are_isolated_and_application_queue_is_shared() -> TestResult {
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
    let admin = AtomAdministration::new(origin, Some(&root))?;
    let first = routes("alpha", None)?;
    let second = routes("beta", Some("explicit-error-queue"))?;
    let first_topology = Topology::new(first.iter().map(|(_, name)| queue(name.clone())))?;
    let second_topology = Topology::new(second.iter().map(|(_, name)| queue(name.clone())))?;
    let left = Envelope::encode(&Payload("alpha".into()))?;
    let right = Envelope::encode(&Payload("beta".into()))?;

    tokio::time::timeout(Duration::from_secs(45), async {
        admin.ensure(&first_topology, bearer.trim()).await?;
        admin.ensure(&second_topology, bearer.trim()).await?;
        let one = Connection::emulator(CONNECTION, amqp).await?;
        let two = Connection::emulator(CONNECTION, amqp).await?;
        publish(&one, &first, &left).await?;
        publish(&two, &second, &right).await?;
        for (_, physical) in &first[..SYSTEM.len()] {
            read(&one, physical, &[&left]).await?;
        }
        for (_, physical) in &second[..SYSTEM.len()] {
            read(&two, physical, &[&right]).await?;
        }
        read(&two, SHARED, &[&left, &right]).await?;
        one.close().await?;
        two.close().await?;
        println!("two AMQP applications shared orders; response, retry, control and failed-message queues retained the exact original for each scope; the explicit failed-message route was unchanged");
        Ok(())
    })
    .await?
}
