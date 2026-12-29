//! Local ordinary queue ownership over separate Atom and AMQP connections.
//! The broker stays up. The stock data SAS has namespace Manage; the child
//! needs no Atom configuration, but this does not test a Listen-only policy.

use std::error::Error;
use std::net::SocketAddr;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use crate::topology::{AtomAdministration, Definition, SystemQueuePrefix, Topology, TopologyError};
use crate::{Connection, Source};
use raddle::transport::Transport;
use raddle::wire::{Envelope, EnvelopeLimits, WireMessage};
use serde::{Deserialize, Serialize};

pub(super) type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;
// The parent and the AMQP-only child each run one exact selector in a fresh process.
pub(super) static ENSURES: AtomicUsize = AtomicUsize::new(0);
const RESPONSE: &str = "owner.response.node";

fn check_ensures(expected: usize) {
    let calls = ENSURES.load(Ordering::SeqCst);
    assert_eq!(calls, expected);
    println!("parent ensures={calls}");
}

#[derive(Serialize, Deserialize)]
struct Payload(String);

impl WireMessage for Payload {
    const NAME: &'static str = "fixtures.system-queue";
    const VERSION: u32 = 1;
}

fn queue(name: String) -> Result<Topology, TopologyError> {
    Topology::new([Definition::Queue {
        name,
        duplicate_history_seconds: Some(60),
    }])
}

async fn connect() -> TestResult<Connection> {
    let endpoint: SocketAddr = std::env::var("RADDLE_TOPOLOGY_AMQP")?.parse()?;
    let key = std::fs::read_to_string(std::env::var("RADDLE_TOPOLOGY_DATA_KEY_FILE")?)?;
    let local = format!(
        "Endpoint=sb://raddle.servicebus.windows.net/;SharedAccessKeyName=data;SharedAccessKey={key}"
    );
    Ok(Connection::emulator(&local, endpoint).await?)
}

pub(super) async fn check() -> TestResult {
    let origin: url::Url = std::env::var("RADDLE_TOPOLOGY_ATOM_URL")?.parse()?;
    if origin.host_str() != Some("localhost") {
        return Err("expected localhost Atom".into());
    }
    let root = std::fs::read(std::env::var("RADDLE_TOPOLOGY_CA_FILE")?)?;
    let bearer = std::fs::read_to_string(std::env::var("RADDLE_TOPOLOGY_BEARER_FILE")?)?;
    let admin = AtomAdministration::new(origin, Some(&root))?;
    let name = SystemQueuePrefix::new("owner")?.resolve("response.node", None)?;
    assert_eq!(name, RESPONSE);
    let owned = queue(name.clone())?;
    admin.ensure(&owned, bearer.trim()).await?;
    assert_eq!(ENSURES.load(Ordering::SeqCst), 1);

    let first = connect().await?;
    let reply = Envelope::encode(&Payload("pending-response".into()))?;
    let original = reply.to_vec()?;
    let publisher = first.publisher([("reply".to_owned(), name)]).await?;
    publisher.publish("reply", &reply).await?;
    publisher.close().await?;
    first.close().await?;
    check_ensures(1);
    println!("disconnected {} {}", reply.id(), original.len());

    let other = SystemQueuePrefix::new("other")?;
    for role in ["response.node", "node-control"] {
        let sibling = other.resolve(role, None)?;
        assert_eq!(sibling, format!("other.{role}"));
        let denied = queue(sibling.clone())?;
        assert!(matches!(
            admin.ensure(&denied, bearer.trim()).await,
            Err(TopologyError::Status(403))
        ));
        println!("denied {sibling} 403");
    }

    // An independent application process: no Atom endpoint, trust or bearer.
    check_ensures(3);
    let child = Command::new(std::env::current_exe()?)
        .env_clear()
        .env(
            "RADDLE_TOPOLOGY_AMQP",
            std::env::var("RADDLE_TOPOLOGY_AMQP")?,
        )
        .env(
            "RADDLE_TOPOLOGY_DATA_KEY_FILE",
            std::env::var("RADDLE_TOPOLOGY_DATA_KEY_FILE")?,
        )
        .env("EXPECTED_RESPONSE", String::from_utf8(original)?)
        .args([
            "--ignored",
            "--exact",
            "response_ownership::reopen_response_over_amqp",
            "--test-threads=1",
            "--show-output",
        ])
        .stdin(Stdio::null())
        .output()?;
    assert!(child.status.success());
    check_ensures(3);
    let output = String::from_utf8(child.stdout)?;
    let expected = format!(
        "completed {} active-empty dlq-empty child-ensures=0",
        reply.id()
    );
    assert_eq!(output.lines().filter(|line| *line == expected).count(), 1);
    assert!(output.contains("test result: ok. 1 passed; 0 failed;"));
    println!("{expected}");
    admin.ensure(&owned, bearer.trim()).await?;
    check_ensures(4);
    println!("reused owner.response.node 60");
    Ok(())
}

#[tokio::test]
#[ignore = "invoked by the scoped ownership test after disconnect"]
async fn reopen_response_over_amqp() -> TestResult {
    assert_eq!(ENSURES.load(Ordering::SeqCst), 0);
    for key in [
        "RADDLE_TOPOLOGY_ATOM_URL",
        "RADDLE_TOPOLOGY_BEARER_FILE",
        "RADDLE_TOPOLOGY_CA_FILE",
    ] {
        assert!(std::env::var_os(key).is_none());
    }
    let bytes = std::env::var("EXPECTED_RESPONSE")?.into_bytes();
    let original = Envelope::from_slice(&bytes, EnvelopeLimits::default())?;
    let id = original.id().to_string();
    tokio::time::timeout(Duration::from_secs(45), async {
        let second = connect().await?;
        let mut receiver = second
            .receiver(Source::Queue(RESPONSE.into()), None, 0)
            .await?;
        let mut batch = receiver.receive(1, Duration::from_secs(4)).await?;
        let held = batch.first_mut().ok_or("missing pending response")?;
        assert!(!held.is_settled());
        assert_eq!(held.native_message_id().as_deref(), Some(id.as_str()));
        assert_eq!(held.data_body()?, bytes.as_slice());
        let decoded = held.decode()?;
        assert_eq!(decoded.id(), original.id());
        assert_eq!(decoded.to_vec()?, bytes);
        assert_eq!(decoded.decode::<Payload>()?.0, "pending-response");
        receiver.complete(held).await?;
        assert!(held.is_settled());
        receiver.close().await?;
        for source in [
            Source::Queue(RESPONSE.into()),
            Source::DeadLetters(RESPONSE.into()),
        ] {
            let mut drain = second.receiver(source, None, 0).await?;
            assert!(drain.receive(1, Duration::from_secs(1)).await?.is_empty());
            drain.close().await?;
        }
        second.close().await?;
        let calls = ENSURES.load(Ordering::SeqCst);
        assert_eq!(calls, 0);
        println!("completed {id} active-empty dlq-empty child-ensures={calls}");
        Ok(())
    })
    .await?
}
