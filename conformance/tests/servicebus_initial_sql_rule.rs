//! Independent local broker gate for one initial subscription rule.

use std::error::Error;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::Utc;
use raddle::transport::Transport;
use raddle::wire::{Envelope, WireMessage};
use raddle_host::{Host, RestartPolicy, ServiceFailure};
use raddle_servicebus::topology::{AtomAdministration, Definition, Topology, TopologyError};
use raddle_servicebus::{Connection, Source};
use serde::{Deserialize, Serialize};
use uuid::{Uuid, uuid};

type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;
const TOPIC: &str = "initial-orders";
const FILTERED: &str = "filtered";
const CONTROL: &str = "audit";
const MATCH: Uuid = uuid!("39d5204a-f054-436a-a855-ae2b1a259ad5");
const MISS: Uuid = uuid!("12ce3498-d690-45ba-ad31-d17600ea373f");
const CONNECTION: &str = "Endpoint=sb://raddle.servicebus.windows.net/;SharedAccessKeyName=data;SharedAccessKey=raddle-topology-fixture-data-key";

#[derive(Serialize, Deserialize)]
struct Order(u32);

impl WireMessage for Order {
    const NAME: &'static str = "fixtures.initial-sql-rule";
    const VERSION: u32 = 1;
}

async fn run_startup(
    admin: &Arc<AtomAdministration>,
    bearer: &Arc<str>,
    expression: String,
) -> TestResult<Option<TopologyError>> {
    let plan = Arc::new(Topology::new([
        Definition::ExternalTopic { name: TOPIC.into() },
        Definition::SubscriptionWithSqlRule {
            topic: TOPIC.into(),
            name: FILTERED.into(),
            expression,
        },
        Definition::Subscription {
            topic: TOPIC.into(),
            name: CONTROL.into(),
        },
    ])?);
    let error = Arc::new(Mutex::new(None));
    let mut host = Host::new(Duration::from_secs(5))?;
    host.service("orders", RestartPolicy::NEVER, {
        let (admin, bearer, error) = (admin.clone(), bearer.clone(), error.clone());
        move |context| {
            let (admin, bearer, plan, error) =
                (admin.clone(), bearer.clone(), plan.clone(), error.clone());
            async move {
                if let Err(failure) = admin.ensure(&plan, &bearer).await {
                    if let Ok(mut slot) = error.lock() {
                        *slot = Some(failure);
                    }
                    return Err(ServiceFailure::Permanent);
                }
                context.set_ready(true);
                Ok(())
            }
        }
    })?;
    let result = host.run().await;
    let error = error
        .lock()
        .map_err(|_| "startup failure slot poisoned")?
        .take();
    if error.is_none() {
        result?;
    } else {
        assert!(result.is_err());
    }
    Ok(error)
}

async fn settle(connection: &Connection, subscription: &str, expected: &[&Envelope]) -> TestResult {
    let mut receiver = connection
        .receiver(
            Source::Subscription {
                topic: TOPIC.into(),
                subscription: subscription.into(),
            },
            None,
            0,
        )
        .await?;
    for original in expected {
        let mut batch = receiver.receive(1, Duration::from_secs(4)).await?;
        let delivery = batch.first_mut().ok_or("missing original delivery")?;
        assert_eq!(delivery.decode()?.id(), original.id());
        assert_eq!(delivery.decode()?.to_vec()?, original.to_vec()?);
        receiver.complete(delivery).await?;
        assert!(delivery.is_settled());
    }
    assert!(
        receiver
            .receive(1, Duration::from_millis(500))
            .await?
            .is_empty()
    );
    receiver.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires independent local Switchyard with initial SQL support and an empty fixture topic"]
async fn host_creates_subscription_with_its_initial_sql_rule() -> TestResult {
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
    let admin = Arc::new(AtomAdministration::new(origin, Some(&root))?);
    let bearer = Arc::<str>::from(bearer.trim());
    let expression = format!("sys.MessageId = '{MATCH}' AND sys.MessageId <> '{MISS}'");
    let matching = Envelope::with_identity(MATCH, Utc::now(), &Order(1))?;
    let nonmatching = Envelope::with_identity(MISS, Utc::now(), &Order(2))?;

    for attempt in ["initial", "repeat"] {
        if let Some(error) = run_startup(&admin, &bearer, expression.clone()).await? {
            return Err(error.into());
        }
        println!("{attempt}_host_joined=true; sole_sql_default_verified_before_send=true");
    }
    assert!(matches!(
        run_startup(&admin, &bearer, "1=1".into()).await?,
        Some(TopologyError::DefinitionMismatch)
    ));
    println!("changed_filter_startup=definition_mismatch");

    let connection = Connection::emulator(CONNECTION, amqp).await?;
    let publisher = connection
        .publisher([("orders".into(), TOPIC.into())])
        .await?;
    publisher.publish("orders", &matching).await?;
    publisher.publish("orders", &nonmatching).await?;
    settle(&connection, FILTERED, &[&matching]).await?;
    settle(&connection, CONTROL, &[&matching, &nonmatching]).await?;
    publisher.close().await?;
    connection.close().await?;
    println!(
        "atom_initial_sql: {FILTERED} settled [{MATCH}]; {CONTROL} settled [{MATCH}, {MISS}]; links_closed=true"
    );
    Ok(())
}
