use std::sync::Mutex;

use super::*;

const TOPIC: &str = "external-orders";
const MISSING: &str = "missing-external-orders";
const CHILD: &str = "billing";
const SIBLING: &str = "audit";

async fn start_consumer(admin: Arc<AtomAdministration>, bearer: &str, topic: &str) -> TestResult {
    let plan = Arc::new(Topology::new([
        Definition::Subscription {
            topic: topic.into(),
            name: CHILD.into(),
        },
        Definition::ExternalTopic { name: topic.into() },
    ])?);
    let diagnostic = Arc::new(Mutex::new(None));
    let mut host = Host::new(Duration::from_secs(5))?;
    host.service("orders-consumer", RestartPolicy::NEVER, {
        let diagnostic = Arc::clone(&diagnostic);
        let bearer = Arc::<str>::from(bearer);
        move |context| {
            let (admin, plan, bearer) = (admin.clone(), plan.clone(), bearer.clone());
            let diagnostic = diagnostic.clone();
            async move {
                if let Err(error) = admin.ensure(&plan, &bearer).await {
                    if let Ok(mut diagnostic) = diagnostic.lock() {
                        *diagnostic = Some(error);
                    }
                    return Err(ServiceFailure::Permanent);
                }
                context.set_ready(true);
                Ok(())
            }
        }
    })?;
    let result = host.run().await;
    if let Some(error) = diagnostic
        .lock()
        .map_err(|_| "startup diagnostic poisoned")?
        .take()
    {
        return Err(error.into());
    }
    Ok(result?)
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
        let mut records = receiver.receive(1, Duration::from_secs(4)).await?;
        let held = records.first_mut().ok_or("missing subscription copy")?;
        assert_eq!(held.decode()?.to_vec()?, original.to_vec()?);
        receiver.complete(held).await?;
        assert!(held.is_settled());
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
#[ignore = "requires fixture-owned external topic and audit subscription on an isolated Switchyard"]
async fn host_provisions_child_without_owning_its_topic() -> TestResult {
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
    let bearer = bearer.trim();
    tokio::time::timeout(Duration::from_secs(35), async {
        let error = start_consumer(admin.clone(), bearer, MISSING)
            .await
            .expect_err("a missing external topic must fail host startup");
        assert!(matches!(
            error.downcast_ref::<TopologyError>(),
            Some(TopologyError::MissingExternalTopic { name }) if name == MISSING
        ));

        // The independent fixture owner provisioned the topic and audit child
        // before the application subscribed. The publisher can be active first.
        let connection = Connection::emulator(CONNECTION, amqp).await?;
        let publisher = connection
            .publisher([("orders".into(), TOPIC.into())])
            .await?;
        let prior = Envelope::encode(&Order)?;
        publisher.publish("orders", &prior).await?;
        start_consumer(admin.clone(), bearer, TOPIC).await?;
        let current = Envelope::encode(&Order)?;
        publisher.publish("orders", &current).await?;
        start_consumer(admin, bearer, TOPIC).await?;
        settle(&connection, CHILD, &[&current]).await?;
        settle(&connection, SIBLING, &[&prior, &current]).await?;
        publisher.close().await?;
        connection.close().await?;
        println!(
            "missing_parent={MISSING} startup=refused; consumer_settled=[{}] \
             independent_owner_subscription_settled=[{},{}]",
            current.id(),
            prior.id(),
            current.id(),
        );
        Ok(())
    })
    .await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an isolated Switchyard with a preconfigured SQL rule and a match-all sibling"]
async fn existing_sql_rule_selects_messages_before_amqp_settlement() -> TestResult {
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
    let matching_id: Uuid = std::env::var("RADDLE_TOPOLOGY_MATCHING_ID")?.parse()?;
    let miss = Envelope::encode(&Order)?;
    let matching = Envelope::with_identity(matching_id, miss.created_at(), &Order)?;
    let admin = Arc::new(AtomAdministration::new(origin, Some(&root))?);

    tokio::time::timeout(Duration::from_secs(25), async {
        // External fixture administration already installed and verified the rule
        // on billing before startup. The Raddle host only checks its topology.
        start_consumer(admin, bearer.trim(), TOPIC).await?;
        let connection = Connection::emulator(CONNECTION, amqp).await?;
        let publisher = connection
            .publisher([("orders".into(), TOPIC.into())])
            .await?;
        publisher.publish("orders", &miss).await?;
        publisher.publish("orders", &matching).await?;
        // Observe the exact received bytes before completing either sibling copy.
        settle(&connection, CHILD, &[&matching]).await?;
        settle(&connection, SIBLING, &[&miss, &matching]).await?;
        publisher.close().await?;
        connection.close().await?;
        println!(
            "published_miss={} published_match={} filtered_settled=[{}] control_settled=[{},{}]",
            miss.id(),
            matching.id(),
            matching.id(),
            miss.id(),
            matching.id(),
        );
        Ok(())
    })
    .await?
}
