//! Explicit health selection over independent, live AMQP connections.

use std::error::Error;
use std::time::Duration;

use raddle_rabbitmq::{Connection, EndpointStatus, Route, TransportChecks, TransportHealth};

#[tokio::test]
#[ignore = "requires RADDLE_RABBITMQ_TEST_URI for an isolated loopback broker"]
async fn named_checks_sample_only_enrolled_connections_by_name_or_protocol()
-> Result<(), Box<dyn Error>> {
    let uri = std::env::var("RADDLE_RABBITMQ_TEST_URI")?;
    let endpoint = url::Url::parse(&uri).map_err(|_| "invalid broker test URI")?;
    assert!(
        endpoint.scheme() == "amqp"
            && endpoint
                .host_str()
                .and_then(|host| host
                    .trim_matches(['[', ']'])
                    .parse::<std::net::IpAddr>()
                    .ok())
                .is_some_and(|ip| ip.is_loopback())
    );
    tokio::time::timeout(Duration::from_secs(25), async {
        let first = Connection::connect(&uri).await?;
        let other = Connection::connect(&uri).await?;
        let mut checks = TransportChecks::default();
        assert!(checks.by_protocol("rabbitmq").is_empty());
        assert!(checks.enroll("amqp://invalid", &first).is_err());
        checks.enroll("orders", &first)?;
        assert!(checks.enroll("orders", &other).is_err());
        assert!(checks.by_name("billing").is_none());
        let orders = checks.by_name("orders").ok_or("missing orders")?;
        assert_eq!(orders.name, "orders");
        assert_eq!(orders.protocol, "rabbitmq");
        assert_eq!(orders.status, TransportHealth::Connected);
        assert_eq!(checks.by_protocol("rabbitmq"), [orders]);
        checks.enroll("billing", &other)?;
        assert!(checks.by_name("rabbitmq").is_none());
        assert!(checks.by_protocol("orders").is_empty());
        let publisher = first
            .publisher([Route {
                alias: "outgoing".into(),
                exchange: String::new(),
                routing_key: "unused".into(),
            }])
            .await?;
        assert_eq!(
            publisher.health("outgoing").map(|sample| sample.status),
            Some(EndpointStatus::Available)
        );
        assert!(checks.by_name("outgoing").is_none());
        publisher.close().await?;
        let both = checks.by_protocol("rabbitmq");
        assert_eq!(both.len(), 2);
        assert!(
            both.iter()
                .all(|sample| sample.status == TransportHealth::Connected)
        );

        first.close().await?;
        let lost = checks.by_name("orders").ok_or("missing orders")?;
        let healthy = checks.by_name("billing").ok_or("missing billing")?;
        assert_eq!(lost.status, TransportHealth::Disconnected);
        assert_eq!(healthy.status, TransportHealth::Connected);
        assert_eq!(checks.by_protocol("rabbitmq"), [healthy, lost]);
        assert_eq!(both[1].status, TransportHealth::Connected);
        other.close().await?;
        Ok::<_, Box<dyn Error>>(())
    })
    .await?
}
