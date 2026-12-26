//! Atom HTTPS contract checks; the fixture does not simulate broker expiry.
#![cfg(feature = "atom-topology")]

use raddle_servicebus::topology::{AtomAdministration, Definition, Topology, TopologyError};

#[tokio::test]
#[ignore = "requires the isolated loopback Atom idle-queue contract fixture"]
async fn scoped_idle_queue_wire_contract() -> Result<(), Box<dyn std::error::Error>> {
    let port = std::env::var("RADDLE_IDLE_ATOM_PORT")?.parse::<u16>()?;
    let root = std::fs::read(std::env::var("RADDLE_IDLE_ATOM_CA")?)?;
    let admin = AtomAdministration::new(format!("https://127.0.0.1:{port}").parse()?, Some(&root))?;
    let ensure = |entity| {
        let admin = &admin;
        async move {
            admin
                .ensure(&Topology::new([entity])?, "local-fixture")
                .await
        }
    };
    for entity in [
        Definition::ResponseQueue {
            name: "scope.response".into(),
        },
        Definition::ControlQueue {
            name: "scope.control".into(),
        },
        Definition::Queue {
            name: "scope.retries".into(),
            duplicate_history_seconds: None,
        },
        Definition::Queue {
            name: "orders".into(),
            duplicate_history_seconds: None,
        },
    ] {
        ensure(entity.clone()).await?;
        ensure(entity).await?;
    }
    for name in ["existing", "missing-field", "changed-after-create", "race"] {
        let result = ensure(Definition::ResponseQueue { name: name.into() }).await;
        assert!(
            matches!(result, Err(TopologyError::IdleLifetimeMismatch { name: queue }) if queue == name)
        );
    }
    for (name, expected) in [("denied", 403), ("unsupported", 400), ("unavailable", 501)] {
        let result = ensure(Definition::ControlQueue { name: name.into() }).await;
        assert!(
            matches!(result, Err(TopologyError::SystemQueueStatus { name: queue, status }) if queue == name && status == expected)
        );
    }
    Ok(())
}
