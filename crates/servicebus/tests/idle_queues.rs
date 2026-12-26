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
    for topic in [false, true] {
        let kind = if topic { "topic" } else { "queue" };
        let entity = |case: &str| {
            let name = format!("{kind}-{case}");
            let duplicate_history_seconds = Some(60);
            match (topic, case.starts_with("plain")) {
                (true, true) => Definition::Topic {
                    name,
                    duplicate_history_seconds,
                },
                (true, false) => Definition::PartitionedTopic {
                    name,
                    duplicate_history_seconds,
                },
                (false, true) => Definition::Queue {
                    name,
                    duplicate_history_seconds,
                },
                (false, false) => Definition::PartitionedQueue {
                    name,
                    duplicate_history_seconds,
                },
            }
        };
        for case in ["plain", "plain-conflict", "enabled", "conflict"] {
            ensure(entity(case)).await?;
            ensure(entity(case)).await?;
        }
        assert!(matches!(
            ensure(entity("plain-invalid")).await,
            Err(TopologyError::DefinitionMismatch)
        ));
        assert!(matches!(
            ensure(entity("plain-denied")).await,
            Err(TopologyError::Status(403))
        ));
        for case in ["drift", "raced", "reused", "missing", "malformed"] {
            assert!(matches!(
                ensure(entity(case)).await,
                Err(TopologyError::PartitioningMismatch { name, expected: true })
                    if name == format!("{kind}-{case}")
            ));
        }
        for (case, expected) in [("unsupported", 400), ("denied", 403)] {
            assert!(matches!(
                ensure(entity(case)).await,
                Err(TopologyError::PartitioningStatus { name, status })
                    if name == format!("{kind}-{case}") && status == expected
            ));
        }
    }
    Ok(())
}
