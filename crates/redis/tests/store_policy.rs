//! Standalone document and saga startup checks on application-owned connections.
#![allow(clippy::unwrap_used)]

use std::time::Duration;

use raddle_redis::{
    DocumentStore, Durability, MultiplexedConnection, SagaError, SagaStore, StorePolicyError,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Deserialize, Serialize)]
struct Price {
    id: String,
    cents: u32,
}

async fn connection(variable: &str) -> MultiplexedConnection {
    let options = redis::AsyncConnectionConfig::new()
        .set_connection_timeout(Duration::from_secs(5))
        .set_response_timeout(Duration::from_secs(5));
    redis::Client::open(std::env::var(variable).unwrap())
        .unwrap()
        .get_multiplexed_async_connection_with_config(&options)
        .await
        .unwrap()
}

async fn key_count(connection: &mut MultiplexedConnection) -> u64 {
    redis::cmd("DBSIZE").query_async(connection).await.unwrap()
}

#[tokio::test]
#[ignore = "requires three empty private Redis databases: cache, RDB-only and strict AOF"]
async fn standalone_typed_stores_check_the_selected_server_before_writes() {
    let id = Uuid::new_v4().to_string();
    for (variable, eviction, aof, snapshots) in [
        ("RADDLE_REDIS_CACHE_URL", "allkeys-lru", false, false),
        ("RADDLE_REDIS_RDB_URL", "volatile-lru", false, true),
        ("RADDLE_REDIS_URL", "noeviction", true, false),
    ] {
        let mut owner = connection(variable).await;
        assert_eq!(key_count(&mut owner).await, 0);
        let wait = Duration::from_secs(5);
        let documents = DocumentStore::<Price>::from_connection(
            owner.clone(),
            wait,
            |price| price.id.as_str(),
            |_, id| format!("price:{id}"),
        )
        .unwrap();
        let sagas =
            SagaStore::<u32>::from_connection(owner.clone(), wait, |_, id| format!("order:{id}"))
                .unwrap();
        let observed = documents
            .check_durability(Durability::Volatile)
            .await
            .unwrap();
        assert_eq!(
            observed,
            sagas.check_durability(Durability::Volatile).await.unwrap()
        );
        assert_eq!(observed.eviction_policy, eviction);
        assert_eq!(observed.append_only, aof);
        assert_eq!(!observed.save.is_empty(), snapshots);
        assert_eq!(observed.persistence_configured(), aof || snapshots);
        assert_eq!(
            observed.can_evict_unexpiring_keys(),
            eviction == "allkeys-lru"
        );
        let required = Durability::FsyncAlways;
        for result in [
            documents.check_durability(required).await,
            sagas.check_durability(required).await,
        ] {
            if aof {
                assert_eq!(result.unwrap(), observed);
                assert_eq!(observed.append_fsync, "always");
            } else {
                assert!(
                    matches!(result, Err(StorePolicyError::Mismatch { required: Durability::FsyncAlways, observed: actual }) if actual == observed)
                );
            }
        }
        assert_eq!(key_count(&mut owner).await, 0);
        if !aof {
            continue;
        }
        for cents in [10, 12] {
            documents
                .store(
                    None,
                    &Price {
                        id: id.clone(),
                        cents,
                    },
                )
                .await
                .unwrap();
        }
        assert_eq!(documents.load(None, &id).await.unwrap().unwrap().cents, 12);
        let mut order = sagas.create(None, &id, 1).await.unwrap();
        let stale = sagas.load(None, &id).await.unwrap().unwrap();
        *order.state_mut() = 2;
        order.save().await.unwrap();
        assert!(matches!(
            stale.complete().await,
            Err(SagaError::StaleRevision)
        ));
        assert_eq!(key_count(&mut owner).await, 2);
        order.complete().await.unwrap();
        documents.delete_by_id(None, &id).await.unwrap();
        drop(documents);
        drop(sagas);
        assert_eq!(key_count(&mut owner).await, 0);
    }
}
