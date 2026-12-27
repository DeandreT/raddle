//! A URI-keyed assignment and pause survive an independent coordinator and leader.
#![allow(clippy::unwrap_used)]

use raddle_postgres::cluster::{AgentSpec, Cluster, ClusterError, ClusterOptions};
use sqlx::{PgPool, postgres::PgPoolOptions};

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn full_width_agent_uri_preserves_its_pause_until_the_new_leader_clears_it(pool: PgPool) {
    let base = "event-subscriptions://postgresql/";
    let suffix = "@fixture-tenant";
    let address = format!(
        "{base}{}{suffix}",
        "p".repeat(500 - base.len() - suffix.len())
    );
    assert!(AgentSpec::from_uri("relative/agent", "worker").is_err());
    assert!(AgentSpec::from_uri(&format!("{address}x"), "worker").is_err());
    assert!(AgentSpec::from_uri("https://user:secret@host/agent", "worker").is_err());
    let options = ClusterOptions::new(
        "uri-agent",
        &["worker"],
        vec![
            AgentSpec::leader("worker").unwrap(),
            AgentSpec::from_uri(&address, "worker").unwrap(),
        ],
    )
    .unwrap();
    let independent = PgPoolOptions::new()
        .max_connections(3)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let cluster = Cluster::connect(pool, options.clone()).await.unwrap();
    let reader = Cluster::connect(independent.clone(), options)
        .await
        .unwrap();
    let first = cluster.register("first", &["worker"]).await.unwrap();
    let second = reader.register("second", &["worker"]).await.unwrap();
    let leadership = cluster.acquire_leadership(&first).await.unwrap().unwrap();
    let original = cluster.acquire(&first, &address).await.unwrap().unwrap();
    assert_eq!(original.agent().as_bytes(), address.as_bytes());
    let observed = reader.assignments(2).await.unwrap();
    let assignment = observed.iter().find(|row| row.agent == address).unwrap();
    assert_eq!(
        (assignment.owner, assignment.epoch, assignment.live),
        (Some(first.instance()), original.epoch(), true)
    );
    assert!(reader.acquire(&second, &address).await.unwrap().is_none());

    cluster
        .pause_agent_if_owned(&leadership, &original)
        .await
        .unwrap();
    assert_eq!(
        reader.paused_agent_epoch(&address).await.unwrap(),
        Some(original.epoch())
    );
    assert!(matches!(
        cluster.renew(&original).await,
        Err(ClusterError::StaleLease)
    ));
    cluster.leave(&first).await.unwrap();
    let successor = reader.acquire_leadership(&second).await.unwrap().unwrap();
    assert!(reader.acquire(&second, &address).await.unwrap().is_none());
    assert!(matches!(
        cluster.resume_agent(&leadership, &address).await,
        Err(ClusterError::StaleLease)
    ));

    reader.resume_agent(&successor, &address).await.unwrap();
    assert_eq!(cluster.paused_agent_epoch(&address).await.unwrap(), None);
    assert!(
        !cluster
            .assignments(2)
            .await
            .unwrap()
            .iter()
            .find(|row| row.agent == address)
            .unwrap()
            .live
    );
    let fresh = reader.acquire(&second, &address).await.unwrap().unwrap();
    assert_eq!(
        (fresh.agent(), fresh.owner(), fresh.epoch()),
        (address.as_str(), second.instance(), original.epoch() + 1)
    );
    reader.leave(&second).await.unwrap();
    independent.close().await;
    eprintln!(
        "500-byte assignment and its hold round-tripped across independent pools and leadership succession; clearing the hold required a new fence"
    );
}
