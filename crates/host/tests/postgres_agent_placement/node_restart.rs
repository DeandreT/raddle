use std::{sync::Arc, time::Duration};

use raddle_host::{Host, PostgresAgentPlacement, ServiceState};
use raddle_postgres::cluster::{AgentSpec, ClusterError, ClusterOptions, NodeIdentity};
use sqlx::PgPool;
use tokio::{sync::mpsc, time::timeout};
use uuid::Uuid;

use super::{FixtureNode, StartGate, WAIT, assignment, state, stop};

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn reconciler_restores_named_work_after_stable_profile_restart(pool: PgPool) {
    const WORK: &str = "restore";
    sqlx::query(
        "CREATE TABLE effects(agent text, epoch bigint, owner uuid, PRIMARY KEY(agent,epoch))",
    )
    .execute(&pool)
    .await
    .unwrap();
    let options = ClusterOptions::new(
        "stable-restart",
        &["leader", "worker"],
        vec![
            AgentSpec::leader("leader").unwrap(),
            AgentSpec::new(WORK, "worker").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(Duration::from_secs(120), Duration::from_secs(90), WAIT)
    .unwrap();
    let leader = FixtureNode::new(&pool, &options, "leader", &["leader"]).await;
    let cluster = &leader.cluster;
    let logical = Uuid::new_v4();
    let identity = NodeIdentity::new(logical, "dbcontrol://stable-worker", "1.0").unwrap();
    let register = |label: &'static str| {
        let pool = pool.clone();
        let identity = &identity;
        async move {
            FixtureNode {
                pool,
                cluster: cluster.clone(),
                node: cluster
                    .register_identified(identity, label, &["worker"])
                    .await
                    .unwrap(),
            }
        }
    };
    let original = register("original").await;
    let original_record = cluster.node_record(logical).await.unwrap().unwrap();

    let (started, mut reports) = mpsc::unbounded_channel();
    let mut host = Host::new(WAIT).unwrap();
    let route = original.startable(&mut host, WORK, None, &started);
    let handle = host.handle();
    let running = tokio::spawn(host.run());
    let mut reconciler =
        PostgresAgentPlacement::new(cluster.clone(), leader.node.clone(), vec![route]);
    assert_eq!(reconciler.tick().await.unwrap().queued, 1);
    let old = timeout(WAIT, reports.recv()).await.unwrap().unwrap();
    assert_eq!((old.agent(), old.owner()), (WORK, original.node.instance()));

    // Join the old factory without graceful Cluster::leave, then let the
    // coordinator eject only this fixture's expired incarnation.
    handle.shutdown();
    timeout(WAIT, running).await.unwrap().unwrap().unwrap();
    let expired = sqlx::query(
        "UPDATE raddle_cluster_members SET expires_at=clock_timestamp()-interval '1 second'
         WHERE namespace=$1 AND instance=$2",
    )
    .bind(cluster.namespace())
    .bind(old.owner())
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(expired.rows_affected(), 1);
    assert_eq!(cluster.expire_dead(1).await.unwrap(), 1);
    let offline = cluster.node_record(logical).await.unwrap().unwrap();
    assert_eq!(
        (offline.number, offline.active_instance),
        (original_record.number, None)
    );
    assert!(matches!(
        cluster.renew(&old).await,
        Err(ClusterError::StaleLease)
    ));

    let replacement = register("replacement").await;
    let restarted = cluster.node_record(logical).await.unwrap().unwrap();
    assert_eq!(
        (restarted.number, restarted.active_instance),
        (original_record.number, Some(replacement.node.instance()))
    );
    assert_ne!(replacement.node.instance(), old.owner());
    let before = assignment(cluster, WORK).await;
    assert_eq!((before.epoch, before.live), (old.epoch(), false));

    let gate = Arc::new(StartGate::default());
    let mut host = Host::new(WAIT).unwrap();
    let route = replacement.startable(&mut host, WORK, Some(gate.clone()), &started);
    reconciler.register_route(route).unwrap();
    let host = replacement.spawn(host);
    let pass = reconciler.tick().await.unwrap();
    assert!(pass.leader && pass.unconfirmed.is_empty());
    assert_eq!(pass.queued, 1);
    timeout(WAIT, gate.entered.notified()).await.unwrap();
    let claimed = assignment(cluster, WORK).await;
    assert_eq!(
        (claimed.owner, claimed.epoch, claimed.live),
        (Some(replacement.node.instance()), old.epoch() + 1, true)
    );
    assert_eq!(state(&host.0, WORK), ServiceState::Starting);
    let effects = || {
        sqlx::query_as::<_, (i64, Uuid)>(
            "SELECT epoch,owner FROM effects WHERE agent=$1 ORDER BY epoch",
        )
        .bind(WORK)
        .fetch_all(&pool)
    };
    assert_eq!(effects().await.unwrap(), [(old.epoch(), old.owner())]);
    assert!(reports.try_recv().is_err());
    assert!(matches!(
        cluster.release(&old).await,
        Err(ClusterError::StaleLease)
    ));

    gate.finish.notify_one();
    let restored = timeout(WAIT, reports.recv()).await.unwrap().unwrap();
    assert_eq!(
        (restored.agent(), restored.owner(), restored.epoch()),
        (WORK, replacement.node.instance(), old.epoch() + 1)
    );
    assert_eq!(state(&host.0, WORK), ServiceState::Ready);
    assert_eq!(
        effects().await.unwrap(),
        [
            (old.epoch(), old.owner()),
            (restored.epoch(), restored.owner())
        ]
    );
    assert_eq!(reconciler.tick().await.unwrap().queued, 0);
    assert!(reports.try_recv().is_err());
    timeout(WAIT, stop(host)).await.unwrap();
    cluster.leave(&leader.node).await.unwrap();
}
