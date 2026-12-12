use super::*;
use raddle_host::{PostgresAgentHandle, ServiceState};
use raddle_postgres::cluster::Lease;
use tokio::sync::mpsc;
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(15);

fn register(
    host: &mut Host,
    cluster: &Cluster,
    lease: &Lease,
    started: &mpsc::UnboundedSender<Lease>,
) -> PostgresAgentHandle {
    let started = started.clone();
    host.postgres_agent(cluster.clone(), lease.clone(), move |mut context, lease| {
        let started = started.clone();
        async move {
            context.set_ready(true);
            started.send(lease).unwrap();
            context.cancelled().await;
            Ok(())
        }
    })
    .unwrap()
}

async fn commit(pool: &PgPool, cluster: &Cluster, lease: &Lease) {
    let mut scope = Scope::enroll(pool.begin().await.unwrap());
    scope.enforce_agent(cluster, lease).await.unwrap();
    sqlx::query("INSERT INTO effects VALUES ($1,$2,$3)")
        .bind(lease.agent())
        .bind(lease.owner())
        .bind(lease.epoch())
        .execute(scope.connection())
        .await
        .unwrap();
    scope.commit(Utc::now()).await.unwrap();
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn follower_joins_only_its_superseded_copy(pool: PgPool) {
    sqlx::query("CREATE TABLE effects(agent text PRIMARY KEY, owner uuid, epoch bigint)")
        .execute(&pool)
        .await
        .unwrap();
    let cluster = coordinator(pool.clone()).await;
    let peer = coordinator(pool.clone()).await;
    let follower = cluster.register("follower", &["worker"]).await.unwrap();
    let member = peer.register("peer", &["worker"]).await.unwrap();
    let leader = peer.acquire_leadership(&member).await.unwrap().unwrap();
    let old = cluster
        .acquire(&follower, "cleanup")
        .await
        .unwrap()
        .unwrap();
    let sibling = cluster
        .acquire(&follower, "scheduler")
        .await
        .unwrap()
        .unwrap();
    let (ready, mut started) = mpsc::unbounded_channel();
    let mut local = Host::new(WAIT).unwrap();
    let surplus = register(&mut local, &cluster, &old, &ready);
    let healthy = register(&mut local, &cluster, &sibling, &ready);
    let local_handle = local.handle();
    let local_run = tokio::spawn(local.run());
    for _ in 0..2 {
        timeout(WAIT, started.recv()).await.unwrap().unwrap();
    }
    assert!(!surplus.join_surplus(WAIT).await.unwrap());
    // Arrange an untracked copy: a DB release alone does not stop its task.
    cluster.release(&old).await.unwrap();
    assert!(!surplus.join_surplus(WAIT).await.unwrap());
    let current = peer.acquire(&member, "cleanup").await.unwrap().unwrap();
    assert_eq!(current.epoch(), old.epoch() + 1);
    let mut remote = Host::new(WAIT).unwrap();
    let owner = register(&mut remote, &peer, &current, &ready);
    let remote_handle = remote.handle();
    let remote_run = tokio::spawn(remote.run());
    let live = timeout(WAIT, started.recv()).await.unwrap().unwrap();
    assert_eq!(
        (live.owner(), live.epoch()),
        (member.instance(), current.epoch())
    );
    let ready_on = |host: &raddle_host::HostHandle, name: &str| {
        host.snapshot()
            .services
            .iter()
            .any(|s| s.name == name && s.state == ServiceState::Ready)
    };
    assert!(ready_on(&local_handle, "cleanup") && ready_on(&remote_handle, "cleanup"));
    assert!(surplus.join_surplus(WAIT).await.unwrap());
    for handle in [&surplus, &healthy, &owner] {
        assert!(!handle.join_surplus(WAIT).await.unwrap());
    }
    assert!(!ready_on(&local_handle, "cleanup"));
    assert!(ready_on(&local_handle, "scheduler") && ready_on(&remote_handle, "cleanup"));
    let mut stale = Scope::enroll(pool.begin().await.unwrap());
    assert!(matches!(
        stale.enforce_agent(&cluster, &old).await,
        Err(ClusterError::StaleLease)
    ));
    stale.rollback().await.unwrap();
    commit(&pool, &peer, &current).await;
    commit(&pool, &cluster, &sibling).await;
    peer.renew(&leader).await.unwrap();
    let matches: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM effects e JOIN raddle_cluster_agents a ON a.namespace='hosted'
         AND a.name=e.agent AND a.owner=e.owner AND a.epoch=e.epoch",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(matches, 2);
    assert!(started.try_recv().is_err());
    local_handle.shutdown();
    remote_handle.shutdown();
    timeout(WAIT, local_run).await.unwrap().unwrap().unwrap();
    timeout(WAIT, remote_run).await.unwrap().unwrap().unwrap();
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn joined_task_can_be_registered_again_only_while_its_assignment_is_live(pool: PgPool) {
    let cluster = coordinator(pool).await;
    let member = cluster.register("member", &["worker"]).await.unwrap();
    let lease = cluster.acquire(&member, "cleanup").await.unwrap().unwrap();
    let (ready, mut started) = mpsc::unbounded_channel();
    // The first factory returns on its own, without a shutdown or lease release.
    let mut first = Host::new(WAIT).unwrap();
    first
        .postgres_agent(cluster.clone(), lease.clone(), {
            let ready = ready.clone();
            move |mut context, actual| {
                let ready = ready.clone();
                async move {
                    context.set_ready(true);
                    ready.send(actual).unwrap();
                    Ok(())
                }
            }
        })
        .unwrap();
    timeout(WAIT, first.run()).await.unwrap().unwrap();
    let prior = started.try_recv().unwrap();
    let row = cluster
        .assignments(8)
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.agent == "cleanup")
        .unwrap();
    assert!(row.live);
    assert_eq!((row.owner, row.epoch), (Some(prior.owner()), prior.epoch()));
    // Register only after the join. Host renews the exact lease before entry.
    let mut host = Host::new(WAIT).unwrap();
    register(&mut host, &cluster, &lease, &ready);
    let handle = host.handle();
    let run = tokio::spawn(host.run());
    let actual = timeout(WAIT, started.recv()).await.unwrap().unwrap();
    assert_eq!(
        (actual.owner(), actual.epoch()),
        (member.instance(), lease.epoch())
    );
    handle.shutdown();
    timeout(WAIT, run).await.unwrap().unwrap().unwrap();
    cluster.release(&lease).await.unwrap();
    let newer = cluster.acquire(&member, "cleanup").await.unwrap().unwrap();
    assert_eq!(newer.epoch(), lease.epoch() + 1);
    let mut stale = Host::new(WAIT).unwrap();
    register(&mut stale, &cluster, &lease, &ready);
    timeout(WAIT, stale.run()).await.unwrap().unwrap();
    assert!(started.try_recv().is_err());
    cluster.renew(&newer).await.unwrap();
}
