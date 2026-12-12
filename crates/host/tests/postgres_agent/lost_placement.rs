use super::*;
use raddle_postgres::{Error, cluster::NodeIdentity};
use tokio::time::timeout;
use uuid::Uuid;

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn live_owner_joins_before_repair_and_only_the_new_generation_commits(pool: PgPool) {
    let wait = Duration::from_secs(10);
    sqlx::query("CREATE TABLE effects(owner uuid, generation bigint)")
        .execute(&pool)
        .await
        .unwrap();
    let cluster = coordinator(pool.clone()).await;
    let logical = Uuid::new_v4();
    let identity = NodeIdentity::new(logical, "dbcontrol://worker", "1.0").unwrap();
    let owner = cluster
        .register_identified(&identity, "owner", &["worker"])
        .await
        .unwrap();
    let observer = cluster.register("observer", &["worker"]).await.unwrap();
    let leader = cluster
        .acquire_leadership(&observer)
        .await
        .unwrap()
        .unwrap();
    cluster
        .set_agent_pin(&leader, "cleanup", Some(logical))
        .await
        .unwrap();
    let original = cluster.acquire(&owner, "cleanup").await.unwrap().unwrap();
    let mut first = Host::new(wait).unwrap();
    let ready = Arc::new(Notify::new());
    let stopping = Arc::new(Notify::new());
    let finish = Arc::new(Notify::new());
    let registration = first
        .postgres_agent(cluster.clone(), original.clone(), {
            let (ready, stopping, finish) = (ready.clone(), stopping.clone(), finish.clone());
            move |mut context, _| {
                let (ready, stopping, finish) = (ready.clone(), stopping.clone(), finish.clone());
                async move {
                    context.set_ready(true);
                    ready.notify_one();
                    context.cancelled().await;
                    stopping.notify_one();
                    finish.notified().await;
                    Ok(())
                }
            }
        })
        .unwrap();
    let run = tokio::spawn(first.run());
    timeout(wait, ready.notified()).await.unwrap();
    assert!(
        registration
            .restore_lost_assignment(wait)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        sqlx::query(
            "DELETE FROM raddle_cluster_agents WHERE namespace='hosted' AND name='cleanup'"
        )
        .execute(&pool)
        .await
        .unwrap()
        .rows_affected(),
        1
    );
    let seed = sqlx::query(
        "INSERT INTO raddle_cluster_agents(namespace,name,required_role)
        VALUES('hosted','cleanup','worker') ON CONFLICT DO NOTHING",
    )
    .execute(&pool)
    .await
    .unwrap_err();
    assert_eq!(
        seed.as_database_error().unwrap().code().as_deref(),
        Some("23514")
    );
    let reader = coordinator(pool.clone()).await;
    let repair = registration.restore_lost_assignment(wait);
    tokio::pin!(repair);
    tokio::select! {
        result = &mut repair => panic!("repair returned before task exit: {result:?}"),
        _ = stopping.notified() => {}
    }
    assert!(
        reader
            .assignments(8)
            .await
            .unwrap()
            .iter()
            .all(|a| a.agent != "cleanup")
    );
    assert!(
        reader
            .acquire(&observer, "cleanup")
            .await
            .unwrap()
            .is_none()
    );
    assert!(reader.acquire(&owner, "cleanup").await.unwrap().is_none());
    finish.notify_one();
    let fresh = repair.await.unwrap().unwrap();
    timeout(wait, run).await.unwrap().unwrap().unwrap();
    assert_eq!(
        (fresh.owner(), fresh.epoch()),
        (owner.instance(), original.epoch() + 1)
    );
    assert_eq!(reader.agent_pin("cleanup").await.unwrap(), Some(logical));
    assert!(
        registration
            .restore_lost_assignment(wait)
            .await
            .unwrap()
            .is_none()
    );
    let mut stale = Scope::enroll(pool.begin().await.unwrap());
    sqlx::query("INSERT INTO effects VALUES ($1,$2)")
        .bind(original.owner())
        .bind(original.epoch())
        .execute(stale.connection())
        .await
        .unwrap();
    assert!(matches!(
        stale.enforce_agent(&cluster, &original).await,
        Err(ClusterError::StaleLease)
    ));
    assert!(matches!(
        stale.commit(Utc::now()).await,
        Err(Error::RollbackOnly)
    ));

    let mut replacement = Host::new(wait).unwrap();
    replacement
        .postgres_agent(cluster.clone(), fresh.clone(), {
            let (pool, cluster) = (pool.clone(), cluster.clone());
            move |_, lease| {
                let (pool, cluster) = (pool.clone(), cluster.clone());
                async move {
                    let mut scope = Scope::enroll(pool.begin().await.unwrap());
                    scope.enforce_agent(&cluster, &lease).await.unwrap();
                    sqlx::query("INSERT INTO effects VALUES ($1,$2)")
                        .bind(lease.owner())
                        .bind(lease.epoch())
                        .execute(scope.connection())
                        .await
                        .unwrap();
                    scope.commit(Utc::now()).await.unwrap();
                    Ok(())
                }
            }
        })
        .unwrap();
    timeout(wait, replacement.run()).await.unwrap().unwrap();
    let row = reader
        .assignments(8)
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.agent == "cleanup")
        .unwrap();
    assert!(row.live);
    let effects: Vec<(Uuid, i64)> = sqlx::query_as("SELECT owner,generation FROM effects")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(effects, [(row.owner.unwrap(), row.epoch)]);
    assert_eq!(effects, [(fresh.owner(), fresh.epoch())]);
}
