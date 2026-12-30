use super::*;
use raddle_postgres::ExclusiveInbox;
use raddle_postgres::cluster::{AgentSpec, Cluster, ClusterError, ClusterOptions, Lease};

const FIRST: &str = "global-orders1";
const OTHER: &str = "global-orders2";

async fn setup(pool: &PgPool) -> (Cluster, Lease, Lease) {
    sqlx::query("CREATE TABLE business(value integer PRIMARY KEY,tenant text NOT NULL)")
        .execute(pool)
        .await
        .unwrap();
    let options = ClusterOptions::new(
        "assigned",
        &["worker"],
        vec![
            AgentSpec::exclusive_inbox(FIRST, "worker").unwrap(),
            AgentSpec::exclusive_inbox(OTHER, "worker").unwrap(),
        ],
    )
    .unwrap();
    let cluster = Cluster::connect(pool.clone(), options).await.unwrap();
    let node = cluster.register("owner", &["worker"]).await.unwrap();
    let acquire = async |name: &str| {
        let agent = ExclusiveInbox::agent_name(name).unwrap();
        cluster.acquire(&node, &agent).await.unwrap().unwrap()
    };
    let first = acquire(FIRST).await;
    let other = acquire(OTHER).await;
    (cluster, first, other)
}

fn inbox(store: &Store, destination: &str) -> ExclusiveInbox {
    worker(store, &[destination])
        .into_exclusive_inbox("a", destination)
        .unwrap()
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn stale_and_wrong_assignments_cannot_recover_or_claim(pool: PgPool) {
    let (cluster, first, other) = setup(&pool).await;
    let store = Store::new(pool.clone());
    let id = stage(&store, "a", EXCLUSIVE, FIRST, Utc::now(), 1, false).await;
    let next = stage(&store, "a", EXCLUSIVE, FIRST, Utc::now(), 2, false).await;
    let mut listener = inbox(&store, FIRST);
    sqlx::query(
        "UPDATE raddle_jobs SET status='active',owner=$2,attempts=1,generation=1,
         lease_until=now()-interval '1 second' WHERE id=$1",
    )
    .bind(id)
    .bind(Uuid::new_v4())
    .execute(&pool)
    .await
    .unwrap();
    let before = jobs(&pool, &[id, next]).await;
    listener.set_accepting(false);
    assert!(!listener.poll_assigned(&cluster, &first, 1).await.unwrap());
    listener.set_accepting(true);
    cluster.release(&first).await.unwrap();
    let successor = cluster.register("successor", &["worker"]).await.unwrap();
    let lease = cluster
        .acquire(&successor, first.agent())
        .await
        .unwrap()
        .unwrap();
    for invalid in [&first, &other] {
        assert!(matches!(
            listener.poll_assigned(&cluster, invalid, 1).await,
            Err(Error::Cluster(ClusterError::StaleLease))
        ));
        assert_eq!(jobs(&pool, &[id, next]).await, before);
    }
    assert!(listener.poll_assigned(&cluster, &lease, 1).await.unwrap());
    assert_eq!(
        jobs(&pool, &[id, next]).await,
        vec![
            ("completed".into(), 2, 2, None),
            ("ready".into(), 0, 0, None),
        ]
    );
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn assigned_handler_drains_while_sibling_assignment_progresses(pool: PgPool) {
    let (cluster, first, other) = setup(&pool).await;
    let store = Store::new(pool.clone());
    let first_id = stage(&store, "a", EXCLUSIVE, FIRST, Utc::now(), 1, false).await;
    let next = stage(&store, "a", EXCLUSIVE, FIRST, Utc::now(), 2, false).await;
    let sibling = stage(&store, "a", EXCLUSIVE, OTHER, Utc::now(), 3, false).await;
    let finish = Arc::new(Notify::new());
    let mut owner = Worker::new(store.clone(), RetryPolicy::default());
    let gate = finish.clone();
    let started = Arc::new(Notify::new());
    let signal = started.clone();
    owner
        .handle::<Work, _>(FIRST, Codecs::default(), move |_, _| {
            let gate = gate.clone();
            let signal = signal.clone();
            Box::pin(async move {
                signal.notify_one();
                gate.notified().await;
                Ok(())
            })
        })
        .unwrap();
    let mut active = owner.into_exclusive_inbox("a", FIRST).unwrap();
    let mut contender = inbox(&store, FIRST);
    let mut neighbor = inbox(&store, OTHER);
    let drive = async {
        started.notified().await;
        assert!(!contender.poll_assigned(&cluster, &first, 1).await.unwrap());
        cluster.renew(&other).await.unwrap();
        assert!(neighbor.poll_assigned(&cluster, &other, 1).await.unwrap());
        let rows = jobs(&pool, &[first_id, next, sibling]).await;
        assert_eq!(rows[0].0, "active");
        assert_eq!(rows[1], ("ready".into(), 0, 0, None));
        assert_eq!(rows[2], ("completed".into(), 1, 1, None));
        finish.notify_one();
    };
    tokio::time::timeout(WAIT, async {
        let (processed, ()) = tokio::join!(active.poll_assigned(&cluster, &first, 1), drive);
        assert!(processed.unwrap());
    })
    .await
    .unwrap();
    assert!(contender.poll_assigned(&cluster, &first, 1).await.unwrap());
    assert_eq!(
        jobs(&pool, &[first_id, next]).await,
        vec![("completed".into(), 1, 1, None); 2]
    );
}
