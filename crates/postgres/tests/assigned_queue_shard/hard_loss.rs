use std::io::{BufRead, BufReader};
use std::os::unix::process::ExitStatusExt;
use std::process::{Child, Command, Stdio};

use sqlx::ConnectOptions;
use tokio::sync::mpsc;

use super::*;

const DB_ENV: &str = "RADDLE_ASSIGNED_SHARD_LOSS_DB";

struct ChildProvider(Child);

impl Drop for ChildProvider {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

#[tokio::test]
#[ignore = "child of the disposable PostgreSQL hard-loss fixture"]
async fn assigned_shard_loss_child() {
    let Ok(url) = std::env::var(DB_ENV) else {
        return;
    };
    let parent_pool = PgPool::connect(&url).await.unwrap();
    let pool = connect(&parent_pool).await;
    let topology = shards();
    let sample = order(1, "same");
    let slot = topology.slot_for(TENANT, Some(&GroupId::new("same")), &sample);
    let shard = &topology.shards()[slot];
    let options = options(&topology, 12);
    let (cluster, node) = member(&pool, &options, "owner").await;
    let leadership = cluster.acquire_leadership(&node).await.unwrap().unwrap();
    let lease = cluster
        .acquire_for_start(&leadership, &node, shard.agent())
        .await
        .unwrap()
        .unwrap();
    let mut receiver = attach(&pool, &cluster, shard, &lease, Handler::ProcessLoss).await;
    receiver.poll(Utc::now(), 8).await.unwrap();
    panic!("provider exited before the parent killed it inside the transaction");
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL and an owned child process"]
async fn hard_loss_recovers_the_original_before_its_same_shard_follower(pool: PgPool) {
    let topology = shards();
    initialize(&pool, &topology).await;
    let first = order(1, "same");
    let follower = order(2, "same");
    let slot = topology.slot_for(TENANT, Some(&GroupId::new("same")), &first);
    let shard = &topology.shards()[slot];
    publish(&pool, &topology, &[&first, &follower]).await;
    assert_eq!(
        transport(&pool, shard).await,
        [first.to_vec().unwrap(), follower.to_vec().unwrap()]
    );

    let mut child = ChildProvider(
        Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "lifecycle::hard_loss::assigned_shard_loss_child",
                "--ignored",
                "--nocapture",
            ])
            .env(DB_ENV, pool.connect_options().to_url_lossy().as_str())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let stdout = child.0.stdout.take().unwrap();
    let expected = format!("uncommitted-shard-effect {}", first.id());
    let (lines, mut output) = mpsc::unbounded_channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if lines.send(line).is_err() {
                return;
            }
        }
    });
    timeout(WAIT, async {
        while let Some(line) = output.recv().await {
            if line == expected {
                return;
            }
        }
        panic!("provider never reached the original's uncommitted effect");
    })
    .await
    .unwrap();
    assert!(effects(&pool).await.is_empty());
    assert!(transport(&pool, shard).await.is_empty());
    assert_eq!(custody(&pool, first.id()).await, ("active".into(), 1, 1));
    assert_eq!(custody(&pool, follower.id()).await, ("ready".into(), 0, 0));
    child.0.kill().unwrap();
    assert_eq!(child.0.wait().unwrap().signal(), Some(9));
    reader.join().unwrap();

    let next_pool = connect(&pool).await;
    let options = options(&topology, 12);
    let (cluster, next) = member(&next_pool, &options, "successor").await;
    let assignment = cluster
        .assignments(8)
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.agent == shard.agent())
        .unwrap();
    let former = assignment.owner.unwrap();
    assert!(assignment.live && effects(&pool).await.is_empty());
    assert!(cluster.acquire_leadership(&next).await.unwrap().is_none());
    // Await both original deadlines while keeping only the standby alive.
    // Its membership can expire before the abandoned job claim.
    let seconds: f64 = sqlx::query_scalar(
        "SELECT GREATEST(0, EXTRACT(EPOCH FROM
             GREATEST(m.expires_at, j.lease_until) - clock_timestamp()))::float8
         FROM raddle_cluster_members m CROSS JOIN raddle_jobs j
         WHERE m.namespace=$1 AND m.instance=$2 AND j.tenant=$3 AND j.message_id=$4",
    )
    .bind(next.namespace())
    .bind(former)
    .bind(TENANT)
    .bind(first.id())
    .fetch_one(&pool)
    .await
    .unwrap();
    let old_leases_expired = sleep(Duration::from_secs_f64(seconds) + Duration::from_millis(50));
    tokio::pin!(old_leases_expired);
    let mut keep_alive = tokio::time::interval(Duration::from_secs(3));
    loop {
        tokio::select! {
            () = &mut old_leases_expired => break,
            _ = keep_alive.tick() => cluster.heartbeat(&next).await.unwrap(),
        }
    }
    cluster.heartbeat(&next).await.unwrap();
    let leadership = cluster.acquire_leadership(&next).await.unwrap().unwrap();
    let lease = cluster
        .acquire_for_start(&leadership, &next, shard.agent())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (lease.owner(), lease.epoch()),
        (next.instance(), assignment.epoch + 1)
    );
    let mut receiver = attach(&next_pool, &cluster, shard, &lease, Handler::Normal).await;
    assert_eq!(
        receiver.poll(Utc::now(), 8).await.unwrap(),
        ShardPoll {
            admitted: 0,
            processed: true
        }
    );
    assert_eq!(effects(&pool).await, [effect(1, &lease, &first)]);
    assert_eq!(custody(&pool, follower.id()).await, ("ready".into(), 0, 0));
    assert_eq!(
        receiver.poll(Utc::now(), 8).await.unwrap(),
        ShardPoll {
            admitted: 0,
            processed: true
        }
    );
    assert_eq!(
        effects(&pool).await,
        [effect(1, &lease, &first), effect(2, &lease, &follower)]
    );
    assert_eq!(custody(&pool, first.id()).await, ("completed".into(), 2, 2));
    assert_eq!(
        custody(&pool, follower.id()).await,
        ("completed".into(), 1, 1)
    );
    receiver.close().await.unwrap();
    cluster.leave(&next).await.unwrap();
}
