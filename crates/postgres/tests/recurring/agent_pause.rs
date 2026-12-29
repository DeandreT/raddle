use super::*;
use raddle_postgres::{
    CronExecutionPath, ScheduleState,
    cluster::{AgentSpec, Cluster, ClusterOptions, Lease, Node},
};

const AGENT: &str = "timer.rollup";

async fn observe(store: &Store, key: &ScheduleKey) -> ScheduleState {
    store.recurring_state(key).await.unwrap().unwrap()
}

fn definition(key: &ScheduleKey) -> RecurringSchedule {
    let after = Utc::now() + TimeDelta::hours(1);
    RecurringSchedule::cron(
        key.clone(),
        after,
        CronSchedule::new("*/5 * * * * *", None).unwrap(),
        &Tick(7),
        &[Delivery::new(DeliveryKind::Local, "ticks", after)],
    )
    .unwrap()
}

async fn adopt(
    pool: &PgPool,
    store: &Store,
    key: &ScheduleKey,
    namespace: &str,
) -> (Cluster, Node, Lease, Lease) {
    let options = ClusterOptions::new(
        namespace,
        &["worker"],
        vec![
            AgentSpec::leader("worker").unwrap(),
            AgentSpec::new(AGENT, "worker").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(
        Duration::from_secs(120),
        Duration::from_secs(90),
        Duration::from_secs(10),
    )
    .unwrap();
    let cluster = Cluster::connect(pool.clone(), options).await.unwrap();
    let operator = cluster.register("operator", &["worker"]).await.unwrap();
    let node = cluster.register("worker", &["worker"]).await.unwrap();
    let leader = cluster
        .acquire_leadership(&operator)
        .await
        .unwrap()
        .unwrap();
    let lease = cluster.acquire(&node, AGENT).await.unwrap().unwrap();
    register(store, &definition(key).prescheduled().unwrap()).await;
    store
        .adopt_recurring_timer(key, &cluster, &lease)
        .await
        .unwrap();
    (cluster, node, leader, lease)
}

async fn refused(store: &Store, key: &ScheduleKey) {
    let mut request = store.begin().await.unwrap();
    assert!(matches!(
        request.trigger_recurring(key).await,
        Err(Error::SchedulePaused)
    ));
    request.rollback().await.unwrap();
    let mut direct = store.begin().await.unwrap();
    assert!(matches!(
        direct.stage_manual_cron_occurrence(key).await,
        Err(Error::SchedulePaused)
    ));
    direct.rollback().await.unwrap();
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn agent_pause_preserves_manual_identity_and_is_scoped_to_the_bound_namespace(pool: PgPool) {
    let store = Store::new(pool.clone());
    let scheduler = RecurringScheduler::new(store.clone());
    let a = key("north", "rollup");
    let b = key("south", "rollup");
    let scheduled = key("west", "rollup");
    let (cluster, node, leader, lease) = adopt(&pool, &store, &a, "alpha").await;
    let (_, peer, _, _) = adopt(&pool, &store, &b, "beta").await;
    register(&store, &definition(&scheduled)).await;
    let state = observe(&store, &a).await;
    assert_eq!(state.execution_path, CronExecutionPath::Timer);
    assert_eq!(state.timer_namespace.as_deref(), Some("alpha"));
    assert_eq!(state.timer_agent.as_deref(), Some(AGENT));
    assert_eq!(state.timer_owner, Some(node.instance()));
    let mut scope = store.begin().await.unwrap();
    assert!(scope.trigger_recurring(&a).await.unwrap());
    scope.commit(Utc::now()).await.unwrap();
    let pending =
        "SELECT trigger_requested_at,trigger_id FROM raddle_recurring WHERE tenant='north'";
    let original: (DateTime<Utc>, Uuid) = sqlx::query_as(pending).fetch_one(&pool).await.unwrap();

    cluster.pause_agent(&leader, AGENT).await.unwrap();
    let state = observe(&store, &a).await;
    assert!(state.paused && state.agent_paused);
    assert_eq!(state.paused_at, None);
    assert_eq!(state.next_due, None);
    assert_eq!(state.timer_agent.as_deref(), Some(AGENT));
    assert_eq!(state.timer_owner, None);
    assert_eq!(state.trigger_requested_at, Some(original.0));
    refused(&store, &a).await;
    assert_eq!(scheduler.run_once(1, 1).await.unwrap().schedules, 0);
    assert!(envelopes(&pool).await.is_empty());
    let peer_state = observe(&store, &b).await;
    assert_eq!(peer_state.timer_namespace.as_deref(), Some("beta"));
    assert_eq!(peer_state.timer_owner, Some(peer.instance()));
    assert!(!peer_state.paused && peer_state.next_due.is_some());
    let plain = observe(&store, &scheduled).await;
    assert_eq!(plain.execution_path, CronExecutionPath::ScheduledMessages);
    assert!(plain.timer_namespace.is_none() && plain.timer_owner.is_none() && !plain.paused);
    let mut scope = store.begin().await.unwrap();
    assert!(scope.trigger_recurring(&b).await.unwrap());
    assert_eq!(
        scope
            .stage_manual_cron_occurrence(&scheduled)
            .await
            .unwrap()
            .len(),
        1
    );
    scope.commit(Utc::now()).await.unwrap();
    assert_eq!(scheduler.run_once(1, 1).await.unwrap().occurrences, 1);
    assert_eq!(envelopes(&pool).await.len(), 2);

    let mut scope = store.begin().await.unwrap();
    assert!(scope.pause_recurring(&a).await.unwrap());
    scope.commit(Utc::now()).await.unwrap();
    let both = observe(&store, &a).await;
    assert!(both.agent_paused && both.paused_at.is_some());
    cluster.resume_agent(&leader, AGENT).await.unwrap();
    let row_only = observe(&store, &a).await;
    assert!(row_only.paused && !row_only.agent_paused);
    assert_eq!(row_only.paused_at, both.paused_at);
    assert_eq!(row_only.timer_owner, None);
    assert_eq!(row_only.next_due, None);
    refused(&store, &a).await;
    let mut scope = store.begin().await.unwrap();
    assert!(scope.resume_recurring(&a).await.unwrap());
    scope.commit(Utc::now()).await.unwrap();
    let resumed = observe(&store, &a).await;
    assert!(!resumed.paused && resumed.next_due.is_some());
    assert_eq!(resumed.timer_owner, None);
    assert_eq!(resumed.timer_agent.as_deref(), Some(AGENT));
    let retained: (DateTime<Utc>, Uuid) = sqlx::query_as(pending).fetch_one(&pool).await.unwrap();
    assert_eq!(retained, original);
    assert_eq!(scheduler.run_once(1, 1).await.unwrap().occurrences, 1);
    assert_eq!(scheduler.run_once(1, 1).await.unwrap().schedules, 0);
    let jobs = envelopes(&pool).await;
    assert_eq!(jobs.len(), 3);
    let manual = jobs.iter().find(|job| job.id() == original.1).unwrap();
    assert_eq!(manual.created_at(), original.0);
    assert!(observe(&store, &a).await.trigger_requested_at.is_none());
    let reacquired = cluster.acquire(&node, AGENT).await.unwrap().unwrap();
    assert!(reacquired.epoch() > lease.epoch());
    assert_eq!(observe(&store, &a).await.timer_owner, Some(node.instance()));
    cluster.pause_agent(&leader, AGENT).await.unwrap();
    refused(&store, &a).await;
    assert!(observe(&store, &a).await.trigger_requested_at.is_none());
    let mut cancel = store.begin().await.unwrap();
    assert!(cancel.cancel_recurring(&a).await.unwrap());
    cancel.commit(Utc::now()).await.unwrap();
    let mut request = store.begin().await.unwrap();
    assert!(matches!(
        request.trigger_recurring(&a).await,
        Err(Error::ScheduleCancelled)
    ));
    request.rollback().await.unwrap();
    cluster.resume_agent(&leader, AGENT).await.unwrap();
    assert_eq!(scheduler.run_once(1, 1).await.unwrap().schedules, 0);
    assert_eq!(envelopes(&pool).await.len(), 3);
}

#[sqlx::test(migrations = "./migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn manual_poll_defers_a_fenced_agent_and_expired_assignments_are_not_owners(pool: PgPool) {
    let store = Store::new(pool.clone());
    let scheduler = RecurringScheduler::new(store.clone());
    let later = key("south", "rollup");
    let key = key("north", "rollup");
    let (cluster, node, _, lease) = adopt(&pool, &store, &key, "alpha").await;
    adopt(&pool, &store, &later, "beta").await;
    let mut scope = store.begin().await.unwrap();
    assert!(scope.trigger_recurring(&key).await.unwrap());
    assert!(scope.trigger_recurring(&later).await.unwrap());
    scope.commit(Utc::now()).await.unwrap();
    let requests: Vec<(DateTime<Utc>, Uuid)> = sqlx::query_as(
        "SELECT trigger_requested_at,trigger_id FROM raddle_recurring ORDER BY tenant",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    let [first, second] = requests.as_slice() else {
        panic!("expected both requests")
    };
    assert!(first.0 < second.0);
    let mut fenced = store.begin().await.unwrap();
    fenced.enforce_agent(&cluster, &lease).await.unwrap();
    // Fenced operations take the agent before the schedule. Manual admission
    // in the opposite order must never wait while holding the schedule.
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut scope = store.begin().await.unwrap();
        assert!(matches!(scope.stage_manual_cron_occurrence(&key).await,
            Err(Error::Database(sqlx::Error::Database(e))) if e.code().as_deref() == Some("55P03")));
        scope.rollback().await.unwrap();
        let page = scheduler.run_once(1, 1).await.unwrap();
        assert!(page.failures.is_empty());
        assert_eq!((page.schedules, page.occurrences), (1, 1));
        let jobs = envelopes(&pool).await;
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].id(), second.1);
        assert_eq!(observe(&store, &key).await.trigger_requested_at, Some(first.0));
        assert_eq!(scheduler.run_once(1, 1).await.unwrap().schedules, 0);
        assert!(fenced.pause_recurring(&key).await.unwrap());
    }).await.unwrap();
    fenced.rollback().await.unwrap();
    assert_eq!(scheduler.run_once(1, 1).await.unwrap().occurrences, 1);
    assert_eq!(scheduler.run_once(1, 1).await.unwrap().schedules, 0);
    let jobs = envelopes(&pool).await;
    assert_eq!(jobs.len(), 2);
    assert_eq!((jobs[0].created_at(), jobs[0].id()), *first);
    assert_eq!(jobs[1].id(), second.1);

    sqlx::query(
        "UPDATE raddle_cluster_agents SET lease_until=clock_timestamp()-interval '1 second'
                 WHERE namespace='alpha' AND name=$1",
    )
    .bind(AGENT)
    .execute(&pool)
    .await
    .unwrap();
    let expired = observe(&store, &key).await;
    assert_eq!(expired.timer_owner, None);
    assert!(!expired.paused && expired.next_due.is_some());
    let renewed = cluster.acquire(&node, AGENT).await.unwrap().unwrap();
    assert_eq!(
        observe(&store, &key).await.timer_owner,
        Some(renewed.owner())
    );
    sqlx::query(
        "UPDATE raddle_cluster_members SET expires_at=clock_timestamp()-interval '1 second'
                 WHERE namespace='alpha' AND instance=$1",
    )
    .bind(node.instance())
    .execute(&pool)
    .await
    .unwrap();
    let departed = observe(&store, &key).await;
    assert_eq!(departed.timer_owner, None);
    assert_eq!(departed.timer_agent.as_deref(), Some(AGENT));
    assert!(!departed.paused);
}
