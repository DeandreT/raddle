use std::{collections::BTreeMap, time::Duration};

use raddle_host::{Host, PostgresAgentPlacement, ServiceState};
use raddle_postgres::cluster::{AgentSpec, ClusterOptions, LEADER_AGENT, Lease};
use sqlx::PgPool;
use tokio::{sync::mpsc, time::timeout};
use uuid::Uuid;

use super::{FixtureNode, assignment, state, stop};

const WAIT: Duration = Duration::from_secs(20);

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn live_join_balances_only_opted_in_factories_under_the_same_leader(pool: PgPool) {
    use std::sync::{Arc, Mutex};

    let names: Vec<_> = (0..12).map(|i| format!("work-{i:02}")).collect();
    let mut specs = vec![AgentSpec::leader("leader").unwrap()];
    specs.extend(
        names
            .iter()
            .map(|name| AgentSpec::new(name, "worker").unwrap()),
    );
    let roles = &["leader", "worker"];
    let options = ClusterOptions::new("live-join", roles, specs)
        .unwrap()
        .with_timing(Duration::from_secs(180), Duration::from_secs(120), WAIT)
        .unwrap();
    let original = FixtureNode::new(&pool, &options, "original", roles).await;
    let running = Arc::new(Mutex::new(BTreeMap::new()));
    let (ready, mut started) = mpsc::unbounded_channel();
    let register = |fixture: &FixtureNode, host: &mut Host, name: &str| {
        let (running, ready) = (running.clone(), ready.clone());
        let instance = fixture.node.instance();
        host.postgres_startable_agent(
            fixture.cluster.clone(),
            fixture.node.clone(),
            name,
            move |mut context, lease| {
                let (running, ready) = (running.clone(), ready.clone());
                async move {
                    assert_eq!(lease.owner(), instance);
                    let key = lease.agent().to_owned();
                    let generation = (instance, lease.epoch());
                    assert!(
                        running
                            .lock()
                            .unwrap()
                            .insert(key.clone(), generation)
                            .is_none()
                    );
                    context.set_ready(true);
                    ready.send(lease).unwrap();
                    context.cancelled().await;
                    assert_eq!(running.lock().unwrap().remove(&key), Some(generation));
                    Ok(())
                }
            },
        )
        .unwrap()
    };
    let mut host = Host::new(WAIT).unwrap();
    let routes = names
        .iter()
        .map(|name| register(&original, &mut host, name))
        .collect();
    let mut placement =
        PostgresAgentPlacement::new(original.cluster.clone(), original.node.clone(), routes);
    let first = original.spawn(host);
    let initial = timeout(WAIT, placement.tick()).await.unwrap().unwrap();
    assert!(initial.leader && initial.unconfirmed.is_empty());
    assert_eq!(initial.queued, names.len());
    let mut leases = BTreeMap::new();
    for _ in &names {
        let lease = timeout(WAIT, started.recv()).await.unwrap().unwrap();
        assert_eq!(
            (lease.owner(), lease.epoch()),
            (original.node.instance(), 1)
        );
        assert!(leases.insert(lease.agent().to_owned(), lease).is_none());
    }
    let leader = assignment(&original.cluster, LEADER_AGENT).await;
    assert_eq!(leader.owner, Some(original.node.instance()));
    let peer = FixtureNode::new(&pool, &options, "joined", roles).await;
    let mut host = Host::new(WAIT).unwrap();
    for name in &names {
        placement
            .register_route(register(&peer, &mut host, name))
            .unwrap();
    }
    let second = peer.spawn(host);
    // Vacancy placement alone must leave all live leases untouched.
    assert_eq!(placement.tick().await.unwrap().queued, 0);
    for name in &names[2..] {
        placement.balance_live_agent(name, WAIT).unwrap();
    }
    let moved = timeout(WAIT, placement.tick()).await.unwrap().unwrap();
    assert!(moved.leader && moved.relocation_unconfirmed.is_empty());
    assert_eq!((moved.queued, moved.relocated, moved.shed), (6, 6, 0));
    for _ in 0..6 {
        let lease = timeout(WAIT, started.recv()).await.unwrap().unwrap();
        assert_eq!((lease.owner(), lease.epoch()), (peer.node.instance(), 2));
    }
    let stable = placement.tick().await.unwrap();
    assert!(stable.leader && stable.relocation_unconfirmed.is_empty());
    assert_eq!(stable.queued, 0);
    let current = assignment(&peer.cluster, LEADER_AGENT).await;
    assert_eq!((current.owner, current.epoch), (leader.owner, leader.epoch));
    let mut transferred = 0;
    for (i, name) in names.iter().enumerate() {
        let row = assignment(&peer.cluster, name).await;
        assert!(row.live);
        let owner = row.owner.unwrap();
        assert_eq!(running.lock().unwrap()[name], (owner, row.epoch));
        if owner == peer.node.instance() {
            assert!(i >= 2);
            assert_eq!(row.epoch, 2);
            assert!(matches!(
                original.cluster.renew(&leases[name]).await,
                Err(super::ClusterError::StaleLease)
            ));
            transferred += 1;
        } else {
            assert_eq!((owner, row.epoch), (original.node.instance(), 1));
        }
    }
    assert_eq!(transferred, 6);
    assert!(started.try_recv().is_err());
    timeout(WAIT, stop(first)).await.unwrap();
    timeout(WAIT, stop(second)).await.unwrap();
    assert!(running.lock().unwrap().is_empty());
    original.pool.close().await;
    peer.pool.close().await;
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn balanced_vacancies_redistribute_after_ordinary_and_leader_departures(pool: PgPool) {
    let agents: Vec<String> = (0..12).map(|i| format!("work-{i:02}")).collect();
    let mut specs = vec![AgentSpec::leader("leader").unwrap()];
    specs.extend(
        agents
            .iter()
            .map(|name| AgentSpec::new(name, "worker").unwrap()),
    );
    let options = ClusterOptions::new("cohort-departures", &["leader", "worker"], specs)
        .unwrap()
        .with_timing(Duration::from_secs(180), Duration::from_secs(120), WAIT)
        .unwrap();
    let mut fixtures = Vec::new();
    for i in 0..4 {
        let roles: &[&str] = if i == 2 {
            &["worker"]
        } else {
            &["leader", "worker"]
        };
        fixtures.push(FixtureNode::new(&pool, &options, &format!("node-{i}"), roles).await);
    }
    let (ready, mut starts) = mpsc::unbounded_channel::<Lease>();
    let mut hosts = Vec::new();
    let mut routes = Vec::new();
    for fixture in &fixtures {
        let mut host = Host::new(WAIT).unwrap();
        routes.extend(agents.iter().map(|name| {
            let ready = ready.clone();
            host.postgres_startable_agent(
                fixture.cluster.clone(),
                fixture.node.clone(),
                name,
                move |mut context, lease| {
                    let ready = ready.clone();
                    async move {
                        context.set_ready(true);
                        ready.send(lease).unwrap();
                        context.cancelled().await;
                        Ok(())
                    }
                },
            )
            .unwrap()
        }));
        hosts.push(Some(fixture.spawn(host)));
    }
    let mut evaluators: Vec<_> = fixtures
        .iter()
        .map(|node| {
            PostgresAgentPlacement::new(node.cluster.clone(), node.node.clone(), routes.clone())
        })
        .collect();

    let mut previous = BTreeMap::<String, (Uuid, i64)>::new();
    for (departed, leader, leader_epoch, newly_started, expected_load) in [
        (None, 0, 1, 12, 3),
        (Some(2), 0, 1, 3, 4),
        (Some(0), 1, 2, 4, 6),
        (Some(1), 3, 3, 6, 12),
    ] {
        let departed = if let Some(index) = departed {
            timeout(WAIT, stop(hosts[index].take().unwrap()))
                .await
                .unwrap();
            Some(fixtures[index].node.instance())
        } else {
            None
        };
        let pass = timeout(WAIT, evaluators[leader].tick())
            .await
            .unwrap()
            .unwrap();
        assert!(pass.leader && pass.unconfirmed.is_empty());
        assert_eq!(pass.queued, newly_started);
        let cluster = &fixtures[leader].cluster;
        let row = assignment(cluster, LEADER_AGENT).await;
        assert_eq!(
            (row.owner, row.epoch),
            (Some(fixtures[leader].node.instance()), leader_epoch)
        );
        let mut activated = BTreeMap::new();
        for _ in 0..newly_started {
            let lease = timeout(WAIT, starts.recv()).await.unwrap().unwrap();
            assert!(
                activated
                    .insert(lease.agent().to_owned(), (lease.owner(), lease.epoch()))
                    .is_none()
            );
        }
        let mut current = BTreeMap::new();
        let mut load = BTreeMap::<Uuid, usize>::new();
        for row in cluster
            .assignments(32)
            .await
            .unwrap()
            .into_iter()
            .filter(|row| row.agent != LEADER_AGENT)
        {
            assert!(row.live);
            let owner = row.owner.unwrap();
            assert_ne!(Some(owner), departed);
            let index = fixtures
                .iter()
                .position(|fixture| fixture.node.instance() == owner)
                .unwrap();
            assert_eq!(
                state(&hosts[index].as_ref().unwrap().0, &row.agent),
                ServiceState::Ready
            );
            *load.entry(owner).or_default() += 1;
            match previous.get(&row.agent) {
                Some((old_owner, epoch)) if Some(*old_owner) != departed => {
                    assert_eq!((owner, row.epoch), (*old_owner, *epoch));
                    assert!(!activated.contains_key(&row.agent));
                }
                previous => {
                    let expected_epoch = previous.map_or(1, |(_, epoch)| epoch + 1);
                    assert_eq!(activated[&row.agent], (owner, expected_epoch));
                    assert_eq!(row.epoch, expected_epoch);
                }
            }
            current.insert(row.agent, (owner, row.epoch));
        }
        assert_eq!(current.len(), agents.len());
        assert_eq!(load.len(), hosts.iter().flatten().count());
        assert!(load.values().all(|&count| count == expected_load));
        assert!(starts.try_recv().is_err());
        previous = current;
    }
    for host in hosts.into_iter().flatten() {
        timeout(WAIT, stop(host)).await.unwrap();
    }
    for fixture in fixtures {
        fixture.pool.close().await;
    }
    eprintln!(
        "the ordinary departure preserved leadership; two leader departures each advanced its epoch; only vacated work restarted"
    );
}
