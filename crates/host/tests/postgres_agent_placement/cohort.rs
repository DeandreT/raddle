use std::{collections::BTreeMap, time::Duration};

use raddle_host::{Host, PostgresAgentPlacement, RemotePostgresAgentStart, ServiceState};
use raddle_postgres::cluster::{AgentSpec, ClusterOptions, LEADER_AGENT, Lease};
use sqlx::PgPool;
use tokio::{sync::mpsc, time::timeout};
use uuid::Uuid;

use super::{FixtureNode, NAMESPACE, assignment, start_endpoint};

const WAIT: Duration = Duration::from_secs(20);

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL and loopback gRPC"]
async fn balanced_vacancies_redistribute_after_ordinary_and_leader_departures(pool: PgPool) {
    let agents: Vec<String> = (0..12).map(|i| format!("work-{i:02}")).collect();
    let mut specs = vec![AgentSpec::leader("leader").unwrap()];
    specs.extend(
        agents
            .iter()
            .map(|name| AgentSpec::new(name, "worker").unwrap()),
    );
    let options = ClusterOptions::new(NAMESPACE, &["leader", "worker"], specs)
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
    let credentials: Vec<_> = fixtures
        .iter()
        .map(|node| (Uuid::new_v4(), node.node.instance()))
        .collect();
    let (ready, mut starts) = mpsc::unbounded_channel::<Lease>();
    let mut hosts = Vec::new();
    let mut routes = Vec::new();
    for fixture in &fixtures {
        let mut host = Host::new(WAIT).unwrap();
        let factories = agents
            .iter()
            .map(|name| {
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
            })
            .collect();
        let client = start_endpoint(&mut host, &credentials, factories).await;
        routes.extend(
            agents
                .iter()
                .map(|name| (fixture.node.instance(), name.as_str(), client.clone())),
        );
        hosts.push(Some(fixture.spawn(host)));
    }
    let mut evaluators: Vec<_> = fixtures
        .iter()
        .map(|node| {
            let routes = routes
                .iter()
                .map(|(owner, agent, client)| {
                    RemotePostgresAgentStart::new(*owner, agent, client.clone())
                })
                .collect();
            PostgresAgentPlacement::new(node.cluster.clone(), node.node.clone(), routes)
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
            timeout(WAIT, hosts[index].take().unwrap().stop())
                .await
                .unwrap();
            Some(fixtures[index].node.instance())
        } else {
            None
        };
        let pass = timeout(
            WAIT,
            evaluators[leader].tick(&credentials[leader].0.to_string(), WAIT),
        )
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
                hosts[index].as_ref().unwrap().state(&row.agent),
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
        timeout(WAIT, host.stop()).await.unwrap();
    }
    for fixture in fixtures {
        fixture.pool.close().await;
    }
    eprintln!(
        "the ordinary departure preserved leadership; two leader departures each advanced its epoch; only vacated work restarted"
    );
}
