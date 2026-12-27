use super::*;
use tokio::time::timeout;

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL"]
async fn pause_during_start_survives_both_departures_without_losing_siblings(pool: PgPool) {
    sqlx::query(
        "CREATE TABLE effects(agent text, epoch bigint, owner uuid, PRIMARY KEY(agent,epoch))",
    )
    .execute(&pool)
    .await
    .unwrap();
    let names = ["held", "first", "second", "pending"];
    let mut specs = vec![AgentSpec::leader("leader").unwrap()];
    specs.extend(names.map(|name| AgentSpec::new(name, "worker").unwrap()));
    let options = ClusterOptions::new("pause-cohort", &["leader", "worker"], specs)
        .unwrap()
        .with_timing(Duration::from_secs(180), Duration::from_secs(120), WAIT)
        .unwrap();
    let roles = &["leader", "worker"];
    let leader = FixtureNode::new(&pool, &options, "leader", roles).await;
    let owner = FixtureNode::new(&pool, &options, "owner", roles).await;
    let next = FixtureNode::new(&pool, &options, "next", roles).await;
    let peer = FixtureNode::new(&pool, &options, "peer", roles).await;
    let authority = leader
        .cluster
        .acquire_leadership(&leader.node)
        .await
        .unwrap()
        .unwrap();
    let (ready, mut starts) = mpsc::unbounded_channel();
    let mut owner_host = Host::new(WAIT).unwrap();
    let held = owner
        .cluster
        .acquire(&owner.node, "held")
        .await
        .unwrap()
        .unwrap();
    let exited = Arc::new(Notify::new());
    let control = owner_host
        .postgres_agent(owner.cluster.clone(), held.clone(), {
            let (ready, exited) = (ready.clone(), exited.clone());
            move |mut context, lease| {
                let (ready, exited) = (ready.clone(), exited.clone());
                async move {
                    context.set_ready(true);
                    ready.send(lease).unwrap();
                    context.cancelled().await;
                    exited.notify_one();
                    Ok(())
                }
            }
        })
        .unwrap();
    let mut leader_host = Host::new(WAIT).unwrap();
    let first = leader.startable(&mut leader_host, "first", None, &ready);
    let second = owner.startable(&mut owner_host, "second", None, &ready);
    let old_hosts = [leader.spawn(leader_host), owner.spawn(owner_host)];
    assert!(first.request(&authority).await.unwrap());
    assert!(second.request(&authority).await.unwrap());
    for _ in 0..3 {
        timeout(WAIT, starts.recv()).await.unwrap().unwrap();
    }
    assert_eq!(state(&old_hosts[1].0, "held"), ServiceState::Ready);

    // Keep a real START claimed but not ready through the pause and turnover.
    let gate = Arc::new(StartGate::default());
    let mut routes = Vec::new();
    let mut survivors = Vec::new();
    for node in [&next, &peer] {
        let mut host = Host::new(WAIT).unwrap();
        for name in names {
            let pending = name == "pending" && node.node.instance() == next.node.instance();
            let route = node.startable(&mut host, name, pending.then(|| gate.clone()), &ready);
            if pending {
                assert!(route.request(&authority).await.unwrap());
            }
            routes.push(route);
        }
        survivors.push((node.node.instance(), node.spawn(host)));
    }
    timeout(WAIT, gate.entered.notified()).await.unwrap();
    control.pause(&authority, WAIT).await.unwrap();
    timeout(WAIT, exited.notified()).await.unwrap();
    for host in old_hosts {
        timeout(WAIT, stop(host)).await.unwrap();
    }
    let mut placement =
        PostgresAgentPlacement::new(next.cluster.clone(), next.node.clone(), routes);
    let pass = timeout(WAIT, placement.tick()).await.unwrap().unwrap();
    assert!(pass.leader && pass.unconfirmed.is_empty());
    assert_eq!(pass.queued, 2);
    gate.finish.notify_one();
    for _ in 0..3 {
        timeout(WAIT, starts.recv()).await.unwrap().unwrap();
    }
    let settled = timeout(WAIT, placement.tick()).await.unwrap().unwrap();
    assert!(settled.leader && settled.unconfirmed.is_empty());
    assert_eq!(settled.queued, 0);
    assert_eq!(
        peer.cluster.paused_agent_epoch("held").await.unwrap(),
        Some(held.epoch())
    );
    for name in names {
        let row = assignment(&peer.cluster, name).await;
        let running: Vec<_> = survivors
            .iter()
            .filter(|(_, host)| state(&host.0, name) == ServiceState::Ready)
            .map(|(id, _)| *id)
            .collect();
        let effects: Vec<(i64, Uuid)> =
            sqlx::query_as("SELECT epoch,owner FROM effects WHERE agent=$1 ORDER BY epoch")
                .bind(name)
                .fetch_all(&pool)
                .await
                .unwrap();
        if name == "held" {
            assert!(running.is_empty() && !row.live && row.owner.is_none());
            assert!(effects.is_empty());
            continue;
        }
        assert!(row.live);
        assert_eq!(running, [row.owner.unwrap()]);
        if name == "pending" {
            assert_eq!((row.epoch, running[0]), (1, next.node.instance()));
            assert_eq!(effects, [(1, next.node.instance())]);
        } else {
            let prior = if name == "first" { &leader } else { &owner };
            assert_eq!(row.epoch, 2);
            assert_eq!(effects, [(1, prior.node.instance()), (2, running[0])]);
        }
    }
    assert!(starts.try_recv().is_err());
    for (_, host) in survivors {
        timeout(WAIT, stop(host)).await.unwrap();
    }
    for node in [leader, owner, next, peer] {
        node.pool.close().await;
    }
}
