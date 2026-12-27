use super::*;

const AGENTS: [&str; 2] = ["alpha", "beta"];

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL and loopback gRPC"]
async fn one_caller_reaches_its_own_and_peer_factories_at_their_recorded_epochs(pool: PgPool) {
    sqlx::query("CREATE TABLE handled(original uuid PRIMARY KEY, agent text, receiver uuid, owner uuid, epoch bigint)")
        .execute(&pool).await.unwrap();
    let mut specs = vec![AgentSpec::leader("leader").unwrap()];
    specs.extend(AGENTS.map(|name| AgentSpec::new(name, "worker").unwrap()));
    let options = ClusterOptions::new(NAMESPACE, &["leader", "worker"], specs)
        .unwrap()
        .with_timing(Duration::from_secs(120), Duration::from_secs(90), WAIT)
        .unwrap();
    let caller = FixtureNode::new(&pool, &options, "caller", &["leader", "worker"]).await;
    let peer = FixtureNode::new(&pool, &options, "peer", &["worker"]).await;
    let sender = caller.node.instance();
    let token = Uuid::new_v4();
    let (ready, mut running) = mpsc::unbounded_channel();
    let mut routes = Vec::new();
    let mut hosts = Vec::new();
    let mut starts = Vec::new();
    for fixture in [&caller, &peer] {
        let receiver = fixture.node.instance();
        let mut host = Host::new(WAIT).unwrap();
        let mut registrations = Vec::new();
        for name in AGENTS {
            let ready = ready.clone();
            let start = host
                .postgres_startable_agent(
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
                .unwrap();
            registrations.push(start);
        }
        let mut runtime = RuntimeBuilder::default();
        PostgresStartEndpoint::new(registrations.clone())
            .unwrap()
            .register_commands(
                &mut runtime,
                Store::new(fixture.pool.clone()),
                move |lease, envelope, scope| {
                    Box::pin(async move {
                        let Invoke(value) =
                            envelope.decode().map_err(|_| HandlerFailure::Reject)?;
                        if value != 42 {
                            return Err(HandlerFailure::Reject);
                        }
                        // Receiver comes from this actual endpoint, not the request or lease.
                        sqlx::query("INSERT INTO handled VALUES ($1,$2,$3,$4,$5)")
                            .bind(envelope.id())
                            .bind(lease.agent())
                            .bind(receiver)
                            .bind(lease.owner())
                            .bind(lease.epoch())
                            .execute(scope.connection())
                            .await
                            .map_err(|_| HandlerFailure::Retry)?;
                        Ok(())
                    })
                },
            )
            .unwrap();
        let mut grpc = GrpcBuilder::new(runtime.build(), move |bearer: String| async move {
            if bearer != token.to_string() {
                return Err(AuthenticationError::Rejected);
            }
            Ok(Principal::new(NAMESPACE, &sender.to_string(), &[COMMAND]).unwrap())
        });
        grpc.request::<PostgresAgentCommand>(COMMAND).unwrap();
        let client = serve_control(&mut host, grpc.build()).await;
        // Both endpoints expose both names. Only the assignment selects a receiver.
        routes.extend(AGENTS.map(|name| RemotePostgresAgent::new(receiver, name, client.clone())));
        starts.extend(registrations);
        hosts.push((host.handle(), tokio::spawn(host.run())));
    }
    let mut placement = raddle_host::PostgresAgentPlacement::new(
        caller.cluster.clone(),
        caller.node.clone(),
        starts,
    );
    let pass = timeout(WAIT, placement.tick()).await.unwrap().unwrap();
    assert!(pass.leader && pass.unconfirmed.is_empty());
    assert_eq!(pass.queued, 2);
    let mut factories = std::collections::BTreeMap::new();
    for _ in AGENTS {
        let lease = timeout(WAIT, running.recv()).await.unwrap().unwrap();
        assert!(
            factories
                .insert(lease.agent().to_owned(), (lease.owner(), lease.epoch()))
                .is_none()
        );
    }
    let mut receivers = std::collections::BTreeSet::new();
    for name in AGENTS {
        let row = peer
            .cluster
            .assignments(8)
            .await
            .unwrap()
            .into_iter()
            .find(|row| row.agent == name)
            .unwrap();
        assert!(row.live);
        let owner = row.owner.unwrap();
        assert_eq!(factories[name], (owner, row.epoch));
        let message = Envelope::encode(&Invoke(42)).unwrap();
        forward_postgres_agent_command(
            &caller.cluster,
            &routes,
            name,
            &message,
            &token.to_string(),
            WAIT,
        )
        .await
        .unwrap();
        let (agent, receiver, actual, epoch): (String, Uuid, Uuid, i64) =
            sqlx::query_as("SELECT agent,receiver,owner,epoch FROM handled WHERE original=$1")
                .bind(message.id())
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            (agent.as_str(), receiver, actual, epoch),
            (name, owner, owner, row.epoch)
        );
        receivers.insert(receiver);
    }
    assert_eq!(
        receivers,
        [sender, peer.node.instance()].into_iter().collect()
    );
    for (handle, task) in hosts {
        handle.shutdown();
        timeout(WAIT, task).await.unwrap().unwrap().unwrap();
    }
    for fixture in [caller, peer] {
        fixture.cluster.leave(&fixture.node).await.unwrap();
        fixture.pool.close().await;
    }
}
