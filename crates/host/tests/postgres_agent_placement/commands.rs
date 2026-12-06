use std::{sync::Arc, time::Duration};

use raddle::{
    RuntimeBuilder,
    wire::{Envelope, WireMessage},
};
use raddle_grpc::{AuthenticationError, GrpcBuilder, GrpcClient, Principal};
use raddle_host::{
    Host, PostgresAgentCommand, PostgresAgentCommandError, PostgresAgentPlacement,
    PostgresAgentStart, PostgresStartEndpoint, RemotePostgresAgentStart,
};
use raddle_postgres::{
    HandlerFailure, Store,
    cluster::{AgentSpec, ClusterOptions, Lease},
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::{sync::mpsc, time::timeout};
use uuid::Uuid;

use super::{FixtureNode, NAMESPACE, StartGate, serve_control};

const COMMAND: &str = "postgres-agent.command";
const AGENT: &str = "recovery";
const WAIT: Duration = Duration::from_secs(15);

#[derive(Serialize, Deserialize)]
struct Invoke(i32);

impl WireMessage for Invoke {
    const NAME: &'static str = "fixture.agent-command";
    const VERSION: u32 = 1;
}

async fn command_endpoint(
    fixture: &FixtureNode,
    host: &mut Host,
    running: mpsc::UnboundedSender<Lease>,
    credentials: Vec<(Uuid, Uuid)>,
    delayed: Option<(Uuid, Arc<StartGate>)>,
) -> (GrpcClient, PostgresAgentStart) {
    let start = host
        .postgres_startable_agent(
            fixture.cluster.clone(),
            fixture.node.clone(),
            AGENT,
            move |mut context, lease| {
                let running = running.clone();
                async move {
                    context.set_ready(true);
                    running.send(lease).unwrap();
                    context.cancelled().await;
                    Ok(())
                }
            },
        )
        .unwrap();
    let mut runtime = RuntimeBuilder::default();
    let endpoint = PostgresStartEndpoint::new(vec![start.clone()]).unwrap();
    endpoint
        .register_commands(
            &mut runtime,
            Store::new(fixture.pool.clone()),
            |lease, envelope, scope| {
                Box::pin(async move {
                    let Invoke(value) = envelope.decode().map_err(|_| HandlerFailure::Reject)?;
                    sqlx::query("INSERT INTO command_effects VALUES ($1,$2,$3)")
                        .bind(value)
                        .bind(lease.owner())
                        .bind(lease.epoch())
                        .execute(scope.connection())
                        .await
                        .map_err(|_| HandlerFailure::Retry)?;
                    if value < 0 {
                        return Err(HandlerFailure::Reject);
                    }
                    Ok(())
                })
            },
        )
        .unwrap();
    let mut grpc = GrpcBuilder::new(runtime.build(), move |bearer: String| {
        let credential = bearer.parse::<Uuid>().ok();
        let sender = credentials
            .iter()
            .find(|(token, _)| Some(*token) == credential)
            .map(|(_, sender)| *sender);
        let gate = delayed
            .as_ref()
            .filter(|(token, _)| Some(*token) == credential)
            .map(|(_, gate)| gate.clone());
        async move {
            let sender = sender.ok_or(AuthenticationError::Rejected)?;
            if let Some(gate) = gate {
                gate.entered.notify_one();
                gate.finish.notified().await;
            }
            Ok(Principal::new(NAMESPACE, &sender.to_string(), &[COMMAND]).unwrap())
        }
    });
    grpc.request::<PostgresAgentCommand>(COMMAND).unwrap();
    (serve_control(host, grpc.build()).await, start)
}

#[sqlx::test(migrations = "../postgres/migrations")]
#[ignore = "requires disposable PostgreSQL via DATABASE_URL and loopback gRPC"]
async fn commands_follow_live_owner_without_replaying_on_assignment_change(pool: PgPool) {
    sqlx::query(
        "CREATE TABLE command_effects(value integer PRIMARY KEY, owner uuid, epoch bigint)",
    )
    .execute(&pool)
    .await
    .unwrap();
    let options = ClusterOptions::new(
        NAMESPACE,
        &["leader", "worker"],
        vec![
            AgentSpec::leader("leader").unwrap(),
            AgentSpec::new(AGENT, "worker").unwrap(),
        ],
    )
    .unwrap()
    .with_timing(Duration::from_secs(120), Duration::from_secs(90), WAIT)
    .unwrap();
    let caller = FixtureNode::new(&pool, &options, "caller", &["leader"]).await;
    let first = FixtureNode::new(&pool, &options, "first", &["worker"]).await;
    let next = FixtureNode::new(&pool, &options, "next", &["worker"]).await;
    let token = Uuid::new_v4();
    let delayed_token = Uuid::new_v4();
    let departed_token = Uuid::new_v4();
    let credentials = vec![
        (token, caller.node.instance()),
        (delayed_token, caller.node.instance()),
        (departed_token, first.node.instance()),
    ];
    let gate = Arc::new(StartGate::default());
    let (started, mut leases) = mpsc::unbounded_channel();
    let mut first_host = Host::new(WAIT).unwrap();
    let (first_client, first_start) = command_endpoint(
        &first,
        &mut first_host,
        started.clone(),
        credentials.clone(),
        Some((delayed_token, gate.clone())),
    )
    .await;
    let first_run = first.spawn(first_host);
    let mut next_host = Host::new(WAIT).unwrap();
    let (next_client, next_start) =
        command_endpoint(&next, &mut next_host, started, credentials, None).await;
    let next_run = next.spawn(next_host);
    let caller_placement = PostgresAgentPlacement::new(
        caller.cluster.clone(),
        caller.node.clone(),
        vec![
            RemotePostgresAgentStart::new(first.node.instance(), AGENT, first_client),
            RemotePostgresAgentStart::new(next.node.instance(), AGENT, next_client),
        ],
    );
    let bearer = token.to_string();
    let message = |value| Envelope::encode(&Invoke(value)).unwrap();
    assert!(matches!(
        caller_placement
            .forward_command(AGENT, &message(10), &bearer, WAIT)
            .await,
        Err(PostgresAgentCommandError::Unassigned)
    ));
    let leadership = caller
        .cluster
        .acquire_leadership(&caller.node)
        .await
        .unwrap()
        .unwrap();
    assert!(first_start.request(&leadership).await.unwrap());
    let original = timeout(WAIT, leases.recv()).await.unwrap().unwrap();
    assert_eq!(original.owner(), first.node.instance());
    caller_placement
        .forward_command(AGENT, &message(1), &bearer, WAIT)
        .await
        .unwrap();
    assert!(matches!(
        caller_placement
            .forward_command(AGENT, &message(-1), &bearer, WAIT)
            .await,
        Err(PostgresAgentCommandError::Unconfirmed(_))
    ));
    let caller_placement = Arc::new(caller_placement);
    let delayed = {
        let placement = caller_placement.clone();
        tokio::spawn(async move {
            placement
                .forward_command(AGENT, &message(2), &delayed_token.to_string(), WAIT)
                .await
        })
    };
    timeout(WAIT, gate.entered.notified()).await.unwrap();

    // Change the assignment while the authenticated request is still in
    // flight. The old fixture remains up so its exact fence must reject it.
    first.cluster.release(&original).await.unwrap();
    assert!(next_start.request(&leadership).await.unwrap());
    let replacement = timeout(WAIT, leases.recv()).await.unwrap().unwrap();
    assert_eq!(
        (replacement.owner(), replacement.epoch()),
        (next.node.instance(), original.epoch() + 1)
    );
    gate.finish.notify_one();
    assert!(matches!(
        delayed.await.unwrap(),
        Err(PostgresAgentCommandError::Unconfirmed(_))
    ));
    caller_placement
        .forward_command(AGENT, &message(3), &bearer, WAIT)
        .await
        .unwrap();
    first_run.stop().await;
    assert!(matches!(
        caller_placement
            .forward_command(AGENT, &message(4), &departed_token.to_string(), WAIT)
            .await,
        Err(PostgresAgentCommandError::Unconfirmed(_))
    ));
    let effects: Vec<(i32, Uuid, i64)> =
        sqlx::query_as("SELECT value,owner,epoch FROM command_effects ORDER BY value")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        effects,
        [
            (1, original.owner(), original.epoch()),
            (3, replacement.owner(), replacement.epoch())
        ]
    );
    next_run.stop().await;
    caller.cluster.leave(&caller.node).await.unwrap();
    caller.pool.close().await;
    first.pool.close().await;
    next.pool.close().await;
}
