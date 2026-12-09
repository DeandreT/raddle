use raddle_host::{Host, HostError, PostgresAgentStart};
use raddle_postgres::cluster::{Cluster, Lease, Node};
use tokio::sync::watch;

/// Registers an initially idle, named PostgreSQL agent for an integration test.
///
/// The start endpoint uses the ordinary Host assignment and lease checks. The
/// receiver reports the exact lease once the service runs and marks itself
/// ready. It retains that observation after shutdown; it is not a running-state
/// monitor. The fixture stays active until the Host cancels it. The caller owns
/// cluster membership, leadership and joined Host shutdown.
pub fn register_postgres_agent_fixture(
    host: &mut Host,
    cluster: Cluster,
    member: Node,
    agent: &str,
) -> Result<(PostgresAgentStart, watch::Receiver<Option<Lease>>), HostError> {
    let (started, observations) = watch::channel(None);
    let start =
        host.postgres_startable_agent(cluster, member, agent, move |mut context, lease| {
            let started = started.clone();
            async move {
                context.set_ready(true);
                started.send_replace(Some(lease));
                context.cancelled().await;
                Ok(())
            }
        })?;
    Ok((start, observations))
}
