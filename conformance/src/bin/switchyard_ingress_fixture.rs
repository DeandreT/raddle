//! Separate in-memory Switchyard broker for the native ingress conformance test.

use std::error::Error;

use sw_auth::{
    PermissionSet, ResourceScope, SharedAccessKey, SharedAccessPolicy, SharedAccessRule,
};
use sw_domain::{CommandKind, EntityPath, NamespaceName, QueueConfig, StateMachine};
use sw_server::{Broker, LocalProposer, SystemClock};
use sw_storage::MemoryStore;
use tokio::net::TcpListener;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let host = "ingress.servicebus.windows.net";
    let namespace = NamespaceName::new("ingress")?;
    let broker = Broker::spawn(LocalProposer::new(
        StateMachine::new(MemoryStore::default()),
        SystemClock,
    ));
    let handle = broker.handle();
    handle.submit_blocking(
        namespace.clone(),
        EntityPath::new("orders")?,
        CommandKind::CreateQueue {
            config: QueueConfig::default(),
        },
    )?;
    let policy = SharedAccessPolicy::new([SharedAccessRule::new(
        "test",
        ResourceScope::namespace(host)?,
        SharedAccessKey::new("raddle-public-fixture-key")?,
        None,
        PermissionSet::MANAGE,
    )?])?;
    let amqp = sw_protocol::AmqpListener::new(handle, namespace).with_shared_access_authentication(
        sw_protocol::SharedAccessAuthentication::new(policy, host)?,
    );
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    println!("{}", socket.local_addr()?);
    amqp.serve(socket).await?;
    Ok(())
}
