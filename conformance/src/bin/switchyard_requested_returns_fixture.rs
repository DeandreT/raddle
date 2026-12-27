//! Independent Switchyard process for the ordinary requested-return test.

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
    let host = "raddle.servicebus.windows.net";
    let namespace = NamespaceName::new("raddle")?;
    let broker = Broker::spawn(LocalProposer::new(
        StateMachine::new(MemoryStore::default()),
        SystemClock,
    ));
    let handle = broker.handle();
    for queue in ["rpc-requests", "caller-response-queue", "rpc-neighbor"] {
        handle.submit_blocking(
            namespace.clone(),
            EntityPath::new(queue)?,
            CommandKind::CreateQueue {
                config: QueueConfig::default(),
            },
        )?;
    }
    let scope = ResourceScope::namespace(host)?;
    let rights = PermissionSet::SEND | PermissionSet::LISTEN;
    let policy = SharedAccessPolicy::new([
        SharedAccessRule::new(
            "caller",
            scope.clone(),
            SharedAccessKey::new("rpc-fixture-caller-key")?,
            None,
            rights,
        )?,
        SharedAccessRule::new(
            "responder",
            scope,
            SharedAccessKey::new("rpc-fixture-responder-key")?,
            None,
            rights,
        )?,
    ])?;
    let listener = sw_protocol::AmqpListener::new(handle, namespace)
        .with_shared_access_authentication(sw_protocol::SharedAccessAuthentication::new(
            policy, host,
        )?);
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    println!("{}", socket.local_addr()?);
    listener.serve(socket).await?;
    Ok(())
}
