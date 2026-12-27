//! Independently provisions two ordinary topics in a loopback Switchyard namespace.

use std::{error::Error, io::Read};

use sw_auth::{
    PermissionSet, ResourceScope, SharedAccessKey, SharedAccessPolicy, SharedAccessRule,
};
use sw_domain::{
    CommandKind, EntityPath, NamespaceName, StateMachine, SubscriptionConfig, SubscriptionName,
    TopicConfig,
};
use sw_server::{Broker, LocalProposer, SystemClock};
use sw_storage::MemoryStore;
use tokio::{net::TcpListener, sync::oneshot};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let host = "raddle.servicebus.windows.net";
    let namespace = NamespaceName::new("raddle")?;
    let broker = Broker::spawn(LocalProposer::new(
        StateMachine::new(MemoryStore::default()),
        SystemClock,
    ));
    let handle = broker.handle();
    for name in ["north-orders", "south-orders"] {
        let topic = EntityPath::new(name)?;
        handle.submit_blocking(
            namespace.clone(),
            topic.clone(),
            CommandKind::CreateTopic {
                config: TopicConfig::default(),
            },
        )?;
        handle.submit_blocking(
            namespace.clone(),
            topic,
            CommandKind::CreateSubscription {
                name: SubscriptionName::new("orders")?,
                config: SubscriptionConfig::default(),
            },
        )?;
    }
    let policy = SharedAccessPolicy::new([SharedAccessRule::new(
        "topic-fixture",
        ResourceScope::namespace(host)?,
        SharedAccessKey::new("raddle-public-topic-fixture-data-key")?,
        None,
        PermissionSet::SEND | PermissionSet::LISTEN,
    )?])?;
    let listener = sw_protocol::AmqpListener::new(handle, namespace)
        .with_shared_access_authentication(sw_protocol::SharedAccessAuthentication::new(
            policy, host,
        )?);
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    let (stop, stopped) = oneshot::channel();
    std::thread::spawn(move || {
        let _ = std::io::stdin().read(&mut [0; 1]);
        let _ = stop.send(());
    });
    println!("READY {}", socket.local_addr()?);
    tokio::select! {
        result = listener.serve(socket) => result?,
        _ = stopped => {}
    }
    println!("CLOSED");
    Ok(())
}
