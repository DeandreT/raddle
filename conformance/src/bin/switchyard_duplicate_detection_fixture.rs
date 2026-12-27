//! Independent Switchyard process with ordinary queue and topic fixtures.

use std::error::Error;

use sw_auth::{
    PermissionSet, ResourceScope, SharedAccessKey, SharedAccessPolicy, SharedAccessRule,
};
use sw_domain::{
    CommandKind, EntityPath, NamespaceName, QueueConfig, StateMachine, SubscriptionConfig,
    SubscriptionName, TopicConfig,
};
use sw_server::{Broker, LocalProposer, SystemClock};
use sw_storage::MemoryStore;
use tokio::net::TcpListener;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let host = "duplicates.servicebus.windows.net";
    let namespace = NamespaceName::new("duplicates")?;
    let broker = Broker::spawn(LocalProposer::new(
        StateMachine::new(MemoryStore::default()),
        SystemClock,
    ));
    let handle = broker.handle();
    for (name, enabled) in [("with-detection", true), ("without-detection", false)] {
        handle.submit_blocking(
            namespace.clone(),
            EntityPath::new(name)?,
            CommandKind::CreateQueue {
                config: QueueConfig {
                    requires_duplicate_detection: enabled,
                    duplicate_detection_history_millis: 60_000,
                    ..QueueConfig::default()
                },
            },
        )?;
    }
    let topic = EntityPath::new("events-with-detection")?;
    handle.submit_blocking(
        namespace.clone(),
        topic.clone(),
        CommandKind::CreateTopic {
            config: TopicConfig {
                requires_duplicate_detection: true,
                duplicate_detection_history_millis: 60_000,
                ..TopicConfig::default()
            },
        },
    )?;
    for subscription in ["audit", "reporting"] {
        handle.submit_blocking(
            namespace.clone(),
            topic.clone(),
            CommandKind::CreateSubscription {
                name: SubscriptionName::new(subscription)?,
                config: SubscriptionConfig::default(),
            },
        )?;
    }
    let policy = SharedAccessPolicy::new([SharedAccessRule::new(
        "test",
        ResourceScope::namespace(host)?,
        SharedAccessKey::new("raddle-public-fixture-key")?,
        None,
        PermissionSet::MANAGE,
    )?])?;
    let listener = sw_protocol::AmqpListener::new(handle, namespace)
        .with_shared_access_authentication(sw_protocol::SharedAccessAuthentication::new(
            policy, host,
        )?);
    let socket = TcpListener::bind("127.0.0.1:0").await?;
    println!("{}", socket.local_addr()?);
    listener.serve(socket).await?;
    Ok(())
}
