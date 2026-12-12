//! Ordinary one-way Send with an independent queue inspection before publication.

use std::error::Error;
use std::io::{self, Write};
use std::net::SocketAddr;
use std::sync::{Arc, mpsc};

use raddle::grouping::GroupId;
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle::{Request, RuntimeBuilder};
use raddle_messaging::{
    BusBuilder, BusError, InvokeError, MessageContext, ObservedOperation, ReplyHubInvoker,
    TrustedOrigin,
};
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, WolverineAliasRegistry, WolverineEndpointBinding, WolverineLimits,
};
use raddle_serialization::{EndpointCodecs, Limits, Registry};
use raddle_servicebus::{Connection, Publisher, WolverinePublisher};
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

const QUEUE: &str = "orders";
const CONNECTION: &str = "Endpoint=sb://ingress.servicebus.windows.net;SharedAccessKeyName=test;SharedAccessKey=raddle-public-fixture-key";
const RPC: [&str; 3] = [
    "raddle-reply-to",
    "raddle-request-token",
    "raddle-reply-mode",
];

#[derive(Serialize, Deserialize)]
struct PutReading {
    sensor: String,
    sequence: u32,
}

impl WireMessage for PutReading {
    const NAME: &'static str = "interop.put-reading";
    const VERSION: u32 = 1;
}

impl Request for PutReading {
    type Reply = Self;
    type Error = std::convert::Infallible;
}

#[path = "servicebus_application/group.rs"]
mod group;

fn binding() -> Result<Arc<WolverineEndpointBinding>, Box<dyn Error>> {
    let mut registry = Registry::default();
    registry.json::<PutReading>()?;
    let mut aliases = WolverineAliasRegistry::default();
    aliases.register_identity::<PutReading>("interop.put-reading", 1)?;
    let mut binding = WolverineEndpointBinding::new(
        Arc::new(aliases),
        Arc::new(EndpointCodecs::new(Arc::new(registry), Limits::default())?),
        WolverineLimits::default(),
        Arc::new(ReplyUriAllowlist::new()),
    )?;
    for key in RPC {
        binding = binding.with_allowlisted_native_header(key)?;
    }
    Ok(Arc::new(binding))
}

async fn exercise(publisher: Arc<Publisher>, grouped: bool) -> Result<(), Box<dyn Error>> {
    let binding = binding()?;
    let adapter = || {
        if grouped {
            WolverinePublisher::for_ordinary_queue_group(
                publisher.clone(),
                binding.clone(),
                QUEUE,
                GroupId::new("south"),
            )
        } else {
            Ok(WolverinePublisher::new(publisher.clone(), binding.clone()))
        }
    };
    let origin = TrustedOrigin::authenticated("tenant-a", "servicebus-application", None)?;
    let mut app = BusBuilder::new(RuntimeBuilder::default().build());
    app.remote(QUEUE, adapter()?)?;
    app.route::<PutReading>(QUEUE)?;
    let hub = Arc::new(ReplyHubInvoker::new(
        adapter()?,
        1,
        "replies",
        [(QUEUE.to_owned(), "released".to_owned())],
    )?);
    app.remote_invoker(hub.clone(), true);
    let (tx, rx) = mpsc::channel();
    app.wire_tap(QUEUE, move |event| {
        let _ = tx.send(event);
    })?;
    let app = app.build();
    let reading = PutReading {
        sensor: "rust-to-wolverine".to_owned(),
        sequence: 62,
    };
    let correlation = Uuid::new_v4();
    let parent = Uuid::new_v4();
    let original = Envelope::encode(&reading)?.correlated(correlation, parent)?;
    let id = original.id();
    if grouped {
        group::refusals(&publisher, &binding, &adapter()?, &original).await?;
    }
    for key in RPC {
        let marked = original.clone().with_header(key.into(), "rpc".into())?;
        assert_eq!(
            publisher.publish_wolverine(QUEUE, &marked, &binding).await,
            Err(TransportError::Rejected)
        );
        assert_eq!(
            adapter()?
                .publish_scoped(QUEUE, Some(origin.tenant()), &marked)
                .await,
            Err(TransportError::Rejected)
        );
    }
    assert!(matches!(
        app.invoke(reading, origin.clone()).await,
        Err(InvokeError::Bus(BusError::Transport(
            TransportError::Rejected
        )))
    ));
    let pending = hub.pending()?;
    assert_eq!(pending, 0);
    assert!(rx.try_iter().all(|event| !event.succeeded));
    println!(
        "{}",
        json!({"rejected": RPC, "invoke": "rejected", "pending": pending})
    );
    io::stdout().flush()?;
    let mut line = String::new();
    io::stdin().read_line(&mut line)?;
    if line.trim_end() != "go" {
        return Err("expected release after independent active and dead-letter peeks".into());
    }
    let context = MessageContext::new(origin.clone(), original, chrono::Utc::now());
    app.dispatch(context, true).await?;
    let tap = rx.try_recv()?;
    if !tap.succeeded
        || tap.operation != ObservedOperation::Publish
        || tap.endpoint != QUEUE
        || tap.message_id != id
        || tap.contract != PutReading::NAME
        || tap.version != PutReading::VERSION
        || rx.try_recv().is_ok()
    {
        return Err("expected one confirmed publication of the original".into());
    }
    println!(
        "{}",
        json!({"id": id, "correlation": correlation, "parent": parent,
        "ingress": origin.source(), "tap": tap.message_id, "route": tap.endpoint})
    );
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let port = std::env::args()
        .nth(1)
        .ok_or("expected loopback port")?
        .parse::<u16>()?;
    let mut args = std::env::args().skip(2);
    let endpoint = SocketAddr::from(([127, 0, 0, 1], port));
    let connection = if args.len() == 0 {
        Connection::emulator(CONNECTION, endpoint).await?
    } else {
        let path = std::env::var_os("RADDLE_GROUP_SAS_FILE").ok_or("missing local SAS file")?;
        let key = std::fs::read_to_string(path)?;
        let local = format!(
            "Endpoint=sb://ingress.servicebus.windows.net;SharedAccessKeyName=group;SharedAccessKey={key}"
        );
        Connection::emulator(&local, endpoint).await?
    };
    let grouped = match args.next().as_deref() {
        None => false,
        Some("send-group") if args.len() == 0 => true,
        Some(mode @ ("receive-group" | "session-control")) if args.len() == 2 => {
            let result = group::receive(&connection, mode, args.collect()).await;
            let disconnected = connection.close().await;
            result?;
            disconnected?;
            return Ok(());
        }
        _ => return Err("unexpected application mode".into()),
    };
    let mut routes = vec![(QUEUE.to_owned(), QUEUE.to_owned())];
    if grouped {
        routes.push(("other".to_owned(), QUEUE.to_owned()));
    }
    let publisher = Arc::new(connection.publisher(routes).await?);
    let result = exercise(publisher.clone(), grouped).await;
    let closed = Arc::try_unwrap(publisher)
        .map_err(|_| "publisher still in use")?
        .close()
        .await;
    let disconnected = connection.close().await;
    result?;
    closed?;
    disconnected?;
    Ok(())
}
