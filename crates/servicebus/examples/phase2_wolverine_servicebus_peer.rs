//! One ordinary queue send or receive using the public Service Bus adapter.

use std::{
    error::Error,
    fs::File,
    io::{self, Write},
    net::SocketAddr,
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

use chrono::Utc;
use raddle::wire::{Envelope, WireMessage};
use raddle::{Request, RuntimeBuilder};
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, WolverineAliasRegistry, WolverineDecoded, WolverineEndpointBinding,
    WolverineLimits,
};
use raddle_serialization::{EndpointCodecs, Limits, Registry};
use raddle_servicebus::{Connection, Source};
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

const QUEUE: &str = "orders";
const CONNECTION: &str = "Endpoint=sb://ingress.servicebus.windows.net;SharedAccessKeyName=test;SharedAccessKey=raddle-public-fixture-key";

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct PutReading {
    sensor: String,
    sequence: u32,
}

impl WireMessage for PutReading {
    const NAME: &'static str = "interop.put-reading";
    const VERSION: u32 = 1;
}

impl Request for PutReading {
    type Reply = ();
    type Error = io::Error;
}

async fn receive_with_handler(
    connection: &Connection,
    binding: &WolverineEndpointBinding,
    expected_id: Uuid,
    expected_correlation: Uuid,
    effect_path: PathBuf,
) -> Result<(), Box<dyn Error>> {
    let mut receiver = connection
        .receiver(Source::Queue(QUEUE.to_owned()), None, 0)
        .await?;
    let outcome = async {
        let mut messages = receiver.receive(1, Duration::from_secs(10)).await?;
        let Some(mut message) = messages.pop() else {
            return Err("no Wolverine message received".into());
        };
        let WolverineDecoded::Message(decoded) = message.decode_wolverine(binding)? else {
            return Err("expected an ordinary application message".into());
        };
        let id = decoded.envelope.id();
        let native_id = message
            .native_message_id()
            .as_deref()
            .map(Uuid::parse_str)
            .transpose()?;
        let correlation = decoded
            .metadata
            .correlation_id
            .as_deref()
            .map(Uuid::parse_str)
            .transpose()?
            .ok_or("missing Wolverine correlation")?;
        if id != expected_id
            || native_id != Some(id)
            || decoded.metadata.id != Some(id)
            || correlation != expected_correlation
        {
            return Err("delivery identity did not match the CLR original".into());
        }

        let mut app = RuntimeBuilder::default();
        app.handle(move |reading: PutReading| {
            let effect_path = effect_path.clone();
            async move {
                if reading.sensor != "wolverine-to-rust" || reading.sequence != 61 {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "unexpected reading"));
                }
                let mut effect = File::options().write(true).create_new(true).open(effect_path)?;
                let applied = json!({
                    "handler": "PutReading", "id": id, "correlation": correlation, "reading": reading
                });
                serde_json::to_writer(&mut effect, &applied).map_err(io::Error::other)?;
                effect.write_all(b"\n")?;
                effect.sync_all()
            }
        })?;
        // The caller-owned dispatch joins the registered handler and its effect before Complete.
        app.build().invoke(decoded.envelope.decode::<PutReading>()?).await?;
        receiver.complete(&mut message).await?;
        if !message.is_settled() {
            return Err("broker completion did not settle local custody".into());
        }
        println!("{}", json!({"completed": true, "id": id, "correlation": correlation}));
        Ok::<(), Box<dyn Error>>(())
    }
    .await;
    let closed = receiver.close().await;
    outcome?;
    closed?;
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let usage = "usage: send <loopback-port> <correlation-uuid> | receive-handler <loopback-port> <correlation-uuid> <original-uuid> <effect-path>";
    let [mode, port, correlation, operands @ ..] = args.as_slice() else {
        return Err(usage.into());
    };
    let receive = match (mode.as_str(), operands) {
        ("send", []) => None,
        ("receive-handler", [id, path]) => {
            Some((Uuid::parse_str(id)?, PathBuf::from(path.as_str())))
        }
        _ => return Err(usage.into()),
    };
    let address = SocketAddr::from(([127, 0, 0, 1], port.parse::<u16>()?));
    let correlation = Uuid::parse_str(correlation)?;
    let mut registry = Registry::default();
    registry.json::<PutReading>()?;
    let codecs = EndpointCodecs::new(Arc::new(registry), Limits::default())?;
    let mut aliases = WolverineAliasRegistry::default();
    aliases.register_identity::<PutReading>("interop.put-reading", 1)?;
    let binding = WolverineEndpointBinding::new(
        Arc::new(aliases),
        Arc::new(codecs),
        WolverineLimits::default(),
        Arc::new(ReplyUriAllowlist::new()),
    )?;

    let connection = Connection::emulator(CONNECTION, address).await?;
    let result = match receive {
        None => {
            let reading = PutReading {
                sensor: "rust-to-wolverine".to_owned(),
                sequence: 62,
            };
            let envelope = Envelope::with_identity(Uuid::new_v4(), Utc::now(), &reading)?
                .correlated(correlation, Uuid::new_v4())?;
            let publisher = connection
                .publisher([(QUEUE.to_owned(), QUEUE.to_owned())])
                .await?;
            let sent = publisher
                .publish_wolverine(QUEUE, &envelope, &binding)
                .await;
            let closed = publisher.close().await;
            sent?;
            closed?;
            println!(
                "{}",
                json!({"confirmed": true, "id": envelope.id(), "correlation": correlation})
            );
            Ok(())
        }
        Some((id, path)) => {
            receive_with_handler(&connection, &binding, id, correlation, path).await
        }
    };
    let closed = connection.close().await;
    result?;
    closed?;
    Ok(())
}
