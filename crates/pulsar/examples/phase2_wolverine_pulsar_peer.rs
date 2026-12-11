//! An ordinary MessageBus publisher and registered typed ingress for a loopback interop run.

use std::error::Error;
use std::io::{self, Write};
use std::sync::Arc;
use std::time::Duration;

use raddle::RuntimeBuilder;
use raddle::wire::WireMessage;
use raddle_messaging::{
    BusBuilder, Cancellation, LocalQueue, QueueMode, QueueSettings, TrustedOrigin,
};
use raddle_pulsar::wolverine::{WolverinePublisher, WolverinePulsarCodec};
use raddle_pulsar::{Connection, InitialPosition, Topic};
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, WolverineAliasRegistry, WolverineDecoded, WolverineEndpointBinding,
    WolverineLimits,
};
use raddle_serialization::{EndpointCodecs, Limits, Registry};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const INGRESS: &str = "pulsar-ingress";
const OUTBOUND: &str = "pulsar-outbound";

#[derive(Deserialize, Serialize)]
struct Reading {
    sensor: String,
    sequence: u32,
    note: String,
}

impl WireMessage for Reading {
    const NAME: &'static str = "interop.pulsar-reading";
    const VERSION: u32 = 1;
}

fn report(value: Value) {
    println!("{value}");
}

fn command(expected: &str) -> Result<(), Box<dyn Error>> {
    io::stdout().flush()?;
    let mut line = String::new();
    io::stdin().read_line(&mut line)?;
    if line.trim_end() != expected {
        return Err("unexpected interop controller command".into());
    }
    Ok(())
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [broker, inbound, outgoing, subscription, token] = args.as_slice() else {
        return Err(
            "expected broker, inbound topic, outgoing topic, subscription and run token".into(),
        );
    };
    let uri = url::Url::parse(broker)?;
    if uri.scheme() != "pulsar" || uri.host_str() != Some("127.0.0.1") || uri.port().is_none() {
        return Err("interop fixture requires a numeric loopback Pulsar broker".into());
    }

    let mut codecs = Registry::default();
    codecs.json::<Reading>()?;
    let mut aliases = WolverineAliasRegistry::default();
    aliases.register_exact::<Reading>("interop.pulsar-reading.V1")?;
    let binding = WolverineEndpointBinding::new(
        Arc::new(aliases),
        Arc::new(EndpointCodecs::new(Arc::new(codecs), Limits::default())?),
        WolverineLimits::default(),
        Arc::new(ReplyUriAllowlist::new()),
    )?;
    let codec = WolverinePulsarCodec::new(Arc::new(binding));
    let connection = Connection::connect(broker).await?;
    let publisher = Arc::new(
        connection
            .publisher(OUTBOUND, &Topic::try_new(outgoing)?)
            .await?,
    );
    let topic = Topic::try_new(inbound)?;
    let mut receiver = connection
        .receiver(&topic, subscription, InitialPosition::Earliest)
        .await?;

    let mut app = BusBuilder::new(RuntimeBuilder::default().build());
    app.remote(
        OUTBOUND,
        WolverinePublisher::new(publisher.clone(), codec.clone()),
    )?;
    app.wire_tap(OUTBOUND, |observed| {
        report(json!({"stage": "published", "id": observed.message_id, "ok": observed.succeeded}));
    })?;
    let (queue, _) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })?;
    app.local(INGRESS, queue)?;
    app.handle::<Reading, _, _>(INGRESS, |reading, context| async move {
        report(json!({
            "stage": "effect",
            "id": context.envelope().id(),
            "tenant": context.origin().tenant(),
            "payload": reading
        }));
        Ok(())
    })?;
    let app = app.build();
    let origin = TrustedOrigin::authenticated("pulsar-fixture", "configured-ingress", None)?;
    let ingress = app.bind_inline_ingress(INGRESS, origin.clone())?;

    report(json!({"stage": "ready"}));
    command("go")?;
    app.send_to(
        OUTBOUND,
        &Reading {
            sensor: format!("rust-{token}"),
            sequence: 42,
            note: "München 🌐".into(),
        },
        origin,
    )
    .await?;

    let held = receiver
        .receive(Duration::from_secs(45))
        .await?
        .ok_or("no Wolverine original")?;
    if held.topic() != topic.as_str() {
        return Err("unexpected Pulsar delivery topic".into());
    }
    let position = held.message_id();
    let WolverineDecoded::Message(original) = codec.decode(&held)? else {
        return Err("expected an ordinary typed Wolverine message".into());
    };
    let id = original.envelope.id();
    report(json!({
        "stage": "delivery", "id": id, "correlation": original.metadata.correlation_id,
        "ledger": position.ledger_id, "entry": position.entry_id
    }));
    ingress
        .dispatch(original.envelope, &Cancellation::new())
        .await?;
    held.complete().await?;
    report(json!({"stage": "ack-queued", "id": id}));
    command("stop")?;

    drop(ingress);
    drop(app);
    receiver.close().await?;
    Arc::try_unwrap(publisher)
        .map_err(|_| "publisher still in use after application drain")?
        .close()
        .await?;
    report(json!({"stage": "drained"}));
    Ok(())
}
