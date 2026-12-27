//! Registered command handler and caller for the isolated stock TCP pair.

use std::error::Error;
use std::io::{self, Write};
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};

use raddle::wire::{Envelope, WireMessage};
use raddle::{ExecutionError, Request, RuntimeBuilder};
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, WolverineAliasRegistry, WolverineEndpointBinding, WolverineLimits,
};
use raddle_serialization::{EndpointCodecs, Limits as CodecLimits, Registry};
use raddle_tcp::wolverine::commands::{Commands, Outcome};
use raddle_tcp::{Error as TcpError, Limits};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
struct Record {
    sequence: u32,
}

impl WireMessage for Record {
    const NAME: &'static str = "raddle.tcp.record";
    const VERSION: u32 = 1;
}

struct Apply(Uuid, Record);

impl Request for Apply {
    type Reply = ();
    type Error = io::Error;
}

fn report(row: Value) {
    println!("{row}");
    if io::stdout().flush().is_err() {
        panic!("fixture output closed");
    }
}

fn control(expected: &str) -> io::Result<()> {
    let mut line = String::new();
    io::stdin().read_line(&mut line)?;
    if line.trim_end() != expected {
        return Err(io::Error::other("unexpected controller input"));
    }
    Ok(())
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn Error>> {
    let address = |port: String| -> Result<SocketAddr, std::num::ParseIntError> {
        Ok(SocketAddr::from((
            Ipv4Addr::LOCALHOST,
            port.parse::<u16>()?,
        )))
    };
    let mut args = std::env::args().skip(1);
    let listen = address(args.next().ok_or("missing listen port")?)?;
    let peer = address(args.next().ok_or("missing peer port")?)?;
    let mut registry = Registry::default();
    registry.json::<Record>()?;
    let mut aliases = WolverineAliasRegistry::default();
    aliases.register_exact::<Record>("raddle.tcp.record.v1")?;
    let binding = WolverineEndpointBinding::new(
        Arc::new(aliases),
        Arc::new(EndpointCodecs::new(
            Arc::new(registry),
            CodecLimits::default(),
        )?),
        WolverineLimits::default(),
        Arc::new(ReplyUriAllowlist::new()),
    )?;
    let (commands, receiver) =
        Commands::<Record>::bind("stock", listen, peer, Arc::new(binding), Limits::default())
            .await?;
    let release = Arc::new(Semaphore::new(0));
    let effects = Arc::new(Mutex::new(Vec::new()));
    let mut builder = RuntimeBuilder::default();
    builder.handle({
        let gate = release.clone();
        let effects = effects.clone();
        move |Apply(id, Record { sequence })| {
            let gate = gate.clone();
            let effects = effects.clone();
            async move {
                report(json!({"stage":"entered","sequence":sequence,"id":id}));
                gate.acquire().await.map_err(io::Error::other)?.forget();
                if sequence == 2 {
                    report(json!({"stage":"failed","id":id,"sequence":sequence}));
                    return Err(io::Error::other("PRIVATE_RUST_DIAGNOSTIC"));
                }
                effects
                    .lock()
                    .map_err(|_| io::Error::other("effect lock"))?
                    .push((sequence, id));
                report(json!({"stage":"effect","id":id,"sequence":sequence}));
                Ok(())
            }
        }
    })?;
    let runtime = Arc::new(builder.build());
    let handler = runtime.clone();
    let cancel = CancellationToken::new();
    let listener = tokio::spawn(receiver.run(
        move |id, command| {
            let handler = handler.clone();
            async move {
                // This callback runs only after the final transport handshake.
                report(json!({"stage":"receipt","id":id,"sequence":command.sequence}));
                match handler.invoke(Apply(id, command)).await {
                    Ok(()) => Ok(Outcome::Completed),
                    Err(ExecutionError::Handler(_)) => Ok(Outcome::Failed),
                    Err(_) => Err(TcpError::Uncertain),
                }
            }
        },
        cancel.clone(),
    ));
    report(json!({"stage":"ready","listen":listen.port(),"peer":peer.port()}));
    let result = async {
        for _ in 1..=3 {
            control("release")?;
            release.add_permits(1);
        }
        control("go")?;
        for sequence in 4..=6 {
            let original = Envelope::encode(&Record { sequence })?;
            let id = original.id();
            let pending = commands.send_command(&original).await?;
            report(json!({"stage":"receipt","sequence":sequence,"id":id}));
            let wait = pending.wait();
            tokio::pin!(wait);
            tokio::select! {
                biased;
                _ = &mut wait => return Err("completion before handler release".into()),
                probe = tokio::task::spawn_blocking(|| control("probe")) => probe??,
            }
            report(json!({"stage":"pending","sequence":sequence,"id":id}));
            let answer = wait.await?;
            let failed = answer.outcome == Outcome::Failed;
            if answer.request_id != id || failed != (sequence == 5) {
                return Err("wrong command outcome".into());
            }
            report(json!({"stage":"caller","sequence":sequence,"id":id,"ack":answer.id,"failed":failed}));
        }
        control("stop")?;
        Ok::<(), Box<dyn Error>>(())
    }.await;
    cancel.cancel();
    listener.await??;
    runtime.close();
    result?;
    let recorded = effects.lock().map_err(|_| "effect lock")?;
    if recorded.iter().map(|v| v.0).collect::<Vec<_>>() != [1, 3] {
        return Err("unexpected committed commands".into());
    }
    report(json!({"stage":"drained","effects":*recorded}));
    Ok(())
}
