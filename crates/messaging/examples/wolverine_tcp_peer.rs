//! Ordinary registered Rust application for the released Wolverine TCP fixture.

use std::convert::Infallible;
use std::error::Error;
use std::io::{self, Write};
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use raddle::wire::{Envelope, WireMessage};
use raddle::{Request, RuntimeBuilder};
use raddle_host::Host;
use raddle_messaging::{
    BoxFuture, BusBuilder, BusError, InvokeOptions, LocalQueue, MessageBus, MessageContext,
    QueueError, QueueMode, QueueSettings, RemoteInvoker, TrustedOrigin,
};
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, WolverineAliasRegistry, WolverineEndpointBinding, WolverineEnvelope,
    WolverineLimits, WolverineMetadata,
};
use raddle_serialization::{EndpointCodecs, Limits as CodecLimits, Registry};
use raddle_tcp::wolverine::{Consumer, WolverineTcp};
use raddle_tcp::{Error as TcpError, Limits};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use uuid::{Uuid, uuid};

const INGRESS: &str = "typed-tcp";
const STOCK: &str = "stock-tcp";
const QUESTION_ALIAS: &str = "raddle.rawtcp.request.v1";
const REPLY_ALIAS: &str = "raddle.rawtcp.reply.v1";
const CORRELATION: &str = "rust-rawtcp-correlation";

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Question {
    request_id: Uuid,
    text: String,
}

impl WireMessage for Question {
    const NAME: &'static str = "raddle.rawtcp.request";
    const VERSION: u32 = 1;
}

impl Request for Question {
    type Reply = Reply;
    type Error = Infallible;
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Reply {
    request_id: Uuid,
    text: String,
}

impl WireMessage for Reply {
    const NAME: &'static str = "raddle.rawtcp.reply";
    const VERSION: u32 = 1;
}

struct Ingress {
    bus: MessageBus,
    origin: TrustedOrigin,
}

impl Consumer for Ingress {
    async fn accept(&self, message: &WolverineEnvelope) -> Result<(), TcpError> {
        self.bus
            .dispatch(
                MessageContext::new(self.origin.clone(), message.envelope.clone(), Utc::now())
                    .with_return_data(message.metadata.clone()),
                true,
            )
            .await
            .map_err(|_| TcpError::Rejected)
    }

    fn acknowledged(&self, message: &WolverineEnvelope) {
        report(json!({
            "stage": "receipt", "direction": "received",
            "id": message.envelope.id(), "alias": message.metadata.message_type,
            "conversation": message.metadata.conversation_id, "correlation": message.metadata.correlation_id,
            "exchange": "Recieved/Acknowledged"
        }));
    }
}

struct InvokePeer(WolverineTcp);

impl RemoteInvoker for InvokePeer {
    fn request<'a>(
        &'a self,
        destination: &'a str,
        context: &'a MessageContext,
        reply_contract: &'a str,
    ) -> BoxFuture<'a, Result<Envelope, BusError>> {
        Box::pin(async move {
            if destination != STOCK || reply_contract != Reply::NAME {
                return Err(BusError::Invalid("unexpected TCP invocation route"));
            }
            let pending = self
                .0
                .send_request::<Reply>(context.envelope(), Some(CORRELATION))
                .await
                .map_err(|_| BusError::Invalid("Wolverine TCP request not confirmed"))?;
            report(json!({
                "stage": "receipt", "direction": "sent", "id": context.envelope().id(),
                "alias": QUESTION_ALIAS, "exchange": "Recieved/Acknowledged"
            }));
            pending
                .wait()
                .await
                .map_err(|_| BusError::Invalid("correlated TCP reply not observed"))
        })
    }
}

fn report(event: Value) {
    println!("{event}");
}

fn command(expected: &str) -> Result<(), Box<dyn Error>> {
    io::stdout().flush()?;
    let mut line = String::new();
    io::stdin().read_line(&mut line)?;
    if line.trim_end() != expected {
        return Err("unexpected fixture controller command".into());
    }
    Ok(())
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [listen, peer] = args.as_slice() else {
        return Err("usage: wolverine_tcp_peer LISTEN_PORT PEER_PORT".into());
    };
    let listen = SocketAddr::from((Ipv4Addr::LOCALHOST, listen.parse::<u16>()?));
    let peer = SocketAddr::from((Ipv4Addr::LOCALHOST, peer.parse::<u16>()?));
    if listen.port() == 0 {
        return Err("the fixture requires a configured reply port".into());
    }

    let mut registry = Registry::default();
    registry.json::<Question>()?;
    registry.json::<Reply>()?;
    let mut aliases = WolverineAliasRegistry::default();
    aliases.register_exact::<Question>(QUESTION_ALIAS)?;
    aliases.register_exact::<Reply>(REPLY_ALIAS)?;
    let binding = WolverineEndpointBinding::new(
        Arc::new(aliases),
        Arc::new(EndpointCodecs::new(
            Arc::new(registry),
            CodecLimits::default(),
        )?),
        WolverineLimits::default(),
        Arc::new(ReplyUriAllowlist::new()),
    )?;
    let (route, receiver) =
        WolverineTcp::bind(STOCK, listen, peer, Arc::new(binding), Limits::default()).await?;
    let origin = TrustedOrigin::authenticated("tcp-fixture", STOCK, None)?;
    let mut receive = BusBuilder::new(RuntimeBuilder::default().build());
    let (queue, runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Buffered,
        capacity: 8,
        parallelism: 1,
    })?;
    receive.local(INGRESS, queue.clone())?;
    receive.local("tcp-returns", queue.clone())?;
    receive.route::<Question>(INGRESS)?;
    receive.route::<Reply>("tcp-returns")?;
    receive.handle_returning(INGRESS, |question: Question, context| async move {
        let request = context
            .return_data::<WolverineMetadata>()
            .ok_or(QueueError::Handler)?;
        let reply = Reply {
            request_id: question.request_id,
            text: format!("rust:{}", question.text),
        };
        report(json!({
            "stage": "handler", "id": context.envelope().id(), "alias": QUESTION_ALIAS,
            "conversation": request.conversation_id, "correlation": request.correlation_id,
            "reply_requested": request.reply_requested, "reply_uri": request.reply_uri,
            "payload": question, "reply": reply
        }));
        Ok(reply)
    })?;
    receive.handle("tcp-returns", {
        let route = route.clone();
        move |_reply: Reply, context| {
            let route = route.clone();
            async move {
                let request = context
                    .return_data::<WolverineMetadata>()
                    .ok_or(QueueError::Handler)?;
                let response = context.envelope();
                route
                    .reply(request, response)
                    .await
                    .map_err(|_| QueueError::Handler)?;
                report(json!({
                    "stage": "receipt", "direction": "sent", "id": response.id(),
                    "conversation": request.id, "correlation": request.correlation_id,
                    "alias": REPLY_ALIAS, "exchange": "Recieved/Acknowledged"
                }));
                Ok(())
            }
        }
    })?;
    let ingress = Arc::new(Ingress {
        bus: receive.build(),
        origin: origin.clone(),
    });
    let mut caller = BusBuilder::new(RuntimeBuilder::default().build());
    caller.remote(STOCK, route.clone())?;
    caller.route::<Question>(STOCK)?;
    caller.remote_invoker(Arc::new(InvokePeer(route)), true);
    let caller = caller.build();

    let mut host = Host::new(Duration::from_secs(35))?;
    runner.attach(&mut host, INGRESS)?;
    let shutdown = host.handle();
    let hosted = tokio::spawn(host.run());
    let cancellation = CancellationToken::new();
    let receiver = tokio::spawn(receiver.run(ingress, cancellation.clone()));
    report(json!({"stage": "ready", "listen": listen.port(), "peer": peer.port()}));
    let result = async {
        command("go")?;
        let original = Question {
            request_id: uuid!("43b82e99-dc04-469b-a5a2-a754cbfbc3b2"),
            text: "rust-rawtcp-雪".into(),
        };
        let envelope = Envelope::encode(&original)?;
        let original_id = envelope.id();
        let expected = format!("clr:{}", original.text);
        let request_id = original.request_id;
        let context = MessageContext::new(origin, envelope, Utc::now());
        let result = caller
            .invoke_context(
                original,
                context,
                InvokeOptions {
                    timeout: Some(Duration::from_secs(35)),
                    remote_timeout: Duration::from_secs(35),
                    ..InvokeOptions::default()
                },
            )
            .await?;
        if result.request_id != request_id || result.text != expected {
            return Err("typed Wolverine reply did not match the original payload".into());
        }
        report(json!({
            "stage": "caller", "id": original_id, "correlation": CORRELATION, "payload": result
        }));
        command("stop")?;
        Ok::<(), Box<dyn Error>>(())
    }
    .await;
    cancellation.cancel();
    shutdown.shutdown();
    let (listener, worker) = tokio::join!(receiver, hosted);
    listener??;
    worker??;
    result?;
    if queue.snapshot().failed != 0 {
        return Err("typed TCP handler failed".into());
    }
    report(json!({"stage": "drained"}));
    Ok(())
}
