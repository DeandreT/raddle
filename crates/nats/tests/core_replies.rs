//! Managed Wolverine Core replies on a disposable, monitored loopback NATS server.
#![cfg(feature = "wolverine-interop")]

use std::sync::Arc;
use std::time::Duration;

use raddle::wire::{Envelope, WireMessage};
use raddle_nats::wolverine::{CoreReplyMode, WolverineNatsCodec, WolverineNatsPeer};
use raddle_nats::{Bounds, Clients, Core, CoreReceiver, Error, Route, Source};
use raddle_serialization::wolverine::uri::ReplyUriPrefix;
use raddle_serialization::wolverine::{
    ReplyUriAllowlist, WolverineAliasRegistry, WolverineDecoded, WolverineEndpointBinding,
    WolverineLimits, WolverineMetadata,
};
use raddle_serialization::{EndpointCodecs, Limits, Registry};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use uuid::Uuid;

type Test<T> = Result<T, Box<dyn std::error::Error>>;
const WAIT: Duration = Duration::from_secs(5);
const ALIAS: &str = "acme.echo.V1";

#[derive(Serialize, Deserialize)]
struct Echo(u32);
impl WireMessage for Echo {
    const NAME: &'static str = "acme.echo";
    const VERSION: u32 = 1;
}

fn codec() -> Test<WolverineNatsCodec> {
    let mut registry = Registry::default();
    registry.json::<Echo>()?;
    let mut aliases = WolverineAliasRegistry::default();
    aliases.register_exact::<Echo>(ALIAS)?;
    let mut allowed = ReplyUriAllowlist::new();
    allowed.allow_prefix(ReplyUriPrefix::NatsSubject {
        protocol: "nats".into(),
        prefix: "app.acme.".into(),
    })?;
    Ok(WolverineNatsCodec::new(Arc::new(
        WolverineEndpointBinding::new(
            Arc::new(aliases),
            Arc::new(EndpointCodecs::new(Arc::new(registry), Limits::default())?),
            WolverineLimits::default(),
            Arc::new(allowed),
        )?,
    )))
}

#[test]
fn caller_owned_targets_remain_literal_and_allowlisted() -> Test<()> {
    let codec = codec()?;
    let meta = WolverineMetadata::default();
    let manual = "app.acme.manual";
    let frame = codec.encode(&Envelope::encode(&Echo(1))?, &meta, Some(manual))?;
    assert_eq!(frame.reply_to.as_deref(), Some(manual));
    assert_eq!(codec.validate_reply_subject(&meta, Some(manual))?, manual);
    assert!(
        codec
            .validate_reply_subject(&meta, Some("app.acme2.manual"))
            .is_err()
    );
    Ok(())
}

// A same-connection delivery barrier puts the server-side snapshot after SUB/UNSUB.
async fn subscriptions(
    core: &Core,
    manual: &mut CoreReceiver,
    subject: &str,
    name: &str,
) -> Test<Vec<String>> {
    let marker = Envelope::encode(&Echo(99))?;
    core.send_subject(subject, &marker).await?;
    assert_eq!(
        manual
            .receive(WAIT)
            .await?
            .ok_or("missing marker")?
            .decode()?
            .id(),
        marker.id()
    );
    let port: u16 = std::env::var("RADDLE_NATS_MONITOR_PORT")?.parse()?;
    let mut socket = TcpStream::connect((std::net::Ipv4Addr::LOCALHOST, port)).await?;
    socket
        .write_all(b"GET /connz?subs=1 HTTP/1.0\r\nHost: localhost\r\n\r\n")
        .await?;
    let mut text = String::new();
    socket.take(1 << 20).read_to_string(&mut text).await?;
    let (_, body) = text
        .split_once("\r\n\r\n")
        .ok_or("missing monitor response")?;
    let report: serde_json::Value = serde_json::from_str(body)?;
    let conn = report["connections"]
        .as_array()
        .ok_or("connections")?
        .iter()
        .find(|row| row["name"] == name)
        .ok_or("named Core connection")?;
    let mut subjects: Vec<String> = serde_json::from_value(conn["subscriptions_list"].clone())?;
    assert_eq!(conn["subscriptions"], subjects.len());
    subjects.sort();
    Ok(subjects)
}

#[tokio::test]
#[ignore = "requires isolated loopback Core NATS and its HTTP monitor"]
async fn managed_core_reuses_correlates_and_withdraws_only_its_own_subscriptions() -> Test<()> {
    tokio::time::timeout(Duration::from_secs(30), exercise()).await?
}

async fn exercise() -> Test<()> {
    let name = format!("s35-{}", Uuid::new_v4().simple());
    let route = format!("app.acme.requests.{name}");
    let manual = format!("app.acme.manual.{name}");
    let port: u16 = std::env::var("RADDLE_NATS_PORT")?.parse()?;
    let client = Core::connect(
        &format!("nats://127.0.0.1:{port}"),
        async_nats::ConnectOptions::new().name(&name),
        vec![
            Route {
                alias: "echo".into(),
                subject: route.clone(),
            },
            Route {
                alias: "missing".into(),
                subject: format!("app.acme.absent.{name}"),
            },
        ],
        Bounds {
            // The mismatched conversation, echo and genuine reply can arrive together.
            prefetch: 3,
            ..Bounds::default()
        },
    )
    .await?;
    let clients = Clients::new(vec![("main".into(), "acme".into(), client)], vec![])?;
    assert!(clients.core("main", "other").is_err());
    let core = clients.core("main", "acme")?;
    let source = Source {
        client: "main".into(),
        tenant: "acme".into(),
        endpoint: "echo".into(),
    };
    let mut traffic = core.subscribe(&manual, None, source.clone()).await?;
    let mut requests = core.subscribe(&route, None, source).await?;
    let codec = codec()?;
    assert!(
        CoreReplyMode::Disabled
            .open(core, codec.clone())
            .await?
            .is_none()
    );
    assert!(
        CoreReplyMode::Managed {
            service: "svc",
            prefix: Some("app.other")
        }
        .open(core, codec.clone())
        .await
        .is_err()
    );
    let mut original = vec![manual.clone(), route];
    original.sort();
    assert_eq!(
        subscriptions(core, &mut traffic, &manual, &name).await?,
        original
    );

    let peer = WolverineNatsPeer::new(codec.clone(), None);
    let meta = WolverineMetadata {
        reply_requested: Some(ALIAS.into()),
        correlation_id: Some("trace".into()),
        tenant_id: Some("untrusted".into()),
        ..Default::default()
    };
    let a = Envelope::encode(&Echo(1))?;
    let b = Envelope::encode(&Echo(2))?;
    peer.send_core(core, "echo", &a, &meta, Some(&manual))
        .await?;
    let message = requests.receive(WAIT).await?.ok_or("manual request")?;
    assert_eq!(message.reply(), Some(manual.as_str()));
    peer.respond_core_allowlisted(&message, &meta, a.id(), &b)
        .await?;
    let reply = traffic.receive(WAIT).await?.ok_or("manual reply")?;
    assert_eq!(reply.source().tenant, "acme");
    assert!(
        matches!(codec.decode_core(&reply, None, None)?, WolverineDecoded::Message(m)
        if m.metadata.conversation_id == Some(a.id()))
    );

    let requester = CoreReplyMode::Managed {
        service: "svc.a",
        prefix: Some(" .app.acme. "),
    }
    .open(core, codec.clone())
    .await?
    .ok_or("requester")?;
    let base = requester.subject();
    assert!(base.starts_with("app.acme.wolverine.response.svc_a."));
    let mut active = original.clone();
    active.extend([base.to_owned(), format!("{base}.>")]);
    active.sort();
    assert_eq!(
        subscriptions(core, &mut traffic, &manual, &name).await?,
        active
    );

    let unknown = WolverineMetadata {
        reply_requested: Some("acme.unknown.V1".into()),
        ..meta.clone()
    };
    assert!(matches!(
        requester
            .request("echo", &Envelope::encode(&Echo(6))?, &unknown, WAIT)
            .await,
        Err(Error::Invalid("unknown reply alias"))
    ));
    // On this same connection and route the marker must be the very next delivery.
    let marker = Envelope::encode(&Echo(7))?;
    core.send("echo", &marker).await?;
    let next = requests
        .receive(WAIT)
        .await?
        .ok_or("missing route marker")?;
    assert_eq!(next.decode()?.id(), marker.id());

    let respond = async {
        let mut received = Vec::new();
        for _ in 0..2 {
            let message = requests.receive(WAIT).await?.ok_or("managed request")?;
            let WolverineDecoded::Message(m) = codec.decode_core(&message, None, None)? else {
                return Err::<(), Box<dyn std::error::Error>>("expected request".into());
            };
            let id = m.envelope.id();
            assert_eq!(message.source().tenant, "acme");
            assert_eq!(
                message.reply().ok_or("wire subject")?,
                format!("{base}.{}", id.simple())
            );
            assert_eq!(m.metadata.reply_uri, Some(format!("nats://subject/{base}")));
            received.push((message, m));
        }
        // A valid conversation on the other request's wire subject must be ignored.
        peer.respond_core_allowlisted(
            &received[0].0,
            &meta,
            received[1].1.envelope.id(),
            &Envelope::encode(&Echo(999))?,
        )
        .await?;
        for (message, request) in received.into_iter().rev() {
            let id = request.envelope.id();
            let answer = Envelope::encode(&request.envelope.decode::<Echo>()?)?;
            if id == a.id() {
                let response =
                    WolverineMetadata::for_response(&meta, id, answer.id(), answer.created_at());
                let frame = codec.encode(&answer, &response, None)?;
                core.send_wolverine_subject(base, None, frame.headers, frame.body)
                    .await?;
            } else {
                // Same subscription, alias, conversation and response flag. Only
                // the second response has an identity distinct from the request.
                peer.respond_core_allowlisted(&message, &meta, id, &request.envelope)
                    .await?;
                peer.respond_core_allowlisted(&message, &meta, id, &answer)
                    .await?;
            }
        }
        Ok(())
    };
    let (first, second, server) = tokio::join!(
        requester.request("echo", &a, &meta, WAIT),
        requester.request("echo", &b, &meta, WAIT),
        respond,
    );
    server?;
    for (reply, request) in [(first?, &a), (second?, &b)] {
        let WolverineDecoded::Message(reply) = reply else {
            return Err("expected typed reply".into());
        };
        assert_eq!(
            reply.envelope.decode::<Echo>()?.0,
            request.decode::<Echo>()?.0
        );
        assert_ne!(reply.envelope.id(), request.id());
        assert_eq!(reply.metadata.conversation_id, Some(request.id()));
        assert_eq!(reply.metadata.correlation_id, meta.correlation_id);
    }
    assert_eq!(
        subscriptions(core, &mut traffic, &manual, &name).await?,
        active
    );
    let cancelled = Envelope::encode(&Echo(3))?;
    let late = tokio::select! {
        result = requester.request("echo", &cancelled, &meta, WAIT) => {
            result?;
            return Err("unexpected early response".into());
        }
        message = requests.receive(WAIT) => message?.ok_or("cancelled request")?,
    };
    peer.respond_core_allowlisted(&late, &meta, cancelled.id(), &b)
        .await?;
    let unanswered = Envelope::encode(&Echo(4))?;
    assert!(matches!(
        requester
            .request("echo", &unanswered, &meta, Duration::from_millis(250))
            .await,
        Err(Error::Uncertain)
    ));
    assert!(requests.receive(WAIT).await?.is_some());
    let absent = Envelope::encode(&Echo(5))?;
    assert!(matches!(
        requester.request("missing", &absent, &meta, WAIT).await,
        Err(Error::NoResponders)
    ));
    requester.shutdown().await?;
    assert_eq!(
        subscriptions(core, &mut traffic, &manual, &name).await?,
        original
    );
    core.clone().close().await?;
    Ok(())
}
