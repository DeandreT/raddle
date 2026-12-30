//! Caller-selected remote aliases on the ordinary typed bus.
#![allow(clippy::unwrap_used)]

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chrono::Utc;
use futures_util::FutureExt;
use raddle::routing::EndpointAlias;
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle::{Request, RuntimeBuilder};
use raddle_messaging::{
    BoxFuture, BusBuilder, BusError, InvokeError, InvokeOptions, LocalQueue, MessageContext,
    QueueMode, QueueSettings, RemoteInvoker, RemoteResponder, ReplyHubInvoker, TrustedOrigin,
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

#[cfg(feature = "serialization-rpc")]
mod codec_rpc_support;

#[derive(Debug, Serialize, Deserialize)]
struct Query(u32);
impl WireMessage for Query {
    const NAME: &'static str = "endpoint.query";
    const VERSION: u32 = 1;
}
impl Request for Query {
    type Reply = Answer;
    type Error = Infallible;
}
#[derive(Debug, Serialize, Deserialize)]
struct Answer(u32);
impl WireMessage for Answer {
    const NAME: &'static str = "endpoint.answer";
    const VERSION: u32 = 1;
}

fn origin(source: &str) -> TrustedOrigin {
    TrustedOrigin::authenticated("trusted", source, None).unwrap()
}
fn alias(name: &str) -> EndpointAlias {
    EndpointAlias::try_new(name).unwrap()
}
fn context() -> MessageContext {
    let envelope = Envelope::encode(&Query(7))
        .unwrap()
        .with_header("tenant".into(), "forged".into())
        .unwrap()
        .with_header("user-id".into(), "visible".into())
        .unwrap();
    MessageContext::new(origin("caller"), envelope, Utc::now()).with_local_data(123u32)
}

struct Publisher;
impl Transport for Publisher {
    fn preflight_publish(&self, dest: &str, tenant: Option<&str>) -> Result<(), TransportError> {
        assert_eq!(tenant, Some("trusted"));
        if dest == "denied" {
            Err(TransportError::Rejected)
        } else {
            Ok(())
        }
    }
    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        panic!("ordinary publication must not handle RPC")
    }
}

#[derive(Default)]
struct Adapter(AtomicUsize);
impl RemoteInvoker for Adapter {
    fn request<'a>(
        &'a self,
        dest: &'a str,
        ctx: &'a MessageContext,
        reply: &'a str,
    ) -> BoxFuture<'a, Result<Envelope, BusError>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        assert_eq!(reply, Answer::NAME);
        assert_eq!(ctx.origin(), &origin("caller"));
        assert!(ctx.local_data::<u32>().is_none());
        Box::pin(async move {
            match dest {
                "a" => Ok(Envelope::encode(&Answer(1))?),
                "b" => {
                    assert_eq!(ctx.envelope().headers()["user-id"], "visible");
                    Ok(Envelope::encode(&Answer(2))?)
                }
                "negative" => Err(BusError::RemoteFailure),
                "wrong" => Ok(Envelope::encode(&Query(0))?),
                _ => panic!("unexpected adapter admission"),
            }
        })
    }
}

#[tokio::test]
async fn explicit_alias_overrides_local_and_unique_routes_without_changing_defaults() {
    for local in [false, true] {
        let mut runtime = RuntimeBuilder::default();
        if local {
            runtime.handle(|_: Query| async { Ok(Answer(0)) }).unwrap();
        }
        let mut builder = BusBuilder::new(runtime.build());
        for name in ["a", "b", "negative", "wrong"] {
            builder.remote(name, Publisher).unwrap();
        }
        builder.route::<Query>("a").unwrap();
        builder
            .register_uri_scheme("service", |uri| {
                (uri.host_str() == Some("chosen")).then(|| alias("b"))
            })
            .unwrap();
        let adapter = Arc::new(Adapter::default());
        builder.remote_invoker(adapter.clone(), true);
        let bus = builder.build();
        let b = bus.resolve_endpoint_uri("service://chosen").unwrap();
        assert!(bus.resolve_endpoint_uri("service://unknown").is_err());
        assert_eq!(
            bus.invoke_at_context(&b, Query(7), context(), Default::default())
                .await
                .unwrap()
                .0,
            2
        );
        assert_eq!(
            bus.invoke_at(&alias("a"), Query(7), origin("caller"))
                .await
                .unwrap()
                .0,
            1
        );
        assert!(matches!(
            bus.invoke_at(&alias("negative"), Query(7), origin("caller"))
                .await,
            Err(InvokeError::Bus(BusError::RemoteFailure))
        ));
        assert!(matches!(
            bus.invoke_at(&alias("wrong"), Query(7), origin("caller"))
                .await,
            Err(InvokeError::Bus(BusError::Wire(_)))
        ));
        assert_eq!(adapter.0.load(Ordering::SeqCst), 4);
        assert_eq!(
            bus.invoke(Query(7), origin("caller")).await.unwrap().0,
            if local { 0 } else { 1 }
        );
        assert_eq!(adapter.0.load(Ordering::SeqCst), if local { 4 } else { 5 });
    }
}

#[tokio::test]
async fn invalid_or_disabled_choices_never_enter_the_adapter() {
    let adapter = Arc::new(Adapter::default());
    for enabled in [true, false] {
        let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
        let (queue, _runner) = LocalQueue::new(QueueSettings {
            mode: QueueMode::Buffered,
            capacity: 1,
            parallelism: 1,
        })
        .unwrap();
        builder.local("local", queue).unwrap();
        for name in ["a", "denied"] {
            builder.remote(name, Publisher).unwrap();
        }
        builder.remote_invoker(adapter.clone(), enabled);
        let bus = builder.build();
        let a = alias("a");
        let options = InvokeOptions {
            allow_remote: !enabled,
            ..Default::default()
        };
        assert!(matches!(
            bus.invoke_at_context(&a, Query(7), context(), options)
                .await,
            Err(InvokeError::Bus(BusError::RemoteDisabled))
        ));
        if !enabled {
            continue;
        }
        assert!(matches!(
            bus.invoke_at(&alias("missing"), Query(7), origin("caller"))
                .await,
            Err(InvokeError::Bus(BusError::NoRoute))
        ));
        assert!(matches!(
            bus.invoke_at(&alias("local"), Query(7), origin("caller"))
                .await,
            Err(InvokeError::Bus(BusError::RemoteDisabled))
        ));
        assert!(matches!(
            bus.invoke_at(&alias("denied"), Query(7), origin("caller"))
                .await,
            Err(InvokeError::Bus(BusError::Transport(
                TransportError::Rejected
            )))
        ));
        assert!(matches!(
            bus.invoke_at_context(&a, Query(8), context(), Default::default())
                .await,
            Err(InvokeError::Bus(BusError::Invalid(_)))
        ));
        let cancelled = context();
        cancelled.cancellation().cancel();
        assert!(matches!(
            bus.invoke_at_context(&a, Query(7), cancelled, Default::default())
                .await,
            Err(InvokeError::Cancelled)
        ));
    }
    assert_eq!(adapter.0.load(Ordering::SeqCst), 0);
}

#[derive(Clone)]
struct Wire(mpsc::UnboundedSender<(String, Envelope)>);
impl Transport for Wire {
    async fn publish(&self, dest: &str, envelope: &Envelope) -> Result<(), TransportError> {
        self.0
            .send((dest.to_owned(), envelope.clone()))
            .map_err(|_| TransportError::Transient)
    }
}

#[tokio::test(start_paused = true)]
async fn ambiguous_routes_target_distinct_authenticated_peers_and_release_waiters() {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let wire = Wire(tx);
    let hub = Arc::new(
        ReplyHubInvoker::new(
            wire.clone(),
            1,
            "replies",
            [("a".into(), "first".into()), ("b".into(), "second".into())],
        )
        .unwrap(),
    );
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    for name in ["a", "b"] {
        builder.remote(name, Publisher).unwrap();
        builder.route::<Query>(name).unwrap();
    }
    builder.remote("unbound", Publisher).unwrap();
    builder.remote_invoker(hub.clone(), true);
    let bus = builder.build();
    assert!(matches!(
        bus.invoke(Query(7), origin("caller")).await,
        Err(InvokeError::Bus(BusError::Ambiguous))
    ));
    assert!(matches!(
        bus.invoke_at(&alias("unbound"), Query(7), origin("caller"))
            .await,
        Err(InvokeError::Bus(BusError::RemoteDisabled))
    ));
    assert_eq!(hub.pending().unwrap(), 0);
    assert!(rx.try_recv().is_err());
    for (name, source, other, increment) in
        [("a", "first", "second", 1), ("b", "second", "first", 2)]
    {
        let mut runtime = RuntimeBuilder::default();
        runtime
            .handle(move |Query(n): Query| async move { Ok(Answer(n + increment)) })
            .unwrap();
        let mut peer =
            RemoteResponder::new(wire.clone(), runtime.build(), ["replies".into()]).unwrap();
        peer.handle::<Query>().unwrap();
        let dest = alias(name);
        for reason in ["cancel", "timeout", "success"] {
            let ctx = context();
            let stop = ctx.cancellation().clone();
            let id = ctx.envelope().id();
            let options = InvokeOptions {
                remote_timeout: Duration::from_millis(10),
                ..Default::default()
            };
            let mut call = Box::pin(bus.invoke_at_context(&dest, Query(7), ctx, options));
            assert!(call.as_mut().now_or_never().is_none());
            let (target, request) = rx.try_recv().unwrap();
            assert_eq!(target, name);
            assert_eq!(request.id(), id);
            assert_eq!(hub.pending().unwrap(), 1);
            if reason == "cancel" {
                stop.cancel();
                assert!(matches!(call.as_mut().await, Err(InvokeError::Cancelled)));
            }
            if reason == "timeout" {
                tokio::time::advance(Duration::from_millis(11)).await;
                assert!(matches!(call.as_mut().await, Err(InvokeError::TimedOut)));
            }
            peer.respond(&MessageContext::new(origin("caller"), request, Utc::now()))
                .await
                .unwrap();
            let (target, reply) = rx.try_recv().unwrap();
            assert_eq!(target, "replies");
            assert!(!hub.accept_reply(&origin(other), reply.clone()).unwrap());
            assert_eq!(
                hub.accept_reply(&origin(source), reply).unwrap(),
                reason == "success"
            );
            if reason == "success" {
                assert_eq!(call.await.unwrap().0, 7 + increment);
            }
            assert_eq!(hub.pending().unwrap(), 0);
            assert!(rx.try_recv().is_err());
        }
    }
}

#[cfg(feature = "serialization-rpc")]
#[tokio::test]
async fn selected_reply_version_is_checked_before_waiter_capacity() {
    use codec_rpc_support::{Double, codecs, reply_frame, selected};
    #[derive(Serialize, Deserialize)]
    struct ChangedRequest {
        number: u32,
    }
    impl WireMessage for ChangedRequest {
        const NAME: &'static str = Double::NAME;
        const VERSION: u32 = Double::VERSION;
    }
    #[derive(Debug, Serialize, Deserialize)]
    struct ChangedAnswer {
        number: u32,
    }
    impl WireMessage for ChangedAnswer {
        const NAME: &'static str = codec_rpc_support::Answer::NAME;
        const VERSION: u32 = codec_rpc_support::Answer::VERSION + 1;
    }
    impl Request for ChangedRequest {
        type Reply = ChangedAnswer;
        type Error = Infallible;
    }
    let (tx, mut rx) = mpsc::unbounded_channel();
    let media = "binary/messagepack";
    let profile = codecs(media);
    let hub = Arc::new(
        ReplyHubInvoker::new(Wire(tx), 1, "replies", [("b".into(), "second".into())])
            .unwrap()
            .with_selected_rpc(selected(profile.clone()))
            .unwrap(),
    );
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.remote("b", Publisher).unwrap();
    builder.remote_invoker(hub.clone(), true);
    let bus = builder.build();
    let b = alias("b");
    let mut call = Box::pin(bus.invoke_at(&b, Double { number: 21 }, origin("caller")));
    assert!(call.as_mut().now_or_never().is_none());
    let (name, request) = rx.try_recv().unwrap();
    assert_eq!(name, "b");
    assert_eq!(hub.pending().unwrap(), 1);
    assert!(matches!(
        bus.invoke_at(&b, ChangedRequest { number: 21 }, origin("caller"))
            .await,
        Err(InvokeError::Bus(BusError::Invalid(
            "selected RPC reply contract mismatch"
        )))
    ));
    assert!(matches!(
        bus.invoke_at(&b, Query(7), origin("caller")).await,
        Err(InvokeError::Bus(BusError::Invalid(
            "unconfigured selected RPC pair"
        )))
    ));
    assert!(rx.try_recv().is_err());
    assert_eq!(hub.pending().unwrap(), 1);
    let body = profile
        .encode(&Envelope::encode(&codec_rpc_support::Answer { number: 42 }).unwrap())
        .unwrap();
    assert!(
        hub.accept_reply(&origin("second"), reply_frame(&request, media, Some(body)))
            .unwrap()
    );
    assert_eq!(call.await.unwrap().number, 42);
    assert_eq!(hub.pending().unwrap(), 0);
}

#[cfg(feature = "serialization-rpc")]
#[tokio::test]
async fn tcp_request_alias_must_match_the_selected_codec_before_admission() {
    use codec_rpc_support::{Double, codecs, selected};
    use raddle_tcp::{Endpoint, Limits};
    let endpoint = || Endpoint::try_new("127.0.0.1", 1).unwrap();
    let media = "binary/messagepack";
    let transport = raddle_tcp::Publisher::try_new(
        [
            ("a".into(), endpoint()),
            ("b".into(), endpoint()),
            ("plain".into(), endpoint()),
        ]
        .into(),
        Limits::default(),
    )
    .unwrap()
    .with_codecs("a", codecs(media))
    .unwrap()
    .with_codecs("b", codecs("binary/protobuf"))
    .unwrap();
    let query = Double { number: 1 };
    let envelope = Envelope::encode(&query).unwrap();
    transport
        .preflight_rpc_codec("a", &envelope, Some(media))
        .unwrap();
    transport
        .preflight_rpc_codec("plain", &envelope, None)
        .unwrap();
    assert!(transport.preflight_rpc_codec("a", &envelope, None).is_err());
    assert!(
        transport
            .preflight_rpc_codec("a", &Envelope::encode(&Query(1)).unwrap(), Some(media))
            .is_err()
    );
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    let names = ["b", "plain", "absent"];
    for name in names {
        builder.remote(name, Publisher).unwrap();
    }
    let hub = Arc::new(
        ReplyHubInvoker::new(
            transport,
            1,
            "replies",
            names.map(|n| (n.into(), "peer".into())),
        )
        .unwrap()
        .with_selected_rpc(selected(codecs(media)))
        .unwrap(),
    );
    builder.remote_invoker(hub.clone(), true);
    let bus = builder.build();
    for name in names {
        assert!(matches!(
            bus.invoke_at(&alias(name), Double { number: 1 }, origin("caller"))
                .now_or_never(),
            Some(Err(InvokeError::Bus(BusError::Transport(
                TransportError::Rejected
            ))))
        ));
        assert_eq!(hub.pending().unwrap(), 0);
    }
}
