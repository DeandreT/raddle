use std::{error::Error, net::SocketAddr, process::Stdio, sync::Arc, time::Duration};

use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle_messaging::{
    BusBuilder, BusError, LocalQueue, MessageBus, MessageContext, MissingResponse, QueueError,
    QueueMode, QueueSettings, TrustedOrigin,
};
use raddle_servicebus::{Connection, HeldMessage, Publisher, Receiver, Source};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio::{io::AsyncBufReadExt, process::Command};
use uuid::Uuid;

type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

const HOST: &str = "raddle.servicebus.windows.net";
const REQUESTS: &str = "rpc-requests";
const REPLIES: &str = "caller-response-queue";
const NEIGHBOR: &str = "rpc-neighbor";
const CALL: &str = "remote-query";
const RETURN: &str = "configured-reply";
const CALLER: &str = "caller";
const RESPONDER: &str = "responder";
const HANDLE: &str = "handle-implicit-ping";
const OTHER_HANDLER: &str = "other-handler";
const OBSERVE: &str = "observe-implicit-pong";
const WAIT: Duration = Duration::from_secs(8);
const EMPTY: Duration = Duration::from_millis(250);

struct SharedPublisher(Arc<Publisher>);

impl Transport for SharedPublisher {
    async fn publish(&self, alias: &str, envelope: &Envelope) -> Result<(), TransportError> {
        self.0.publish(alias, envelope).await
    }
}

#[derive(Serialize, Deserialize)]
struct Ping(Uuid);

impl WireMessage for Ping {
    const NAME: &'static str = "fixture.implicit-ping";
    const VERSION: u32 = 1;
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Pong(Uuid);

impl WireMessage for Pong {
    const NAME: &'static str = "fixture.implicit-pong";
    const VERSION: u32 = 1;
}

#[derive(Serialize, Deserialize)]
struct PongV2(Uuid);

impl WireMessage for PongV2 {
    const NAME: &'static str = Pong::NAME;
    const VERSION: u32 = 2;
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Notice(Uuid);

impl WireMessage for Notice {
    const NAME: &'static str = "fixture.ping-notice";
    const VERSION: u32 = 1;
}

#[derive(Serialize, Deserialize)]
struct Multiple(Uuid, Uuid);

impl WireMessage for Multiple {
    const NAME: &'static str = "fixture.multiple-implicit-pongs";
    const VERSION: u32 = 1;
}

#[derive(Serialize, Deserialize)]
struct Empty;

impl WireMessage for Empty {
    const NAME: &'static str = "fixture.empty-return";
    const VERSION: u32 = 1;
}

#[derive(Serialize, Deserialize)]
struct OrdinaryEmpty;

impl WireMessage for OrdinaryEmpty {
    const NAME: &'static str = "fixture.ordinary-empty-return";
    const VERSION: u32 = 1;
}

#[derive(Serialize, Deserialize)]
struct Fanout;

impl WireMessage for Fanout {
    const NAME: &'static str = "fixture.ambiguous-response-owner";
    const VERSION: u32 = 1;
}

async fn receive(receiver: &mut Receiver) -> TestResult<HeldMessage> {
    receiver
        .receive(1, WAIT)
        .await?
        .pop()
        .ok_or_else(|| "missing broker delivery".into())
}

async fn dispatch_one(
    bus: &MessageBus,
    receiver: &mut Receiver,
    origin: TrustedOrigin,
) -> TestResult<Uuid> {
    let mut held = receive(receiver).await?;
    let envelope = held.decode()?;
    let id = envelope.id();
    bus.dispatch(MessageContext::new(origin, envelope, Utc::now()), true)
        .await?;
    receiver.complete(&mut held).await?;
    Ok(id)
}

async fn take<M: WireMessage>(receiver: &mut Receiver) -> TestResult<(M, Envelope)> {
    let mut held = receive(receiver).await?;
    let envelope = held.decode()?;
    let message = envelope.decode::<M>()?;
    receiver.complete(&mut held).await?;
    Ok((message, envelope))
}

async fn reject_ambiguous(
    bus: &MessageBus,
    receiver: &mut Receiver,
    origin: &TrustedOrigin,
) -> TestResult {
    let mut held = receive(receiver).await?;
    let result = bus
        .dispatch(
            MessageContext::new(origin.clone(), held.decode()?, Utc::now()),
            true,
        )
        .await;
    assert!(matches!(result, Err(BusError::Ambiguous)));
    assert!(!held.is_settled());
    receiver
        .dead_letter(&mut held, "ambiguous fixture response")
        .await?;
    Ok(())
}

async fn exchange(caller: &Connection, peer: &Connection) -> TestResult {
    let caller_origin = TrustedOrigin::authenticated("fixture", CALLER, None)?;
    let responder_origin = TrustedOrigin::authenticated("fixture", RESPONDER, None)?;
    let calls = Arc::new(caller.publisher([(CALL.into(), REQUESTS.into())]).await?);
    let outgoing = Arc::new(
        peer.publisher([
            (RETURN.into(), REPLIES.into()),
            (NEIGHBOR.into(), NEIGHBOR.into()),
        ])
        .await?,
    );
    let settings = QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    };
    let (caller_queue, _caller_runner) = LocalQueue::new(settings)?;
    let (peer_queue, _peer_runner) = LocalQueue::new(settings)?;
    let (observed, mut observations) = mpsc::channel(2);
    let (failure, mut failures) = mpsc::channel(2);
    let (local_notice, mut local_notices) = mpsc::channel(1);
    let rejected_notice = Uuid::new_v4();
    let mut sender = BusBuilder::new(RuntimeBuilder::default().build());
    sender.remote(CALL, SharedPublisher(calls.clone()))?;
    sender.route::<Ping>(CALL)?;
    sender.route::<Multiple>(CALL)?;
    sender.route::<Empty>(CALL)?;
    sender.route::<OrdinaryEmpty>(CALL)?;
    sender.route::<Fanout>(CALL)?;
    sender.local(OBSERVE, caller_queue.clone())?;
    sender.route::<Pong>(OBSERVE)?;
    sender.route::<MissingResponse>(OBSERVE)?;
    sender.handle(OBSERVE, move |pong: Pong, context: MessageContext| {
        let observed = observed.clone();
        async move {
            observed
                .send((
                    pong,
                    context.envelope().causation_id(),
                    context.correlation_id(),
                ))
                .await
                .map_err(|_| QueueError::Handler)
        }
    })?;
    sender.handle(
        OBSERVE,
        move |notice: MissingResponse, context: MessageContext| {
            let failure = failure.clone();
            async move {
                failure
                    .send((
                        notice,
                        context.envelope().causation_id(),
                        context.correlation_id(),
                    ))
                    .await
                    .map_err(|_| QueueError::Handler)
            }
        },
    )?;
    let sender = sender.build();

    let mut responder = BusBuilder::new(RuntimeBuilder::default().build());
    for alias in [RETURN, NEIGHBOR] {
        responder.remote(alias, SharedPublisher(outgoing.clone()))?;
    }
    responder.response_route(&caller_origin, RETURN)?;
    responder.route::<Pong>(NEIGHBOR)?;
    responder.route::<Notice>(NEIGHBOR)?;
    responder.local(HANDLE, peer_queue.clone())?;
    responder.local(OTHER_HANDLER, peer_queue.clone())?;
    responder.route::<Ping>(HANDLE)?;
    responder.route::<Notice>(HANDLE)?;
    responder.route::<Multiple>(HANDLE)?;
    responder.route::<Empty>(HANDLE)?;
    responder.route::<OrdinaryEmpty>(HANDLE)?;
    responder.route::<Fanout>(HANDLE)?;
    responder.route::<Fanout>(OTHER_HANDLER)?;
    for header in ["raddle-response-to", "raddle-required-response"] {
        assert!(matches!(
            responder.propagate_header(header),
            Err(BusError::Invalid(_))
        ));
    }
    responder.handle_returning(HANDLE, |ping: Ping, _| async move {
        Ok((Pong(ping.0), Notice(ping.0)))
    })?;
    responder.handle(HANDLE, {
        let queue = peer_queue.clone();
        move |notice: Notice, context: MessageContext| {
            let local_notice = local_notice.clone();
            let queue = queue.clone();
            async move {
                assert_eq!(queue.snapshot().active, 1);
                if notice.0 == rejected_notice {
                    return Err(QueueError::Handler);
                }
                local_notice
                    .send((notice, context.envelope().causation_id()))
                    .await
                    .map_err(|_| QueueError::Handler)
            }
        }
    })?;
    responder.handle_returning(
        HANDLE,
        |request: Multiple, context: MessageContext| async move {
            assert_eq!(context.origin().tenant(), "fixture");
            assert_eq!(context.origin().source(), CALLER);
            Ok((Pong(request.0), Notice(request.0), Pong(request.1)))
        },
    )?;
    responder.handle_returning(HANDLE, |_: Empty, _| async { Ok(()) })?;
    responder.handle(HANDLE, |_: OrdinaryEmpty, _| async { Ok(()) })?;
    for alias in [HANDLE, OTHER_HANDLER] {
        responder.handle(alias, |_: Fanout, _| async {
            panic!("ambiguous handler ran")
        })?;
    }
    let responder = responder.build();

    let mut requests = peer
        .receiver(Source::Queue(REQUESTS.into()), None, 0)
        .await?;
    let mut replies = caller
        .receiver(Source::Queue(REPLIES.into()), None, 0)
        .await?;
    let mut neighbor = caller
        .receiver(Source::Queue(NEIGHBOR.into()), None, 0)
        .await?;

    let ping = Ping(Uuid::new_v4());
    let sent = sender
        .send_requiring_response::<_, Pong>(&ping, RETURN)
        .await?;
    assert_eq!(peer_queue.snapshot().completed, 0);
    dispatch_one(&responder, &mut requests, caller_origin.clone()).await?;
    let (notice, envelope) = take::<Notice>(&mut neighbor).await?;
    assert_eq!(notice, Notice(ping.0));
    assert_eq!(envelope.causation_id(), Some(sent));
    assert_eq!(local_notices.try_recv()?, (Notice(ping.0), Some(sent)));
    dispatch_one(&sender, &mut replies, responder_origin.clone()).await?;
    assert_eq!(observations.try_recv()?, (Pong(ping.0), Some(sent), sent));
    assert!(
        neighbor.receive(1, EMPTY).await?.is_empty(),
        "Pong leaked to publication"
    );
    assert!(
        replies.receive(1, EMPTY).await?.is_empty(),
        "extra caller response"
    );
    eprintln!(
        "one Pong reached the caller; Notice reached its neighbor and a second handler on the same one-slot inline queue"
    );

    let ordinary = Ping(Uuid::new_v4());
    sender.send(&ordinary, caller_origin.clone()).await?;
    dispatch_one(&responder, &mut requests, caller_origin.clone()).await?;
    assert_eq!(take::<Pong>(&mut neighbor).await?.0, Pong(ordinary.0));
    assert_eq!(take::<Notice>(&mut neighbor).await?.0, Notice(ordinary.0));
    assert_eq!(local_notices.try_recv()?.0, Notice(ordinary.0));
    assert!(replies.receive(1, EMPTY).await?.is_empty());
    assert_eq!(caller_queue.snapshot().completed, 1);
    eprintln!("ordinary send published both returned values without a caller response");

    let wrong = Ping(Uuid::new_v4());
    let sent = sender
        .send_requiring_response::<_, PongV2>(&wrong, RETURN)
        .await?;
    dispatch_one(&responder, &mut requests, caller_origin.clone()).await?;
    assert_eq!(take::<Pong>(&mut neighbor).await?.0, Pong(wrong.0));
    assert_eq!(take::<Notice>(&mut neighbor).await?.0, Notice(wrong.0));
    assert_eq!(local_notices.try_recv()?, (Notice(wrong.0), Some(sent)));
    dispatch_one(&sender, &mut replies, responder_origin.clone()).await?;
    let (failure, parent, correlation) = failures.try_recv()?;
    assert_eq!(
        failure,
        MissingResponse {
            contract: PongV2::NAME.into(),
            version: PongV2::VERSION
        }
    );
    assert_eq!((parent, correlation), (Some(sent), sent));
    assert!(observations.try_recv().is_err());
    assert_eq!(caller_queue.snapshot().completed, 2);
    assert_eq!(peer_queue.snapshot().completed, 6);
    eprintln!("wrong schema version notified the caller and both ordinary returns progressed");

    let empty_ids = [
        sender
            .send_requiring_response::<_, Pong>(&Empty, RETURN)
            .await?,
        sender
            .send_requiring_response::<_, Pong>(&OrdinaryEmpty, RETURN)
            .await?,
    ];
    for sent in empty_ids {
        dispatch_one(&responder, &mut requests, caller_origin.clone()).await?;
        dispatch_one(&sender, &mut replies, responder_origin.clone()).await?;
        let (failure, parent, correlation) = failures.try_recv()?;
        assert_eq!(
            failure,
            MissingResponse {
                contract: Pong::NAME.into(),
                version: Pong::VERSION
            }
        );
        assert_eq!((parent, correlation), (Some(sent), sent));
    }
    assert_eq!(caller_queue.snapshot().completed, 4);
    eprintln!(
        "unit-returning and ordinary successful inline handlers each sent exactly one correlated MissingResponse"
    );

    let first = Uuid::new_v4();
    let second = Uuid::new_v4();
    for (first, notice_fails) in [(first, false), (rejected_notice, true)] {
        let sent = sender
            .send_requiring_response::<_, Pong>(&Multiple(first, second), RETURN)
            .await?;
        let mut held = receive(&mut requests).await?;
        let envelope = held.decode()?;
        assert_eq!(envelope.id(), sent);
        let result = responder
            .dispatch(
                MessageContext::new(caller_origin.clone(), envelope, Utc::now()),
                true,
            )
            .await;
        if notice_fails {
            assert!(matches!(result, Err(BusError::Queue(QueueError::Handler))));
            assert!(!held.is_settled());
            requests
                .dead_letter(&mut held, "notice handler failed")
                .await?;
            assert!(local_notices.try_recv().is_err());
        } else {
            result?;
            requests.complete(&mut held).await?;
            assert_eq!(local_notices.try_recv()?, (Notice(first), Some(sent)));
        }
        let (notice, published) = take::<Notice>(&mut neighbor).await?;
        assert_eq!(notice, Notice(first));
        assert_eq!(published.causation_id(), Some(sent));

        let mut received_values = Vec::new();
        let mut reply_ids = Vec::new();
        for _ in 0..2 {
            let id = dispatch_one(&sender, &mut replies, responder_origin.clone()).await?;
            reply_ids.push(id);
            let (Pong(value), parent, correlation) = observations.try_recv()?;
            assert_eq!((parent, correlation), (Some(sent), sent));
            received_values.push(value);
        }
        assert_ne!(reply_ids[0], reply_ids[1]);
        received_values.sort_unstable();
        let mut expected = [first, second];
        expected.sort_unstable();
        assert_eq!(received_values, expected);
        if notice_fails {
            eprintln!(
                "dispatch returned the Notice failure and both matching Pong replies still reached the caller"
            );
        } else {
            eprintln!(
                "two distinct correlated Pong returns reached the caller's ordinary handler; only Notice used publication"
            );
        }
    }

    let other_tenant = TrustedOrigin::authenticated("other-tenant", CALLER, None)?;
    for (alias, origin) in [
        (NEIGHBOR, &caller_origin),
        (RETURN, &other_tenant),
        (RETURN, &responder_origin),
    ] {
        sender
            .send_requiring_response::<_, Pong>(&Multiple(first, second), alias)
            .await?;
        let mut held = receive(&mut requests).await?;
        let outcome = responder
            .dispatch(
                MessageContext::new(origin.clone(), held.decode()?, Utc::now()),
                true,
            )
            .await;
        assert!(matches!(
            outcome,
            Err(BusError::Invalid(
                "response route is missing or not allowed for sender"
            ))
        ));
        assert!(!held.is_settled());
        requests
            .dead_letter(&mut held, "unapproved response binding")
            .await?;
    }
    sender
        .send_requiring_response::<_, Pong>(&Fanout, RETURN)
        .await?;
    reject_ambiguous(&responder, &mut requests, &caller_origin).await?;
    assert_eq!(peer_queue.snapshot().completed, 11);
    assert_eq!(caller_queue.snapshot().completed, 8);
    for receiver in [&mut requests, &mut replies, &mut neighbor] {
        assert!(receiver.receive(1, EMPTY).await?.is_empty());
    }
    eprintln!(
        "unapproved reply alias, different trusted tenant or source, and ambiguous handler fan-out sent nothing"
    );
    for receiver in [requests, replies, neighbor] {
        receiver.close().await?;
    }
    drop((sender, responder));
    for publisher in [calls, outgoing] {
        Arc::try_unwrap(publisher)
            .map_err(|_| "publisher still in use")?
            .close()
            .await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn declared_return_reaches_sender_and_other_values_follow_publication_routes() -> TestResult {
    with_broker(exchange).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn handler_explicitly_responds_to_sender_without_publishing_the_response() -> TestResult {
    with_broker(explicit_exchange).await
}

struct AttemptProbe(mpsc::UnboundedSender<Uuid>);

impl Transport for AttemptProbe {
    async fn publish(&self, alias: &str, envelope: &Envelope) -> Result<(), TransportError> {
        assert_eq!(alias, RETURN);
        let value = envelope
            .decode::<Pong>()
            .map_err(|_| TransportError::Rejected)?
            .0;
        self.0.send(value).map_err(|_| TransportError::Rejected)?;
        if value.is_nil() {
            return Err(TransportError::Transient);
        }
        std::future::pending().await
    }
}

#[tokio::test]
async fn explicit_clones_cannot_overlap_or_retry_an_uncertain_send() -> TestResult {
    let origin = TrustedOrigin::authenticated("fixture", CALLER, None)?;
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    let (attempts, mut observed) = mpsc::unbounded_channel();
    builder.remote(RETURN, AttemptProbe(attempts))?;
    builder.response_route(&origin, RETURN)?;
    for name in [HANDLE, OTHER_HANDLER] {
        let (queue, _runner) = LocalQueue::new(QueueSettings {
            mode: QueueMode::Inline,
            capacity: 1,
            parallelism: 1,
        })?;
        builder.local(name, queue)?;
        builder.route::<Fanout>(name)?;
        builder.handle(name, |_: Fanout, _| async {
            panic!("addressed fanout ran")
        })?;
    }
    builder.route::<Ping>(HANDLE)?;
    builder.handle(HANDLE, |ping: Ping, ctx: MessageContext| async move {
        let other = ctx.clone();
        let pong = Pong(ping.0);
        if ping.0.is_nil() {
            assert!(matches!(
                ctx.respond_to_sender(&pong).await,
                Err(BusError::Transport(TransportError::Transient))
            ));
        } else {
            let mut attempt = std::pin::pin!(ctx.respond_to_sender(&pong));
            tokio::select! {
                biased;
                _ = &mut attempt => panic!("probe should remain pending"),
                () = std::future::ready(()) => {}
            }
            assert!(matches!(
                other.respond_to_sender(&pong).await,
                Err(BusError::Invalid(_))
            ));
        }
        assert!(matches!(
            other.respond_to_sender(&pong).await,
            Err(BusError::Invalid(_))
        ));
        Ok(())
    })?;
    let bus = builder.build();
    let addressed = |env: Envelope| -> TestResult<MessageContext> {
        Ok(MessageContext::new(
            origin.clone(),
            env.with_header("raddle-response-to".into(), RETURN.into())?,
            Utc::now(),
        ))
    };
    assert!(matches!(
        bus.dispatch(addressed(Envelope::encode(&Fanout)?)?, true)
            .await,
        Err(BusError::Ambiguous)
    ));
    for id in [Uuid::nil(), Uuid::new_v4()] {
        tokio::time::timeout(
            WAIT,
            bus.dispatch(addressed(Envelope::encode(&Ping(id))?)?, true),
        )
        .await??;
        assert_eq!(observed.try_recv()?, id);
        assert!(observed.try_recv().is_err());
    }
    Ok(())
}

async fn explicit_exchange(caller: &Connection, peer: &Connection) -> TestResult {
    let origin = TrustedOrigin::authenticated("fixture", CALLER, None)?;
    let peer_origin = TrustedOrigin::authenticated("fixture", RESPONDER, None)?;
    let settings = QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    };
    let (inbox, _caller) = LocalQueue::new(settings)?;
    let (work, _peer) = LocalQueue::new(settings)?;
    let calls = Arc::new(caller.publisher([(CALL.into(), REQUESTS.into())]).await?);
    let outgoing = Arc::new(
        peer.publisher([
            (RETURN.into(), REPLIES.into()),
            (NEIGHBOR.into(), NEIGHBOR.into()),
        ])
        .await?,
    );
    let mut sender = BusBuilder::new(RuntimeBuilder::default().build());
    sender.remote(CALL, SharedPublisher(calls.clone()))?;
    sender.route::<Ping>(CALL)?;
    sender.local(OBSERVE, inbox.clone())?;
    sender.route::<Pong>(OBSERVE)?;
    let (seen, mut replies_seen) = mpsc::unbounded_channel();
    sender.handle(OBSERVE, move |pong: Pong, ctx: MessageContext| {
        let seen = seen.clone();
        async move {
            seen.send((
                pong,
                ctx.envelope().id(),
                ctx.envelope().causation_id(),
                ctx.envelope().correlation_id(),
            ))
            .map_err(|_| QueueError::Handler)
        }
    })?;
    let sender = sender.build();
    let mut responder = BusBuilder::new(RuntimeBuilder::default().build());
    for alias in [RETURN, NEIGHBOR] {
        responder.remote(alias, SharedPublisher(outgoing.clone()))?;
    }
    responder.response_route(&origin, RETURN)?;
    responder.route::<Pong>(NEIGHBOR)?;
    responder.local(HANDLE, work)?;
    responder.route::<Ping>(HANDLE)?;
    let (saved, mut retained) = mpsc::unbounded_channel();
    let explicit = Uuid::new_v4();
    let second = Uuid::new_v4();
    let ordinary = Uuid::new_v4();
    responder.handle_returning(HANDLE, move |ping: Ping, ctx: MessageContext| {
        let saved = saved.clone();
        async move {
            let result = ctx.respond_to_sender(&Pong(ping.0)).await;
            if ping.0 == explicit {
                result.map_err(|_| QueueError::Handler)?;
                ctx.clone()
                    .respond_to_sender(&Pong(second))
                    .await
                    .map_err(|_| QueueError::Handler)?;
                saved.send(ctx).map_err(|_| QueueError::Handler)?;
            } else {
                assert!(matches!(result, Err(BusError::Invalid(_))));
            }
            Ok(Pong(ordinary))
        }
    })?;
    let responder = responder.build();
    let mut requests = peer
        .receiver(Source::Queue(REQUESTS.into()), None, 0)
        .await?;
    let mut replies = caller
        .receiver(Source::Queue(REPLIES.into()), None, 0)
        .await?;
    let mut neighbor = caller
        .receiver(Source::Queue(NEIGHBOR.into()), None, 0)
        .await?;

    sender.send(&Ping(ordinary), origin.clone()).await?;
    let plain = dispatch_one(&responder, &mut requests, origin.clone()).await?;
    let (pong, published) = take::<Pong>(&mut neighbor).await?;
    assert_eq!(
        (pong, published.causation_id()),
        (Pong(ordinary), Some(plain))
    );
    assert!(replies.receive(1, EMPTY).await?.is_empty());

    let sent = sender.send_with_reply_to(&Ping(explicit), RETURN).await?;
    assert_eq!(
        dispatch_one(&responder, &mut requests, origin.clone()).await?,
        sent
    );
    let retained = retained.try_recv()?;
    assert!(matches!(
        retained.respond_to_sender(&Pong(explicit)).await,
        Err(BusError::Invalid(_))
    ));
    drop(retained);
    let reply = dispatch_one(&sender, &mut replies, peer_origin.clone()).await?;
    assert_ne!(reply, sent);
    assert_eq!(
        replies_seen.try_recv()?,
        (Pong(explicit), reply, Some(sent), Some(sent))
    );
    let next = dispatch_one(&sender, &mut replies, peer_origin.clone()).await?;
    assert_ne!(next, reply);
    assert_eq!(
        replies_seen.try_recv()?,
        (Pong(second), next, Some(sent), Some(sent))
    );
    assert_eq!(inbox.snapshot().completed, 2);
    let (pong, published) = take::<Pong>(&mut neighbor).await?;
    assert_eq!(
        (pong, published.causation_id()),
        (Pong(ordinary), Some(sent))
    );
    assert!(neighbor.receive(1, EMPTY).await?.is_empty());
    assert!(replies.receive(1, EMPTY).await?.is_empty());

    for (alias, identity) in [
        ("wrong", origin.clone()),
        (RETURN, TrustedOrigin::authenticated("other", CALLER, None)?),
        (
            RETURN,
            TrustedOrigin::authenticated("fixture", "other", None)?,
        ),
    ] {
        sender.send_with_reply_to(&Ping(ordinary), alias).await?;
        dispatch_one(&responder, &mut requests, identity).await?;
        assert_eq!(take::<Pong>(&mut neighbor).await?.0, Pong(ordinary));
    }
    assert!(replies.receive(1, EMPTY).await?.is_empty());
    let required = sender
        .send_requiring_response::<_, Pong>(&Ping(ordinary), RETURN)
        .await?;
    dispatch_one(&responder, &mut requests, origin).await?;
    let id = dispatch_one(&sender, &mut replies, peer_origin).await?;
    assert_eq!(
        replies_seen.try_recv()?,
        (Pong(ordinary), id, Some(required), Some(required))
    );
    for mut receiver in [requests, replies, neighbor] {
        assert!(receiver.receive(1, EMPTY).await?.is_empty());
        receiver.close().await?;
    }
    drop((sender, responder));
    for publisher in [calls, outgoing] {
        Arc::try_unwrap(publisher)
            .map_err(|_| "publisher still in use")?
            .close()
            .await?;
    }
    Ok(())
}

async fn with_broker(exchange: impl AsyncFn(&Connection, &Connection) -> TestResult) -> TestResult {
    let mut broker = Command::new(env!("CARGO_BIN_EXE_switchyard_requested_returns_fixture"))
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut output =
        tokio::io::BufReader::new(broker.stdout.take().ok_or("missing broker stdout")?);
    let result: Result<TestResult, _> = tokio::time::timeout(Duration::from_secs(75), async {
        let mut ready = String::new();
        output.read_line(&mut ready).await?;
        let address: SocketAddr = ready.trim().parse()?;
        eprintln!(
            "separate Switchyard MemoryStore pid={} address={address}",
            broker.id().ok_or("missing broker pid")?
        );
        let credentials = |name, key| {
            format!("Endpoint=sb://{HOST}/;SharedAccessKeyName={name};SharedAccessKey={key}")
        };
        let caller =
            Connection::emulator(&credentials(CALLER, "rpc-fixture-caller-key"), address).await?;
        let peer = Connection::emulator(
            &credentials(RESPONDER, "rpc-fixture-responder-key"),
            address,
        )
        .await?;
        exchange(&caller, &peer).await?;
        caller.close().await?;
        peer.close().await?;
        Ok(())
    })
    .await;
    broker.kill().await?;
    assert!(broker.try_wait()?.is_some());
    eprintln!("Switchyard stopped and reaped");
    result?
}
