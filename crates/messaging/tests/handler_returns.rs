//! Public bus return routing without a broker fixture.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use raddle::RuntimeBuilder;
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle_host::Host;
use raddle_messaging::{
    BusBuilder, BusError, LocalQueue, MessageContext, MissingResponse, QueueError, QueueMode,
    QueueRunner, QueueSettings, TrustedOrigin,
};
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, mpsc};

#[derive(Deserialize, Serialize)]
struct Work(u32);

impl WireMessage for Work {
    const NAME: &'static str = "test.return-work";
    const VERSION: u32 = 1;
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
struct Answer(u32);

impl WireMessage for Answer {
    const NAME: &'static str = "test.return-answer";
    const VERSION: u32 = 1;
}

#[derive(Deserialize, Serialize)]
struct Notice(u32);

impl WireMessage for Notice {
    const NAME: &'static str = "test.return-notice";
    const VERSION: u32 = 1;
}

struct Capture(mpsc::Sender<Envelope>);

impl Transport for Capture {
    async fn publish(&self, _: &str, envelope: &Envelope) -> Result<(), TransportError> {
        self.0
            .try_send(envelope.clone())
            .map_err(|_| TransportError::Transient)
    }
}

struct TenantCapture(Capture);

impl Transport for TenantCapture {
    fn preflight_publish(&self, _: &str, tenant: Option<&str>) -> Result<(), TransportError> {
        if tenant == Some("tenant") {
            Ok(())
        } else {
            Err(TransportError::Rejected)
        }
    }

    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        self.0.publish(destination, envelope).await
    }
}

fn origin() -> TrustedOrigin {
    TrustedOrigin::authenticated("tenant", "caller", None).unwrap()
}

fn queue(mode: QueueMode) -> (LocalQueue, QueueRunner) {
    LocalQueue::new(QueueSettings {
        mode,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap()
}

async fn request<R: WireMessage>(number: u32) -> Envelope {
    let (capture, mut sent) = mpsc::channel(1);
    let mut sender = BusBuilder::new(RuntimeBuilder::default().build());
    sender.remote("request", Capture(capture)).unwrap();
    sender.route::<Work>("request").unwrap();
    let id = sender
        .build()
        .send_requiring_response::<_, R>(&Work(number), "reply")
        .await
        .unwrap();
    let request = sent.try_recv().unwrap();
    assert_eq!(request.id(), id);
    request
}

fn assert_correlated(child: &Envelope, parent: &Envelope) {
    assert_ne!(child.id(), parent.id());
    assert_eq!(child.correlation_id(), Some(parent.id()));
    assert_eq!(child.causation_id(), Some(parent.id()));
    assert!(child.headers().is_empty());
}

#[tokio::test]
async fn only_the_authenticated_handler_can_send_sequential_explicit_replies() {
    let (requests, mut incoming) = mpsc::channel(1);
    let mut sender = BusBuilder::new(RuntimeBuilder::default().build());
    sender.remote("request", Capture(requests)).unwrap();
    sender.route::<Work>("request").unwrap();
    let id = sender
        .build()
        .send_with_reply_to(&Work(4), "reply")
        .await
        .unwrap();
    let input = incoming.try_recv().unwrap();
    assert_eq!(id, input.id());

    let (replies, mut received) = mpsc::channel(2);
    let (saved, mut retained) = mpsc::channel(1);
    let mut peer = BusBuilder::new(RuntimeBuilder::default().build());
    peer.remote("reply", TenantCapture(Capture(replies)))
        .unwrap();
    peer.response_route(&origin(), "reply").unwrap();
    peer.local("handler", queue(QueueMode::Inline).0).unwrap();
    peer.route::<Work>("handler").unwrap();
    peer.handle("handler", move |work: Work, ctx: MessageContext| {
        let saved = saved.clone();
        async move {
            let first = ctx.respond_to_sender(&Answer(work.0)).await;
            if ctx.origin().source() != "caller" {
                assert!(matches!(first, Err(BusError::Invalid(_))));
                return Ok(());
            }
            first.unwrap();
            ctx.clone()
                .respond_to_sender(&Answer(work.0 + 1))
                .await
                .unwrap();
            saved.try_send(ctx).map_err(|_| QueueError::Handler)
        }
    })
    .unwrap();
    let peer = peer.build();
    let stranger = TrustedOrigin::authenticated("tenant", "other", None).unwrap();
    for source in [stranger, origin()] {
        peer.dispatch(MessageContext::new(source, input.clone(), Utc::now()), true)
            .await
            .unwrap();
    }
    for value in [4, 5] {
        let reply = received.try_recv().unwrap();
        assert_correlated(&reply, &input);
        assert_eq!(reply.decode::<Answer>().unwrap(), Answer(value));
    }
    let stale = retained.try_recv().unwrap();
    assert!(matches!(
        stale.respond_to_sender(&Answer(6)).await,
        Err(BusError::Invalid(_))
    ));
    assert!(received.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn inline_requested_and_ordinary_returns_keep_their_original_routes() {
    // Exercise #103's mixed return, multiplicity, missing-result and first-error
    // cases at the public bus boundary used by the broker fixture.
    let (queue, _) = queue(QueueMode::Inline);
    let (replies, mut replied) = mpsc::channel(4);
    let (events, mut published) = mpsc::channel(4);
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.local("handler", queue.clone()).unwrap();
    builder.local("notice", queue).unwrap();
    builder
        .remote("reply", TenantCapture(Capture(replies)))
        .unwrap();
    builder.remote("events", Capture(events)).unwrap();
    builder.response_route(&origin(), "reply").unwrap();
    builder.route::<Work>("handler").unwrap();
    builder.route::<Notice>("notice").unwrap();
    builder.route::<Answer>("events").unwrap();
    builder
        .handle_returning("handler", |work: Work, _| async move {
            Ok((Notice(work.0), Answer(work.0), Answer(work.0 + 1)))
        })
        .unwrap();
    let (notices, mut observed) = mpsc::channel(1);
    builder
        .handle("notice", move |notice: Notice, context: MessageContext| {
            let notices = notices.clone();
            async move {
                if notice.0 == 7 {
                    return Err(QueueError::Handler);
                }
                notices
                    .try_send(context.envelope().clone())
                    .map_err(|_| QueueError::Handler)
            }
        })
        .unwrap();
    let bus = builder.build();
    let ordinary = Envelope::encode(&Work(3)).unwrap();
    bus.dispatch(
        MessageContext::new(origin(), ordinary.clone(), Utc::now()),
        true,
    )
    .await
    .unwrap();
    assert_correlated(&observed.try_recv().unwrap(), &ordinary);
    for expected in [3, 4] {
        let event = published.try_recv().unwrap();
        assert_eq!(event.decode::<Answer>().unwrap(), Answer(expected));
        assert_correlated(&event, &ordinary);
    }
    assert!(replied.try_recv().is_err());

    for value in [5, 7] {
        let input = request::<Answer>(value).await;
        let context = MessageContext::new(origin(), input.clone(), Utc::now());
        let result = bus.dispatch(context, true).await;
        if value == 7 {
            assert!(matches!(result, Err(BusError::Queue(QueueError::Handler))));
            assert!(observed.try_recv().is_err());
        } else {
            result.unwrap();
            assert_correlated(&observed.try_recv().unwrap(), &input);
        }
        let first = replied.try_recv().unwrap();
        let second = replied.try_recv().unwrap();
        assert_ne!(first.id(), second.id());
        for (reply, expected) in [(first, value), (second, value + 1)] {
            assert_eq!(reply.decode::<Answer>().unwrap(), Answer(expected));
            assert_correlated(&reply, &input);
        }
        assert!(published.try_recv().is_err());
    }

    let input = request::<Work>(9).await;
    bus.dispatch(
        MessageContext::new(origin(), input.clone(), Utc::now()),
        true,
    )
    .await
    .unwrap();
    let missing = replied.try_recv().unwrap();
    assert_eq!(
        missing.decode::<MissingResponse>().unwrap(),
        MissingResponse {
            contract: Work::NAME.into(),
            version: Work::VERSION,
        }
    );
    assert_correlated(&missing, &input);
    assert_correlated(&observed.try_recv().unwrap(), &input);
    for expected in [9, 10] {
        let event = published.try_recv().unwrap();
        assert_eq!(event.decode::<Answer>().unwrap(), Answer(expected));
        assert_correlated(&event, &input);
    }
    assert!(replied.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn buffered_ordinary_return_runs_after_admission_and_carries_only_opted_in_data() {
    let (queue, runner) = queue(QueueMode::Buffered);
    queue.pause().unwrap();
    let ready = Arc::new(Notify::new());
    let finish = Arc::new(Notify::new());
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.local("work", queue.clone()).unwrap();
    builder.local("answers", queue.clone()).unwrap();
    builder.route::<Work>("work").unwrap();
    builder.route::<Answer>("answers").unwrap();
    builder
        .handle_returning("work", {
            let (ready, finish) = (ready.clone(), finish.clone());
            move |work: Work, _| {
                let (ready, finish) = (ready.clone(), finish.clone());
                async move {
                    ready.notify_one();
                    finish.notified().await;
                    Ok(Answer(work.0 * 2))
                }
            }
        })
        .unwrap();
    let (answers, mut observed) = mpsc::channel(1);
    builder
        .handle("answers", move |answer: Answer, context| {
            let answers = answers.clone();
            async move {
                answers
                    .try_send((answer, context))
                    .map_err(|_| QueueError::Handler)
            }
        })
        .unwrap();
    let bus = builder.build();
    let required = request::<Answer>(3).await;
    assert!(matches!(
        bus.dispatch(MessageContext::new(origin(), required, Utc::now()), true)
            .await,
        Err(BusError::Invalid(
            "a required response needs one direct inline handler"
        ))
    ));
    assert_eq!(queue.snapshot().buffered, 0);

    let mut host = Host::new(Duration::from_secs(5)).unwrap();
    runner.attach(&mut host, "ordinary-returns").unwrap();
    let shutdown = host.handle();
    let hosted = tokio::spawn(host.run());
    let input = Envelope::encode(&Work(3))
        .unwrap()
        .with_header("untrusted".into(), "wire value".into())
        .unwrap();
    let context = MessageContext::new(origin(), input.clone(), Utc::now()).with_return_data(42_u32);
    bus.dispatch(context, true).await.unwrap();
    assert_eq!(queue.snapshot().buffered, 1);
    assert_eq!(queue.snapshot().active, 0);
    assert!(observed.try_recv().is_err());
    queue.resume();
    ready.notified().await;
    finish.notify_one();
    let (answer, context) = tokio::time::timeout(Duration::from_secs(1), observed.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(answer, Answer(6));
    assert_eq!(context.origin(), &origin());
    assert_eq!(context.return_data::<u32>(), Some(&42));
    assert_correlated(context.envelope(), &input);

    bus.send(&Work(4), origin()).await.unwrap();
    ready.notified().await;
    bus.send(&Answer(20), origin()).await.unwrap();
    assert_eq!(queue.snapshot().buffered, 1);
    finish.notify_one();
    let (answer, context) = tokio::time::timeout(Duration::from_secs(1), observed.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(answer, Answer(20));
    assert_eq!(context.return_data::<u32>(), None);
    assert_eq!(queue.snapshot().failed, 1);
    shutdown.shutdown();
    hosted.await.unwrap().unwrap();
    assert!(observed.try_recv().is_err());
}
