//! Public typed invocation and the separate addressed response path.
#![allow(clippy::unwrap_used)]

use std::ops::ControlFlow;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use chrono::Utc;
use futures_util::FutureExt;
use raddle::routing::EndpointAlias;
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle::{ExecutionError, Request, RuntimeBuilder};
use raddle_messaging::{
    BusBuilder, BusError, CommandCompleted, EarlyReply, EarlyResponse, InvokeError, LocalQueue,
    MessageContext, QueueMode, QueueSettings, TrustedOrigin, with_early_response,
};
use raddle_policies::{
    Action, ErrorFilter, Jitter, Plan, PolicySet, ReplaySafety, Rule, Step, Tail,
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

#[derive(Serialize, Deserialize)]
struct Debit(u32);
#[derive(Serialize, Deserialize)]
struct Notify(u32);
#[derive(Debug, Eq, PartialEq, Serialize, Deserialize)]
struct InvalidAccount(u32);
#[derive(Debug, Eq, PartialEq, Serialize, Deserialize)]
struct DebitResult(Option<InvalidAccount>);

impl WireMessage for Debit {
    const NAME: &'static str = "test.debit";
    const VERSION: u32 = 1;
}
impl WireMessage for Notify {
    const NAME: &'static str = "test.notify";
    const VERSION: u32 = 1;
}
impl WireMessage for InvalidAccount {
    const NAME: &'static str = "test.invalid-account";
    const VERSION: u32 = 1;
}
impl WireMessage for DebitResult {
    const NAME: &'static str = "test.debit-result";
    const VERSION: u32 = 1;
}
impl EarlyReply for DebitResult {
    type Response = InvalidAccount;
    fn from_response(response: Option<InvalidAccount>) -> Self {
        Self(response)
    }
}

#[derive(Debug, thiserror::Error)]
#[error("account lookup failed")]
struct Failed;
impl Request for Debit {
    type Reply = DebitResult;
    type Error = Failed;
}
impl Request for Notify {
    type Reply = CommandCompleted;
    type Error = Failed;
}

fn origin() -> TrustedOrigin {
    TrustedOrigin::authenticated("tenant", "caller", None).unwrap()
}
fn context(message: &impl WireMessage) -> MessageContext {
    MessageContext::new(origin(), Envelope::encode(message).unwrap(), Utc::now())
}

struct Capture(mpsc::UnboundedSender<(String, Envelope)>);
impl Transport for Capture {
    async fn publish(&self, destination: &str, envelope: &Envelope) -> Result<(), TransportError> {
        self.0
            .send((destination.to_owned(), envelope.clone()))
            .map_err(|_| TransportError::Transient)
    }
}

#[tokio::test]
async fn missing_account_stops_and_the_next_known_account_debits_once() {
    let debits = Arc::new(AtomicUsize::new(0));
    let count = debits.clone();
    let mut runtime = RuntimeBuilder::default();
    runtime
        .handle(with_early_response(
            |debit: Debit| async move {
                Ok(if debit.0 == 7 {
                    ControlFlow::Continue(debit)
                } else {
                    EarlyResponse::stop(InvalidAccount(debit.0))
                })
            },
            move |debit: Debit| {
                assert_eq!(debit.0, 7);
                count.fetch_add(1, Ordering::SeqCst);
                async { Ok(DebitResult(None)) }
            },
        ))
        .unwrap();
    let bus = BusBuilder::new(runtime.build()).build();
    for (id, expected, calls) in [(42, Some(InvalidAccount(42)), 0), (7, None, 1)] {
        let reply = bus
            .invoke_context(Debit(id), context(&Debit(id)), Default::default())
            .await
            .unwrap();
        assert_eq!(reply.0, expected);
        assert_eq!(debits.load(Ordering::SeqCst), calls);
    }
}

#[tokio::test]
async fn absent_and_mismatched_expectations_stop_without_addressed_publication() {
    let mut runtime = RuntimeBuilder::default();
    runtime
        .handle(with_early_response(
            // Same serialized shape as InvalidAccount, different Rust type.
            |debit: Debit| async move { Ok(EarlyResponse::stop(Notify(debit.0))) },
            |_| async { panic!("a mismatched stop must not continue") },
        ))
        .unwrap()
        .handle(with_early_response(
            |notice: Notify| async move { Ok(EarlyResponse::stop(InvalidAccount(notice.0))) },
            |_| async { panic!("an unrequested stop must not continue") },
        ))
        .unwrap();
    let (tx, mut sent) = mpsc::unbounded_channel();
    let mut builder = BusBuilder::new(runtime.build());
    builder.remote("reply", Capture(tx)).unwrap();
    builder.response_route(&origin(), "reply").unwrap();
    let (queue, _runner) = LocalQueue::new(QueueSettings {
        mode: QueueMode::Inline,
        capacity: 1,
        parallelism: 1,
    })
    .unwrap();
    builder.local("addressed", queue).unwrap();
    builder.route::<Debit>("addressed").unwrap();
    builder
        .handle(
            "addressed",
            |debit: Debit, ctx: MessageContext| async move {
                ctx.respond_to_sender(&InvalidAccount(debit.0))
                    .await
                    .unwrap();
                Ok(())
            },
        )
        .unwrap();
    let bus = builder.build();
    let addressed = |envelope: Envelope| {
        MessageContext::new(
            origin(),
            envelope
                .with_header("raddle-response-to".into(), "reply".into())
                .unwrap(),
            Utc::now(),
        )
    };
    let input = addressed(Envelope::encode(&Debit(9)).unwrap());
    let id = input.envelope().id();
    assert_eq!(
        bus.invoke_context(Debit(9), input.clone(), Default::default())
            .await
            .unwrap(),
        DebitResult(None)
    );
    assert_eq!(
        bus.invoke_context(
            Notify(9),
            addressed(Envelope::encode(&Notify(9)).unwrap()),
            Default::default()
        )
        .await
        .unwrap(),
        CommandCompleted
    );
    assert!(sent.try_recv().is_err());
    bus.dispatch(input, true).await.unwrap();
    let (destination, reply) = sent.try_recv().unwrap();
    assert_eq!(destination, "reply");
    assert_eq!(reply.causation_id(), Some(id));
    assert_eq!(reply.correlation_id(), Some(id));
    assert_eq!(reply.decode::<InvalidAccount>().unwrap(), InvalidAccount(9));
    assert!(sent.try_recv().is_err());
}

#[tokio::test]
async fn producer_resolution_and_explicit_remote_refusal_precede_the_check() {
    let checks = Arc::new(AtomicUsize::new(0));
    let seen = checks.clone();
    let mut runtime = RuntimeBuilder::default();
    runtime
        .handle(with_early_response(
            move |debit: Debit| {
                seen.fetch_add(1, Ordering::SeqCst);
                async move { Ok(EarlyResponse::stop(InvalidAccount(debit.0))) }
            },
            |_| async { panic!("stopped") },
        ))
        .unwrap();
    assert!(
        runtime
            .handle(|_: Debit| async { Ok(DebitResult(None)) })
            .is_err()
    );
    let runtime = runtime.build();
    let bus = BusBuilder::new(runtime.clone()).build();
    let alias = EndpointAlias::try_new("remote").unwrap();
    assert!(matches!(
        bus.invoke_at_context(&alias, Debit(1), context(&Debit(1)), Default::default())
            .await,
        Err(InvokeError::Bus(BusError::RemoteDisabled))
    ));
    runtime.close();
    assert!(matches!(
        bus.invoke_context(Debit(1), context(&Debit(1)), Default::default())
            .await,
        Err(InvokeError::Local(ExecutionError::Closed))
    ));
    assert_eq!(checks.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn failed_and_cancelled_checks_drop_their_values_before_retry_or_reuse() {
    struct Pending(Arc<AtomicUsize>);
    impl Drop for Pending {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let dropped = Arc::new(AtomicUsize::new(0));
    let observed = dropped.clone();
    let attempts = Arc::new(AtomicUsize::new(0));
    let calls = attempts.clone();
    let mut runtime = RuntimeBuilder::try_new(1).unwrap();
    runtime
        .handle(with_early_response(
            move |debit: Debit| {
                let attempt = calls.fetch_add(1, Ordering::SeqCst);
                let observed = observed.clone();
                async move {
                    match attempt {
                        0 => {
                            let _pending = EarlyResponse::stop::<Debit>(Pending(observed));
                            Err(Failed)
                        }
                        1 => {
                            assert_eq!(observed.load(Ordering::SeqCst), 1);
                            Ok(ControlFlow::Continue(debit))
                        }
                        2 => {
                            let pending = EarlyResponse::stop(Pending(observed));
                            std::future::pending::<()>().await;
                            Ok(pending)
                        }
                        _ => Ok(EarlyResponse::stop(InvalidAccount(debit.0))),
                    }
                }
            },
            |debit: Debit| async move {
                assert_eq!(debit.0, 7);
                Ok(DebitResult(None))
            },
        ))
        .unwrap();
    let mut policies = PolicySet::default();
    policies.global(Rule {
        filter: ErrorFilter::typed::<Failed>(),
        plan: Plan::new(
            vec![Step::new(Action::Immediate)],
            Tail::Terminal(Action::DeadLetter),
            Jitter::None,
        )
        .unwrap(),
    });
    let mut builder = BusBuilder::new(runtime.build());
    builder
        .local_invoke_policy::<Debit>(policies, ReplaySafety::Idempotent)
        .unwrap();
    let bus = builder.build();
    assert_eq!(
        bus.invoke_context(Debit(7), context(&Debit(7)), Default::default())
            .await
            .unwrap(),
        DebitResult(None)
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    let input = context(&Debit(8));
    let cancel = input.cancellation().clone();
    let mut call = Box::pin(bus.invoke_context(Debit(8), input, Default::default()));
    assert!(call.as_mut().now_or_never().is_none());
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
    cancel.cancel();
    assert!(matches!(call.await, Err(InvokeError::Cancelled)));
    assert_eq!(dropped.load(Ordering::SeqCst), 2);
    assert_eq!(
        bus.invoke_context(Debit(9), context(&Debit(9)), Default::default())
            .await
            .unwrap(),
        DebitResult(Some(InvalidAccount(9)))
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 4);
}
