//! Testkit reply withholding through the real selected TCP RPC path.
#![allow(clippy::unwrap_used)]

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use chrono::Utc;
use raddle::transport::Transport;
use raddle::wire::{Envelope, WireMessage};
use raddle::{Request, RuntimeBuilder};
use raddle_messaging::{
    BusBuilder, InvokeError, InvokeOptions, MessageContext, RemoteResponder, ReplyHubInvoker,
    SelectedRpc, TrustedOrigin,
};
use raddle_serialization::{EndpointCodecs, Registry};
use raddle_tcp::{Consumer, Delivery, Endpoint, Limits, Peer, Publisher, Receiver};
use raddle_testkit::withhold_replies;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

#[derive(Deserialize, Serialize)]
struct Double {
    #[serde(default)]
    number: u32,
}

impl WireMessage for Double {
    const NAME: &'static str = "codec-rpc.double";
    const VERSION: u32 = 1;
}

impl Request for Double {
    type Reply = Answer;
    type Error = Refused;
}

#[derive(Deserialize, Serialize)]
struct Answer {
    #[serde(default)]
    number: u32,
}

impl WireMessage for Answer {
    const NAME: &'static str = "codec-rpc.answer";
    const VERSION: u32 = 1;
}

#[derive(Debug, thiserror::Error)]
#[error("synthetic request refused")]
struct Refused;

fn origin(source: &str) -> TrustedOrigin {
    TrustedOrigin::authenticated("configured-tenant", source, None).unwrap()
}

fn publisher(alias: &str, address: SocketAddr) -> Publisher {
    let endpoint = Endpoint::try_new(address.ip().to_string(), address.port()).unwrap();
    Publisher::try_new([(alias.to_owned(), endpoint)].into(), Limits::default()).unwrap()
}

fn selected(codecs: &Arc<EndpointCodecs>) -> SelectedRpc {
    let mut selected = SelectedRpc::new(Arc::clone(codecs));
    selected.register::<Double>().unwrap();
    selected
}

struct Requests<T>(RemoteResponder<T>);

impl<T: Transport + 'static> Consumer for Requests<T> {
    async fn accept(&self, _: Peer, envelope: Envelope) -> Delivery {
        match self
            .0
            .respond(&MessageContext::new(origin("caller"), envelope, Utc::now()))
            .await
        {
            Ok(()) => Delivery::Accepted,
            Err(_) => Delivery::Rejected,
        }
    }
}

struct Replies {
    invoker: Arc<ReplyHubInvoker<Publisher>>,
    refused: watch::Sender<usize>,
}

impl Consumer for Replies {
    async fn accept(&self, _: Peer, envelope: Envelope) -> Delivery {
        match self.invoker.accept_reply(&origin("server"), envelope) {
            Ok(false) => {
                self.refused.send_modify(|count| *count += 1);
                Delivery::Accepted
            }
            Ok(true) => Delivery::Accepted,
            Err(_) => Delivery::Retry,
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn testkit_withholds_a_prepared_tcp_reply_until_its_caller_times_out() {
    let budget = Duration::from_secs(15);
    let mut registry = Registry::default();
    registry.json::<Double>().unwrap();
    registry.json::<Answer>().unwrap();
    registry.set_default("application/json").unwrap();
    let codecs = Arc::new(EndpointCodecs::new(Arc::new(registry), Default::default()).unwrap());
    let reply_listener = Receiver::bind((Ipv4Addr::LOCALHOST, 0).into(), Limits::default())
        .await
        .unwrap();
    let pending_arm = AtomicBool::new(true);
    let (gated, mut held) = withhold_replies(
        publisher("replies", reply_listener.local_addr().unwrap()),
        move |alias, _| alias == "replies" && pending_arm.swap(false, Ordering::AcqRel),
    );
    let handled = Arc::new(AtomicUsize::new(0));
    let mut runtime = RuntimeBuilder::default();
    runtime
        .handle({
            let handled = Arc::clone(&handled);
            move |request: Double| {
                let handled = Arc::clone(&handled);
                async move {
                    handled.fetch_add(1, Ordering::SeqCst);
                    Ok::<_, Refused>(Answer {
                        number: request.number * 2,
                    })
                }
            }
        })
        .unwrap();
    let mut responder = RemoteResponder::new(gated, runtime.build(), ["replies".into()])
        .unwrap()
        .with_selected_rpc(selected(&codecs))
        .unwrap();
    responder.handle::<Double>().unwrap();
    let requests = Receiver::bind((Ipv4Addr::LOCALHOST, 0).into(), Limits::default())
        .await
        .unwrap()
        .with_codecs(Arc::clone(&codecs));
    let address = requests.local_addr().unwrap();
    let invoker = Arc::new(
        ReplyHubInvoker::new(
            publisher("requests", address)
                .with_codecs("requests", Arc::clone(&codecs))
                .unwrap(),
            2,
            "replies",
            [("requests".into(), "server".into())],
        )
        .unwrap()
        .with_selected_rpc(selected(&codecs))
        .unwrap(),
    );
    let (refused, mut observed_refusals) = watch::channel(0usize);
    let stop = CancellationToken::new();
    let receiving = tokio::spawn(requests.run(Arc::new(Requests(responder)), stop.clone()));
    let replying = tokio::spawn(reply_listener.run(
        Arc::new(Replies {
            invoker: Arc::clone(&invoker),
            refused,
        }),
        stop.clone(),
    ));
    let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
    bus.remote(
        "requests",
        publisher("requests", address)
            .with_codecs("requests", codecs)
            .unwrap(),
    )
    .unwrap();
    bus.route::<Double>("requests").unwrap();
    let remote_invoker = Arc::clone(&invoker);
    bus.remote_invoker(remote_invoker, true);
    let remote = bus.build();
    let first = tokio::spawn({
        let remote = remote.clone();
        async move {
            remote
                .invoke_with(
                    Double { number: 21 },
                    origin("caller"),
                    InvokeOptions {
                        remote_timeout: Duration::from_secs(4),
                        ..Default::default()
                    },
                )
                .await
        }
    });
    let withheld = tokio::time::timeout(budget, held.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(withheld.value().destination, "replies");
    assert!(!withheld.value().message_id.is_nil());
    assert_eq!(handled.load(Ordering::SeqCst), 1);
    assert_eq!(*observed_refusals.borrow(), 0);
    assert!(matches!(first.await.unwrap(), Err(InvokeError::TimedOut)));
    assert_eq!(invoker.pending().unwrap(), 0);
    withheld.release().unwrap();
    tokio::time::timeout(budget, observed_refusals.wait_for(|&count| count == 1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(invoker.pending().unwrap(), 0);
    assert_eq!(
        remote
            .invoke(Double { number: 7 }, origin("caller"))
            .await
            .unwrap()
            .number,
        14
    );
    assert_eq!(handled.load(Ordering::SeqCst), 2);
    assert_eq!(*observed_refusals.borrow(), 1);
    assert_eq!(invoker.pending().unwrap(), 0);
    stop.cancel();
    receiving.await.unwrap().unwrap();
    replying.await.unwrap().unwrap();
}
