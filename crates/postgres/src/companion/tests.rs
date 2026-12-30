#![allow(clippy::unwrap_used)]

use std::{
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};

use raddle::wire::WireMessage;
use tokio::{sync::Notify, time::timeout};

use super::*;

#[derive(serde::Serialize, serde::Deserialize)]
struct Work(u32);

impl WireMessage for Work {
    const NAME: &'static str = "companion.work";
    const VERSION: u32 = 1;
}

fn cancel_pending(future: impl Future) {
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(std::pin::pin!(future).poll(&mut cx).is_pending());
}

#[tokio::test]
async fn only_a_healthy_running_generation_accepts() {
    let slot = Slot::default();
    let message = Envelope::encode(&Work(1)).unwrap();
    assert_eq!(slot.try_local(&message).await, Ok(None));
    let (host, shutdown) = watch::channel(false);
    let (stop, stopping) = watch::channel(false);
    let healthy = Arc::new(AtomicBool::new(false));
    let check = healthy.clone();
    let mut first = slot
        .accept(
            shutdown.clone(),
            stopping,
            move || check.load(Ordering::SeqCst),
            |_| async { Ok(()) },
        )
        .unwrap();
    assert_eq!(slot.try_local(&message).await, Ok(None));
    healthy.store(true, Ordering::SeqCst);
    assert_eq!(slot.try_local(&message).await, Ok(Some(())));
    stop.send(true).unwrap();
    assert_eq!(slot.try_local(&message).await, Ok(None));
    first.drain().await.unwrap();
    let mut next = slot
        .accept(
            shutdown.clone(),
            shutdown,
            || true,
            |_| async { Err(TransportError::Rejected) },
        )
        .unwrap();
    drop(first);
    assert_eq!(
        slot.try_local(&message).await,
        Err(TransportError::Rejected)
    );
    host.send(true).unwrap();
    assert_eq!(slot.try_local(&message).await, Ok(None));
    next.drain().await.unwrap();
}

#[tokio::test]
async fn sender_runtime_loss_cannot_cancel_or_outlive_joined_admission() {
    timeout(Duration::from_secs(5), async {
        let slot = Slot::default();
        let message = Envelope::encode(&Work(2)).unwrap();
        let (_host, live) = watch::channel(false);
        let release = Arc::new(Notify::new());
        let gate = release.clone();
        let (done, mut completed) = watch::channel(false);
        let runtime = Handle::current().id();
        let mut active = slot
            .accept(
                live.clone(),
                live.clone(),
                || true,
                move |_| {
                    let gate = gate.clone();
                    let done = done.clone();
                    async move {
                        assert_eq!(Handle::current().id(), runtime);
                        gate.notified().await;
                        done.send(true).unwrap();
                        Ok(())
                    }
                },
            )
            .unwrap();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .build()
                    .unwrap()
                    .block_on(async {
                        cancel_pending(slot.try_local(&message));
                    });
            });
        });
        cancel_pending(active.drain());
        assert_eq!(slot.try_local(&message).await, Ok(None));
        assert!(
            slot.accept(live.clone(), live, || true, |_| async { Ok(()) })
                .is_err()
        );
        release.notify_one();
        active.drain().await.unwrap();
        assert!(*completed.borrow_and_update());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn lost_reply_is_uncertain_and_join_failure_blocks_replacement() {
    let slot = Slot::default();
    let (_host, live) = watch::channel(false);
    let mut active = slot
        .accept(
            live.clone(),
            live.clone(),
            || true,
            |_| async { panic!("admission lost before reply") },
        )
        .unwrap();
    let message = Envelope::encode(&Work(3)).unwrap();
    assert_eq!(
        slot.try_local(&message).await,
        Err(TransportError::Transient)
    );
    assert_eq!(active.drain().await, Err(TransportError::Transient));
    assert!(
        slot.accept(live.clone(), live, || true, |_| async { Ok(()) })
            .is_err()
    );
}
