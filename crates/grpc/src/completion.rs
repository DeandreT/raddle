use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use http::HeaderMap;
use http_body::Frame;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep_until};
use tonic::body::Body;
use tonic::{Code, Status};

use crate::server::{Call, deadline_status};
use crate::telemetry::{Observation, grpc_code};

// HTTP/2 may stop polling a response body while out of send credit. Own the
// deadline independently so a stalled peer cannot retain a handler or permit.
// Only the HTTP/2 body polls the handler; the watchdog can only drop it.
pub(crate) struct Completion {
    state: Arc<Mutex<State>>,
    watchdog: JoinHandle<()>,
    done: bool,
}

struct State {
    active: Option<Active>,
    waker: Option<Waker>,
}

struct Active {
    body: Body,
    call: Call,
    observation: Observation,
}

impl Completion {
    pub(crate) fn wrap(body: Body, call: Call, observation: Observation) -> Body {
        let deadline = call.context.deadline();
        let state = Arc::new(Mutex::new(State {
            active: Some(Active {
                body,
                call,
                observation,
            }),
            waker: None,
        }));
        let watched = Arc::clone(&state);
        let watchdog = tokio::spawn(async move {
            sleep_until(deadline).await;
            let (active, waker) = {
                let mut state = watched.lock().unwrap_or_else(|error| error.into_inner());
                (state.active.take(), state.waker.take())
            };
            if let Some(active) = active {
                active.finish(Code::DeadlineExceeded);
            }
            if let Some(waker) = waker {
                waker.wake();
            }
        });
        Body::new(Self {
            state,
            watchdog,
            done: false,
        })
    }
}

impl http_body::Body for Completion {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        if self.done {
            return Poll::Ready(None);
        }
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let polled = match state.active.as_mut() {
            Some(active) if Instant::now() < active.call.context.deadline() => active
                .observation
                .span
                .in_scope(|| Pin::new(&mut active.body).poll_frame(cx)),
            _ => Poll::Ready(Some(Ok(status_frame(deadline_status())))),
        };
        let result = match polled {
            Poll::Pending => {
                state.waker = Some(cx.waker().clone());
                return Poll::Pending;
            }
            Poll::Ready(Some(Ok(frame))) if frame.is_data() => return Poll::Ready(Some(Ok(frame))),
            Poll::Ready(terminal) => terminal,
        };
        let active = state.active.take();
        drop(state);
        if let Some(mut active) = active {
            if !active.call.context.is_cancelled() && result.as_ref().is_none_or(Result::is_ok) {
                active.call.cancellation.disarm();
            }
            let code = match &result {
                Some(Ok(frame)) => frame
                    .trailers_ref()
                    .and_then(grpc_code)
                    .unwrap_or(Code::Unknown),
                Some(Err(_)) => Code::Internal,
                None => Code::Unknown,
            };
            active.finish(code);
        }
        self.done = true;
        self.watchdog.abort();
        Poll::Ready(result.map(|frame| {
            Ok(
                frame
                    .unwrap_or_else(|_| status_frame(Status::internal("RPC response interrupted"))),
            )
        }))
    }

    fn is_end_stream(&self) -> bool {
        self.done
    }
}

impl Active {
    fn finish(self, code: Code) {
        drop(self.body);
        drop(self.call);
        self.observation.finish(code);
    }
}

impl Drop for Completion {
    fn drop(&mut self) {
        self.watchdog.abort();
        let active = self
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .active
            .take();
        drop(active);
    }
}

fn status_frame(status: Status) -> Frame<Bytes> {
    let mut headers = HeaderMap::new();
    // All statuses synthesized here have a fixed code/message and no details.
    let _ = status.add_header(&mut headers);
    Frame::trailers(headers)
}
