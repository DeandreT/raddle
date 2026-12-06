//! Run a caller-supplied HTTP request and retain independent message activity.

use std::future::Future;
use std::time::Duration;

use raddle_messaging::tracking::{
    ActivityHistory, Completion, ExecuteError, TrackedSession, WaitError,
};
use raddle_messaging::{BusError, MessageBus};

/// A single HTTP request and its independently observed delivery result.
#[must_use]
pub struct TrackedHttpCall<R, E, Outcome = (), Condition = WaitError> {
    /// The caller's response, retained even if downstream delivery fails or
    /// times out. Absent if the HTTP action failed or timed out.
    pub response: Option<R>,
    /// Whether the HTTP action and the selected work completed.
    /// HTTP status interpretation is left to the caller.
    pub completion: Result<Outcome, ExecuteError<E, Condition>>,
    /// Bounded payload-free activity from this call's tracking session.
    pub history: ActivityHistory,
}

/// Runs a request and an explicit completion condition under one deadline.
/// The session can enroll other application buses and configure observation
/// filters before this call. A completed HTTP response is retained even if
/// the condition later fails or times out.
pub async fn track_call_with<R, E, Outcome, Condition>(
    session: &TrackedSession,
    timeout: Duration,
    request: impl Future<Output = Result<R, E>>,
    complete: impl for<'a> AsyncFnOnce(Completion<'a>) -> Result<Outcome, Condition>,
) -> TrackedHttpCall<R, E, Outcome, Condition> {
    let mut response = None;
    let completion = session
        .execute_with_condition(
            timeout,
            async {
                response = Some(request.await?);
                Ok(())
            },
            complete,
        )
        .await
        .map(|((), result)| result);
    TrackedHttpCall {
        response,
        completion,
        history: session.history(),
    }
}

/// Starts tracking before polling the request future, then waits for ordinary
/// local deliveries observed on `bus`. The action and the delivery wait each
/// receive `timeout`. Prepare the request without starting it in another task.
///
/// This uses a dedicated session, so an already tracked bus returns its setup
/// error before the request is polled. Tracking is bus-wide; it does not filter
/// out unrelated local work or wait for scheduled, durable, or external work.
/// Dropping or timing out the call does not cancel admitted buffered deliveries.
pub async fn track_call<R, E>(
    bus: &MessageBus,
    timeout: Duration,
    request: impl Future<Output = Result<R, E>>,
) -> Result<TrackedHttpCall<R, E>, BusError> {
    let session = bus.track_activity()?;
    let mut response = None;
    let completion = session
        .execute_and_wait(timeout, async {
            response = Some(request.await?);
            Ok(())
        })
        .await;
    Ok(TrackedHttpCall {
        response,
        completion,
        history: session.history(),
    })
}
