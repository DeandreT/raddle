//! Case-local diagnostics from actual native subscriber invocations.
#![cfg(feature = "scenarios")]
#![allow(clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use raddle::{
    Event, EventDelivery, ExecutionContext, ExecutionError, RuntimeBuilder, SubscriptionName,
};
use raddle_testkit::scenario::{CaseEvent, CaseEvents, CaseEventsError};
use tokio::sync::Barrier;
use uuid::Uuid;

struct StockRecounted {
    id: Uuid,
    count: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
enum RecountError {
    #[error("empty count requires manual review")]
    Empty,
    #[error(transparent)]
    Collector(#[from] CaseEventsError),
}

impl Event for StockRecounted {
    type Error = RecountError;
}

#[tokio::test]
async fn concurrent_native_cases_attribute_events_and_typed_failures() {
    let overlap = Arc::new(Barrier::new(2));
    let accepted = run_case(7, Arc::clone(&overlap));
    let refused = run_case(0, overlap);
    let ((accepted, positive), (refused, negative)) =
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(accepted, refused)
        })
        .await
        .unwrap();

    assert_eq!(accepted, Ok(()));
    assert_eq!(refused, Err(RecountError::Empty));
    assert_eq!(positive.outcome, Ok(()));
    assert_eq!(negative.outcome, Err(RecountError::Empty));
    assert_ne!(positive.event_id, negative.event_id);
    assert_ne!(
        positive.context.correlation_id(),
        negative.context.correlation_id()
    );
}

async fn run_case(
    count: u32,
    overlap: Arc<Barrier>,
) -> (
    Result<(), RecountError>,
    CaseEvent<Result<(), RecountError>>,
) {
    let mut builder = RuntimeBuilder::default();
    let case = Arc::new(CaseEvents::new(1));
    let subscriber = SubscriptionName::try_new("verify-stock").unwrap();
    builder
        .subscribe_with_context(subscriber.clone(), {
            let case = Arc::clone(&case);
            let subscriber = subscriber.clone();
            move |event: EventDelivery<StockRecounted>, context| {
                let case = Arc::clone(&case);
                let overlap = Arc::clone(&overlap);
                let subscriber = subscriber.clone();
                async move {
                    overlap.wait().await;
                    let result = if event.message().count == 0 {
                        Err(RecountError::Empty)
                    } else {
                        Ok(())
                    };
                    case.record(CaseEvent {
                        event_id: event.message().id,
                        subscriber,
                        context,
                        outcome: result,
                    })?;
                    result
                }
            }
        })
        .unwrap();
    let context = ExecutionContext::new();
    let id = Uuid::new_v4();
    let report = builder
        .build()
        .publish_with_context(StockRecounted { id, count }, context)
        .await;
    let mut outcomes = report.into_iter();
    assert_eq!(outcomes.len(), 1);
    let outcome = outcomes.next().unwrap();
    assert_eq!(outcome.name(), &subscriber);
    let result = match outcome.into_result() {
        Ok(()) => Ok(()),
        Err(ExecutionError::Handler(error)) => Err(error),
        Err(error) => panic!("unexpected execution failure: {error}"),
    };
    assert_eq!(
        case.record(CaseEvent {
            event_id: Uuid::new_v4(),
            subscriber: subscriber.clone(),
            context,
            outcome: Ok(())
        }),
        Err(CaseEventsError::Full)
    );
    let observations = case.take().unwrap();
    assert_eq!(observations.len(), 1);
    let observation = observations.into_iter().next().unwrap();
    assert_eq!(observation.event_id, id);
    assert_eq!(observation.subscriber, subscriber);
    assert_eq!(observation.context, context);
    assert!(case.take().unwrap().is_empty());
    (result, observation)
}
