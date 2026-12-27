//! An application invokes a native typed pipeline through its session seam.
#![allow(clippy::unwrap_used)]

use std::sync::Arc;

use raddle::pipeline::Pipeline;
use raddle::{ExecutionContext, ExecutionError, Request, RuntimeBuilder};
use raddle_testkit::transaction::{
    CommitControl, TransactionError, TransactionProbe, TransactionRecord, TransactionState,
};

struct Reserve(u32);

#[derive(Debug, Eq, PartialEq, thiserror::Error)]
enum ReservationError {
    #[error("stock limit exceeded")]
    StockLimit,
    #[error(transparent)]
    Transaction(#[from] TransactionError),
}

impl Request for Reserve {
    type Reply = u32;
    type Error = ReservationError;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct StockWrite(u32);

#[tokio::test]
async fn native_reservations_observe_commit_refusal_rollback_and_uncertainty() {
    for (control, amount, state, error) in [
        (CommitControl::Confirm, 3, TransactionState::Committed, None),
        (
            CommitControl::Confirm,
            8,
            TransactionState::RolledBack,
            Some(ReservationError::StockLimit),
        ),
        (
            CommitControl::Refuse,
            3,
            TransactionState::Refused,
            Some(TransactionError::Refused.into()),
        ),
        (
            CommitControl::LoseConfirmation,
            3,
            TransactionState::CommittedUnconfirmed,
            Some(TransactionError::Uncertain.into()),
        ),
    ] {
        let storage = Arc::new(TransactionProbe::new(control, 1));
        let pipeline = Pipeline::new({
            let storage = Arc::clone(&storage);
            move |request: Reserve, ctx: ExecutionContext| {
                let storage = Arc::clone(&storage);
                async move {
                    let mut transaction = storage.begin(ctx.execution_id())?;
                    transaction.stage(StockWrite(request.0))?;
                    if request.0 > 5 {
                        transaction.rollback()?;
                        return Err(ReservationError::StockLimit);
                    }
                    transaction.commit()?;
                    Ok(request.0)
                }
            }
        });
        let mut builder = RuntimeBuilder::default();
        builder.handle_pipeline(pipeline).unwrap();
        let context = ExecutionContext::new();
        let outcome = builder
            .build()
            .invoke_with_context(Reserve(amount), context)
            .await;
        match error {
            Some(expected) => {
                assert!(
                    matches!(outcome, Err(ExecutionError::Handler(actual)) if actual == expected)
                );
            }
            None => assert_eq!(outcome.unwrap(), amount),
        }
        assert_eq!(
            storage.records().unwrap(),
            [TransactionRecord {
                id: context.execution_id(),
                state,
                writes: vec![StockWrite(amount)],
            }]
        );
    }
}

#[tokio::test]
async fn a_dropped_native_handler_leaves_a_rolled_back_fixture_session() {
    let storage = Arc::new(TransactionProbe::new(CommitControl::Confirm, 1));
    let staged = Arc::new(tokio::sync::Notify::new());
    let mut builder = RuntimeBuilder::default();
    builder
        .handle_with_context({
            let storage = Arc::clone(&storage);
            let staged = Arc::clone(&staged);
            move |request: Reserve, ctx: ExecutionContext| {
                let storage = Arc::clone(&storage);
                let staged = Arc::clone(&staged);
                async move {
                    let mut transaction = storage.begin(ctx.execution_id())?;
                    transaction.stage(StockWrite(request.0))?;
                    staged.notify_one();
                    std::future::pending::<()>().await;
                    transaction.commit()?;
                    Ok(request.0)
                }
            }
        })
        .unwrap();
    let runtime = builder.build();
    let context = ExecutionContext::new();
    let mut invoke = Box::pin(runtime.invoke_with_context(Reserve(2), context));
    tokio::select! {
        result = &mut invoke => panic!("handler ended before cancellation: {result:?}"),
        () = staged.notified() => {}
    }
    assert_eq!(storage.records().unwrap()[0].state, TransactionState::Open);
    drop(invoke);
    assert_eq!(
        storage.records().unwrap(),
        [TransactionRecord {
            id: context.execution_id(),
            state: TransactionState::RolledBack,
            writes: vec![StockWrite(2)],
        }]
    );
}
