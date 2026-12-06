//! A recording transaction for application-owned fixture sessions.

use std::sync::Mutex;

use uuid::Uuid;

const MAX_WRITES: usize = 4096;

/// Behavior when the application attempts to commit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CommitControl {
    /// Apply the staged writes and report success.
    Confirm,
    /// Refuse the commit before applying any write.
    Refuse,
    /// Apply the writes and report an uncertain result to the caller.
    LoseConfirmation,
}

/// Observed state of a fixture session.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TransactionState {
    /// Session is live and has not made a commit decision.
    Open,
    /// Rolled back explicitly or dropped without a decision.
    RolledBack,
    /// Commit was refused before staged writes could apply.
    Refused,
    /// Writes were applied and success was confirmed.
    Committed,
    /// Fixture writes were applied, but the application saw uncertainty.
    CommittedUnconfirmed,
}

/// A session identity and its staged writes. The state distinguishes staged
/// attempts from fixture writes treated as committed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransactionRecord<T> {
    /// Caller-supplied identity, typically the native execution ID.
    pub id: Uuid,
    /// How the session settled, or whether it is still open.
    pub state: TransactionState,
    /// Application-selected values staged by this session, in order.
    pub writes: Vec<T>,
}

/// Failure reported by the fixture to the application.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum TransactionError {
    /// Session or write retention is exhausted.
    #[error("transaction fixture capacity exhausted")]
    Capacity,
    /// The recorded state cannot be accessed.
    #[error("transaction fixture unavailable")]
    Unavailable,
    /// Commit was refused and did not apply a write.
    #[error("transaction commit refused")]
    Refused,
    /// The caller did not receive a definitive commit result.
    #[error("transaction commit uncertain")]
    Uncertain,
}

/// Per-case recording store. It does not own a database or intercept native
/// storage. The application supplies this fixture through its session seam.
pub struct TransactionProbe<T> {
    control: CommitControl,
    capacity: usize,
    records: Mutex<Vec<TransactionRecord<T>>>,
}

impl<T> TransactionProbe<T> {
    /// Sets the commit control and the maximum number of recorded sessions.
    pub fn new(control: CommitControl, capacity: usize) -> Self {
        Self {
            control,
            capacity,
            records: Mutex::new(Vec::new()),
        }
    }

    /// Starts recording a transaction independently of older sessions.
    pub fn begin(&self, id: Uuid) -> Result<RecordedSession<'_, T>, TransactionError> {
        let mut records = self
            .records
            .lock()
            .map_err(|_| TransactionError::Unavailable)?;
        let index = records.len();
        if index == self.capacity {
            return Err(TransactionError::Capacity);
        }
        records.push(TransactionRecord {
            id,
            state: TransactionState::Open,
            writes: Vec::new(),
        });
        Ok(RecordedSession { probe: self, index })
    }

    /// Samples all recorded sessions, including rolled-back attempts.
    pub fn records(&self) -> Result<Vec<TransactionRecord<T>>, TransactionError>
    where
        T: Clone,
    {
        Ok(self
            .records
            .lock()
            .map_err(|_| TransactionError::Unavailable)?
            .clone())
    }
}

/// One session borrowed from a fixture store. Dropping it before settlement
/// records a rollback. Staging does not control a real SQL transaction.
pub struct RecordedSession<'a, T> {
    probe: &'a TransactionProbe<T>,
    index: usize,
}

impl<T> RecordedSession<'_, T> {
    /// Stages one of at most 4096 values without applying it.
    pub fn stage(&mut self, value: T) -> Result<(), TransactionError> {
        let mut records = self
            .probe
            .records
            .lock()
            .map_err(|_| TransactionError::Unavailable)?;
        let writes = &mut records[self.index].writes;
        if writes.len() == MAX_WRITES {
            return Err(TransactionError::Capacity);
        }
        writes.push(value);
        Ok(())
    }

    /// Consumes the session and records its configured commit outcome.
    pub fn commit(self) -> Result<(), TransactionError> {
        let (state, result) = match self.probe.control {
            CommitControl::Confirm => (TransactionState::Committed, Ok(())),
            CommitControl::Refuse => (TransactionState::Refused, Err(TransactionError::Refused)),
            CommitControl::LoseConfirmation => (
                TransactionState::CommittedUnconfirmed,
                Err(TransactionError::Uncertain),
            ),
        };
        self.settle(state)?;
        result
    }

    /// Consumes the session, recording a rollback without applying writes.
    pub fn rollback(self) -> Result<(), TransactionError> {
        self.settle(TransactionState::RolledBack)
    }

    fn settle(&self, state: TransactionState) -> Result<(), TransactionError> {
        let mut records = self
            .probe
            .records
            .lock()
            .map_err(|_| TransactionError::Unavailable)?;
        records[self.index].state = state;
        Ok(())
    }
}

impl<T> Drop for RecordedSession<'_, T> {
    fn drop(&mut self) {
        if let Ok(mut records) = self.probe.records.lock()
            && records[self.index].state == TransactionState::Open
        {
            records[self.index].state = TransactionState::RolledBack;
        }
    }
}
