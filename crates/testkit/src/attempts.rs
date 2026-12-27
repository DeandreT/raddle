use std::collections::{HashMap, VecDeque};
use std::hash::Hash;
use std::sync::Mutex;

use crate::ScriptError;

const MAX_STEPS: usize = 4096;

/// A handler attempt could not use its configured fixture script.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum AttemptScriptError {
    /// The case did not configure this identity.
    #[error("no attempt script for this identity")]
    Unknown,
    /// The handler ran more times than configured.
    #[error("attempt script exhausted")]
    Exhausted,
    /// The script's shared state is unavailable.
    #[error("attempt script state unavailable")]
    Unavailable,
}

/// Observed attempts for one configured identity, without retaining a payload.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AttemptSummary {
    /// All calls for this identity, including attempts beyond the plan.
    pub attempted: usize,
    /// Configured outcomes left for this identity.
    pub remaining: usize,
}

struct Plan<E> {
    outcomes: VecDeque<Result<(), E>>,
    attempted: usize,
}

/// Per-identity handler results for a fixture, independent of execution order.
/// Share it with handlers using `Arc`. Use the actual delivery identity or a
/// key containing the message ID and scope you need to distinguish.
pub struct AttemptScript<K, E> {
    plans: Mutex<HashMap<K, Plan<E>>>,
}

impl<K: Eq + Hash, E> AttemptScript<K, E> {
    /// Configures 1 to 4096 total steps with no empty or duplicate plans.
    pub fn new<I>(plans: impl IntoIterator<Item = (K, I)>) -> Result<Self, ScriptError>
    where
        I: IntoIterator<Item = Result<(), E>>,
    {
        let mut configured = HashMap::new();
        let mut remaining = MAX_STEPS;
        for (key, outcomes) in plans {
            let outcomes: VecDeque<_> = outcomes.into_iter().take(remaining + 1).collect();
            if outcomes.is_empty() || outcomes.len() > remaining {
                return Err(ScriptError);
            }
            remaining -= outcomes.len();
            if configured
                .insert(
                    key,
                    Plan {
                        outcomes,
                        attempted: 0,
                    },
                )
                .is_some()
            {
                return Err(ScriptError);
            }
        }
        if configured.is_empty() {
            return Err(ScriptError);
        }
        Ok(Self {
            plans: Mutex::new(configured),
        })
    }

    /// Records an attempt and takes its scripted handler result.
    ///
    /// Script failures are distinct from application refusals. An unknown key
    /// never records another identity's attempt or consumes its outcome.
    pub fn attempt(&self, key: &K) -> Result<Result<(), E>, AttemptScriptError> {
        let mut plans = self
            .plans
            .lock()
            .map_err(|_| AttemptScriptError::Unavailable)?;
        let plan = plans.get_mut(key).ok_or(AttemptScriptError::Unknown)?;
        plan.attempted = plan.attempted.saturating_add(1);
        plan.outcomes
            .pop_front()
            .ok_or(AttemptScriptError::Exhausted)
    }

    /// Returns the attempt count and remaining plan for this identity.
    pub fn summary(&self, key: &K) -> Result<AttemptSummary, AttemptScriptError> {
        let plans = self
            .plans
            .lock()
            .map_err(|_| AttemptScriptError::Unavailable)?;
        let plan = plans.get(key).ok_or(AttemptScriptError::Unknown)?;
        Ok(AttemptSummary {
            attempted: plan.attempted,
            remaining: plan.outcomes.len(),
        })
    }
}
