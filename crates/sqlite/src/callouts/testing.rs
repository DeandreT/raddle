//! Deterministic provider for tests with a real worker and durable store.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use tokio::sync::Mutex;

use super::{ModelCompletion, ModelProvider, ModelRequest};

/// An outcome consumed by exactly one provider attempt.
#[non_exhaustive]
pub enum ScriptStep {
    /// Raw provider text, also suitable for malformed JSON controls.
    Answer(String),
    /// Raw provider text with the reported total usage.
    AnswerWithUsage {
        /// Raw plain text or structured JSON.
        answer: String,
        /// Total tokens reported by this scripted attempt.
        total_tokens: u64,
    },
    /// A detailed answer, including separate input/output usage or model identity.
    Completion(ModelCompletion),
    /// A transient provider failure.
    Fail,
    /// A reply after a cancellable delay.
    Delayed {
        /// How long the provider future waits.
        delay: Duration,
        /// Raw provider text.
        answer: String,
    },
}

impl ScriptStep {
    /// Serializes a structured answer to the same JSON text a provider returns.
    pub fn json(answer: &impl Serialize) -> Result<Self, serde_json::Error> {
        serde_json::to_string(answer).map(Self::Answer)
    }
}

/// Failure returned by the scripted provider.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ScriptError {
    /// The next scripted step failed.
    #[error("scripted model failure")]
    Failed,
    /// There was no step left for this request.
    #[error("model provider script exhausted")]
    Exhausted,
}

struct Script {
    steps: VecDeque<ScriptStep>,
    requests: Vec<ModelRequest>,
}

/// FIFO model test double. Clones share the script and record every attempt,
/// including calls after exhaustion. The queue and worker are not replaced.
#[derive(Clone)]
pub struct ScriptedProvider {
    script: Arc<Mutex<Script>>,
}

impl ScriptedProvider {
    /// Creates a test provider with one outcome per attempt.
    pub fn new(steps: impl IntoIterator<Item = ScriptStep>) -> Self {
        Self {
            script: Arc::new(Mutex::new(Script {
                steps: steps.into_iter().collect(),
                requests: Vec::new(),
            })),
        }
    }

    /// Drains recorded requests in the order the script consumed them.
    pub async fn take_requests(&self) -> Vec<ModelRequest> {
        std::mem::take(&mut self.script.lock().await.requests)
    }
}

impl ModelProvider for ScriptedProvider {
    type Error = ScriptError;

    async fn complete(&self, request: ModelRequest) -> Result<String, Self::Error> {
        self.complete_with_usage(request)
            .await
            .map(|answer| answer.text)
    }

    async fn complete_with_usage(
        &self,
        request: ModelRequest,
    ) -> Result<ModelCompletion, Self::Error> {
        let step = {
            let mut script = self.script.lock().await;
            script.requests.push(request);
            script.steps.pop_front().ok_or(ScriptError::Exhausted)?
        };
        match step {
            ScriptStep::Answer(answer) => Ok(ModelCompletion::new(answer, None)),
            ScriptStep::Completion(answer) => Ok(answer),
            ScriptStep::AnswerWithUsage {
                answer,
                total_tokens,
            } => Ok(ModelCompletion::new(answer, Some(total_tokens))),
            ScriptStep::Fail => Err(ScriptError::Failed),
            ScriptStep::Delayed { delay, answer } => {
                tokio::time::sleep(delay).await;
                Ok(ModelCompletion::new(answer, None))
            }
        }
    }
}
