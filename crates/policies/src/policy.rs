use std::collections::BTreeMap;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use crate::{DriverError, ErrorFilter};

/// Invalid policy configuration or exhausted arithmetic bounds.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("invalid policy configuration")]
pub struct PolicyErrorCode;

/// Handling and publication have independent attempt budgets and policies.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Direction {
    /// Execute an incoming handler.
    Handling,
    /// Publish and wait for transport confirmation.
    Sending,
}

/// Counters count actual executions, including the original attempt.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct AttemptCounters {
    /// Handler invocations already begun.
    pub handling: u64,
    /// Publication calls already begun.
    pub sending: u64,
}

impl AttemptCounters {
    /// Advances only the selected direction; overflow is an explicit error.
    pub fn begin(&mut self, direction: Direction) -> Result<u64, PolicyErrorCode> {
        let count = match direction {
            Direction::Handling => &mut self.handling,
            Direction::Sending => &mut self.sending,
        };
        *count = count.checked_add(1).ok_or(PolicyErrorCode)?;
        Ok(*count)
    }
    /// Returns the selected attempt count.
    pub fn get(self, direction: Direction) -> u64 {
        match direction {
            Direction::Handling => self.handling,
            Direction::Sending => self.sending,
        }
    }
}

/// One recovery operation. Listener pause is an orthogonal `Step` decoration.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Action {
    /// Retry within the current execution, only with explicit replay safety.
    Immediate,
    /// Interruptible in-execution delay before a safe retry.
    Cooldown(Duration),
    /// Give up this claim and append to the same endpoint's queue tail.
    Requeue,
    /// Release custody into future scheduled work, retaining identity.
    Schedule(Duration),
    /// Terminal successful settlement without a dead letter.
    Discard,
    /// Terminal quarantine, distinct from discard.
    DeadLetter,
}

/// A recovery action optionally pauses only this endpoint before transition.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
pub struct Step {
    /// Queue or inline recovery operation.
    pub action: Action,
    /// Endpoint pause, independent of message due time.
    pub pause: Option<Duration>,
}
impl Step {
    /// Constructs an action with no listener pause.
    pub fn new(action: Action) -> Self {
        Self {
            action,
            pause: None,
        }
    }
    /// Adds an endpoint-local pause, including to an indefinite tail.
    pub fn pausing(mut self, duration: Duration) -> Self {
        self.pause = Some(duration);
        self
    }
}

/// Explicit behavior after all finite recovery slots have been consumed.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Tail {
    /// A terminal action, validated to discard or dead-letter.
    Terminal(Action),
    /// Repeat forever until success/cancellation; opt-in, never implicit.
    Repeat(Step),
}

/// A rule-wide additive jitter strategy; samples are supplied by the caller.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Jitter {
    /// Preserve base delay.
    #[default]
    None,
    /// Uniform range from base to twice base.
    Full,
    /// Add up to this percentage; valid values 1..=10000.
    BoundedPercent(u16),
    /// Add up to `base * 2 * attempt`.
    Exponential,
}
impl Jitter {
    /// Applies a sample in the full u64 domain. Never shortens base delay.
    /// Saturation is explicit at `Duration::MAX` for all overflow cases.
    pub fn delay(self, base: Duration, attempt: u64, sample: u64) -> Duration {
        let factor = match self {
            Self::None => 0,
            Self::Full => 100,
            Self::BoundedPercent(p) => u128::from(p),
            Self::Exponential => u128::from(attempt).saturating_mul(200),
        };
        let maximum = base.as_nanos().saturating_mul(factor) / 100;
        // Split the product so large delays do not collapse the sampled range
        // merely because maximum * sample overflows an intermediate u128.
        let scale = u128::from(u64::MAX);
        let sample = u128::from(sample);
        let extra = (maximum / scale) * sample + (maximum % scale) * sample / scale;
        let total = base.as_nanos().saturating_add(extra);
        let seconds = total / 1_000_000_000;
        if seconds > u128::from(u64::MAX) {
            Duration::MAX
        } else {
            Duration::new(seconds as u64, (total % 1_000_000_000) as u32)
        }
    }
}

/// Explicit result of a custom action during a caller-owned invocation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InlineRecovery {
    /// Run the action and return the original typed error.
    Stop,
    /// Run the action and retry immediately if replay is authorized.
    TryAgain,
}

/// Asynchronous application recovery performed after a failed attempt.
/// Return `DriverError::RecoveryFailed` for an order-local failure. `Custody`
/// and `Invalid` report driver failures. Callbacks must yield, tolerate being
/// dropped on cancellation or deadline, and reconcile their own external effects.
pub type RecoveryFuture<'a> = Pin<Box<dyn Future<Output = Result<(), DriverError>> + Send + 'a>>;
type RecoveryCallback =
    dyn for<'a> Fn(&'a (dyn Error + Send + Sync + 'static)) -> RecoveryFuture<'a> + Send + Sync;

#[derive(Clone)]
pub(crate) struct Recovery {
    callback: Arc<RecoveryCallback>,
    inline: Option<InlineRecovery>,
}

impl fmt::Debug for Recovery {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Recovery")
            .field("inline", &self.inline)
            .finish_non_exhaustive()
    }
}

impl PartialEq for Recovery {
    fn eq(&self, other: &Self) -> bool {
        self.inline == other.inline && Arc::ptr_eq(&self.callback, &other.callback)
    }
}

impl Eq for Recovery {}

impl Recovery {
    pub(crate) async fn run(
        &self,
        error: &(dyn Error + Send + Sync + 'static),
    ) -> Result<(), DriverError> {
        (self.callback)(error).await
    }
}

/// Immutable validated finite slots plus an explicit terminal/indefinite tail.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
pub struct Plan {
    steps: Vec<Step>,
    tail: Tail,
    #[serde(skip_serializing_if = "Option::is_none")]
    terminal_pause: Option<Duration>,
    jitter: Jitter,
    // Diagnostics observe declarative policy, not an executable callback.
    #[serde(skip)]
    recovery: BTreeMap<usize, Recovery>,
}
impl Plan {
    /// Each slot applies after one failed execution, so N slots permit N+1
    /// executions. Use no slots for a maximum of one original attempt.
    pub fn new(steps: Vec<Step>, tail: Tail, jitter: Jitter) -> Result<Self, PolicyErrorCode> {
        if steps.len() > 1000
            || matches!(jitter, Jitter::BoundedPercent(0 | 10001..))
            || matches!(tail, Tail::Terminal(action) if !matches!(action, Action::Discard | Action::DeadLetter))
        {
            return Err(PolicyErrorCode);
        }
        if matches!(tail, Tail::Repeat(step) if matches!(step.action, Action::Discard | Action::DeadLetter))
        {
            return Err(PolicyErrorCode);
        }
        if steps
            .iter()
            .any(|s| matches!(s.action, Action::Discard | Action::DeadLetter))
        {
            return Err(PolicyErrorCode);
        }
        Ok(Self {
            steps,
            tail,
            terminal_pause: None,
            jitter,
            recovery: BTreeMap::new(),
        })
    }
    /// Runs a custom action before the existing queued transition at this
    /// finite, one-based failed attempt. Inline calls skip the slot unless
    /// explicitly given `Stop` or `TryAgain`. A failed action prevents replay.
    pub fn with_recovery(
        mut self,
        attempt: usize,
        action: impl for<'a> Fn(&'a (dyn Error + Send + Sync + 'static)) -> RecoveryFuture<'a>
        + Send
        + Sync
        + 'static,
        inline: Option<InlineRecovery>,
    ) -> Result<Self, PolicyErrorCode> {
        if !(1..=self.steps.len()).contains(&attempt) || self.recovery.contains_key(&attempt) {
            return Err(PolicyErrorCode);
        }
        self.recovery.insert(
            attempt,
            Recovery {
                callback: Arc::new(action),
                inline,
            },
        );
        Ok(self)
    }

    /// Runs the same recovery action before every immediate retry, through
    /// either execution path. The bound of 2..=25 includes the original call;
    /// after exhaustion, the queue dead-letters and Invoke returns its error.
    pub fn do_then_retry(
        max_attempts: usize,
        action: impl for<'a> Fn(&'a (dyn Error + Send + Sync + 'static)) -> RecoveryFuture<'a>
        + Send
        + Sync
        + 'static,
    ) -> Result<Self, PolicyErrorCode> {
        if !(2..=25).contains(&max_attempts) {
            return Err(PolicyErrorCode);
        }
        let callback: Arc<RecoveryCallback> = Arc::new(action);
        let mut plan = Self::new(
            vec![Step::new(Action::Immediate); max_attempts - 1],
            Tail::Terminal(Action::DeadLetter),
            Jitter::None,
        )?;
        for attempt in 1..max_attempts {
            plan.recovery.insert(
                attempt,
                Recovery {
                    callback: callback.clone(),
                    inline: Some(InlineRecovery::TryAgain),
                },
            );
        }
        Ok(plan)
    }

    pub(crate) fn recovery(&self, attempt: u64) -> Option<&Recovery> {
        self.recovery.get(&usize::try_from(attempt).ok()?)
    }

    /// Returns a lazy repair for this exact failed send, if configured.
    /// The outbox owner must fence custody before polling, bound the future
    /// and apply the selected step only after successful repair.
    pub fn sending_recovery<'a>(
        &'a self,
        attempt: u64,
        error: &'a (dyn Error + Send + Sync + 'static),
    ) -> Option<RecoveryFuture<'a>> {
        let recovery = self.recovery(attempt)?;
        Some(Box::pin(recovery.run(error)))
    }

    pub(crate) async fn apply_inline(
        &self,
        error: &(dyn Error + Send + Sync + 'static),
        attempt: u64,
        jitter_sample: u64,
        replay: bool,
    ) -> Result<Option<Duration>, DriverError> {
        if attempt == 0 {
            return Err(DriverError::Invalid);
        }
        if let Some(recovery) = self.recovery(attempt) {
            let delay = match recovery.inline {
                Some(InlineRecovery::TryAgain) if replay => Some(Duration::ZERO),
                Some(InlineRecovery::Stop) => None,
                _ => return Ok(None),
            };
            return match recovery.run(error).await {
                Ok(()) => Ok(delay),
                Err(DriverError::RecoveryFailed) => {
                    tracing::error!(
                        attempt,
                        "inline recovery failed; returning original handler error"
                    );
                    Ok(None)
                }
                Err(error) => Err(error),
            };
        }
        if !replay {
            return Ok(None);
        }
        self.inline_delay(attempt, jitter_sample)
            .map_err(|_| DriverError::Invalid)
    }

    fn inline_delay(
        &self,
        attempt: u64,
        jitter_sample: u64,
    ) -> Result<Option<Duration>, PolicyErrorCode> {
        Ok(match self.step(attempt, jitter_sample)?.action {
            Action::Immediate => Some(Duration::ZERO),
            Action::Cooldown(delay) => Some(delay),
            _ => None,
        })
    }
    /// Returns the slot for a 1-based actual attempt; zero is invalid. The same
    /// sample independently scales each original action/pause delay once. A
    /// composite step never jitters an already-jittered duration or their sum.
    pub fn step(&self, attempt: u64, sample: u64) -> Result<Step, PolicyErrorCode> {
        let index = attempt.checked_sub(1).ok_or(PolicyErrorCode)?;
        let mut step = usize::try_from(index)
            .ok()
            .and_then(|i| self.steps.get(i))
            .copied()
            .unwrap_or(match self.tail {
                Tail::Terminal(action) => Step {
                    action,
                    pause: self.terminal_pause,
                },
                Tail::Repeat(step) => step,
            });
        step.action = match step.action {
            Action::Cooldown(d) => Action::Cooldown(self.jitter.delay(d, attempt, sample)),
            Action::Schedule(d) => Action::Schedule(self.jitter.delay(d, attempt, sample)),
            action => action,
        };
        step.pause = step
            .pause
            .map(|delay| self.jitter.delay(delay, attempt, sample));
        Ok(step)
    }
}

/// First matching filter wins; rule order is never reordered by specificity.
#[derive(Clone)]
pub struct Rule {
    /// Error matching contract.
    pub filter: ErrorFilter,
    /// Recovery slots shared by all scopes that use this rule.
    pub plan: Plan,
}

/// Scoped policies frozen by ownership once given to an executor.
#[derive(Default, Clone)]
pub struct PolicySet {
    global: Vec<Rule>,
    endpoints: BTreeMap<String, Vec<Rule>>,
    messages: BTreeMap<String, Vec<Rule>>,
    terminal: Vec<ErrorFilter>,
    message_terminal: BTreeMap<String, Vec<ErrorFilter>>,
}
impl PolicySet {
    /// Vetoes handling retries for matching errors across all contracts.
    /// Queued terminal decisions still apply. Sending is unaffected.
    pub fn terminal(&mut self, filter: ErrorFilter) {
        self.terminal.push(filter);
    }

    /// Adds a handling retry veto for this wire contract only.
    pub fn terminal_for_message(&mut self, contract: impl Into<String>, filter: ErrorFilter) {
        self.message_terminal
            .entry(contract.into())
            .or_default()
            .push(filter);
    }

    /// Applicable terminal filters in evaluation order, without invoking them.
    pub fn terminal_filters(
        &self,
        contract: &str,
    ) -> impl Iterator<Item = (&'static str, &ErrorFilter)> {
        self.message_terminal
            .get(contract)
            .into_iter()
            .flatten()
            .map(|filter| ("message", filter))
            .chain(self.terminal.iter().map(|filter| ("global", filter)))
    }

    pub(crate) fn is_terminal(&self, contract: &str, error: &(dyn Error + 'static)) -> bool {
        self.terminal_filters(contract)
            .any(|(_, filter)| filter.matches(error))
    }

    /// Configured handling rules in selection order without invoking filters.
    /// Only plans applicable to this exact endpoint and wire contract are returned.
    pub fn handling_rules(
        &self,
        endpoint: &str,
        contract: &str,
    ) -> impl Iterator<Item = (&'static str, &Rule)> {
        self.messages
            .get(contract)
            .into_iter()
            .flatten()
            .map(|rule| ("message", rule))
            .chain(
                self.endpoints
                    .get(endpoint)
                    .into_iter()
                    .flatten()
                    .map(|rule| ("endpoint", rule)),
            )
            .chain(self.global.iter().map(|rule| ("global", rule)))
    }

    /// Projects configured handling policy onto a transport that has no
    /// original to requeue. On this endpoint the first requeue-shaped slot
    /// discards the message; later slots cannot be reached for that message.
    /// Local scheduling and an accompanying endpoint pause remain available.
    /// Returns whether to warn at startup.
    pub fn discard_requeues(&mut self) -> bool {
        let mut changed = false;
        for rule in self
            .global
            .iter_mut()
            .chain(self.endpoints.values_mut().flatten())
            .chain(self.messages.values_mut().flatten())
        {
            let plan = &mut rule.plan;
            if let Some(index) = plan
                .steps
                .iter()
                .position(|step| step.action == Action::Requeue)
            {
                plan.terminal_pause = plan.steps[index].pause;
                plan.steps.truncate(index);
                // Slots are one-based; the projected discard has no retry action.
                plan.recovery.retain(|attempt, _| *attempt <= index);
            } else if let Tail::Repeat(Step {
                action: Action::Requeue,
                pause,
            }) = plan.tail
            {
                plan.terminal_pause = pause;
            } else {
                continue;
            }
            plan.tail = Tail::Terminal(Action::Discard);
            changed = true;
        }
        changed
    }

    /// Appends a global fall-through rule.
    pub fn global(&mut self, rule: Rule) {
        self.global.push(rule);
    }
    /// Appends an endpoint rule; matching endpoint rules precede globals.
    pub fn endpoint(&mut self, endpoint: impl Into<String>, rule: Rule) {
        self.endpoints
            .entry(endpoint.into())
            .or_default()
            .push(rule);
    }
    /// Appends a message rule; handling checks these before endpoint/global.
    pub fn message(&mut self, contract: impl Into<String>, rule: Rule) {
        self.messages.entry(contract.into()).or_default().push(rule);
    }
    /// Sending ignores handler/message rules. A matched exhausted rule stays
    /// selected rather than falling through to a less specific rule.
    /// This returns the configured plan; the executor checks terminal filters
    /// against a retrying handling step after selection.
    pub fn select(
        &self,
        direction: Direction,
        endpoint: &str,
        contract: &str,
        error: &(dyn Error + 'static),
    ) -> Option<&Plan> {
        let message = (direction == Direction::Handling)
            .then(|| self.messages.get(contract))
            .flatten();
        self.first_match(
            message.map(Vec::as_slice),
            self.endpoints.get(endpoint).map(Vec::as_slice),
            error,
        )
    }

    /// Selects the delay for a caller-owned invocation. Message rules precede
    /// globals; an invocation has no receiving endpoint. A matched queue-only
    /// or custom action returns no plain retry rather than trying another rule.
    ///
    /// The caller must authorize replay and supply the failed attempt number,
    /// including the original call.
    pub fn inline_retry_delay(
        &self,
        contract: &str,
        error: &(dyn Error + 'static),
        attempt: u64,
        jitter_sample: u64,
    ) -> Result<Option<Duration>, PolicyErrorCode> {
        let Some(plan) = self.inline_plan(contract, error) else {
            return Ok(None);
        };
        if plan.recovery(attempt).is_some() {
            return Ok(None);
        }
        plan.inline_delay(attempt, jitter_sample)
    }

    /// Runs the selected local invocation action and returns its permitted delay,
    /// if any. The caller must authorize repeat effects and enforce its total
    /// invocation deadline across the action, delay and next attempt.
    pub async fn apply_inline_recovery(
        &self,
        contract: &str,
        error: &(dyn Error + Send + Sync + 'static),
        attempt: u64,
        jitter_sample: u64,
        replay: crate::ReplaySafety,
    ) -> Result<Option<Duration>, DriverError> {
        let Some(plan) = self.inline_plan(contract, error) else {
            return Ok(None);
        };
        plan.apply_inline(
            error,
            attempt,
            jitter_sample,
            replay.permits(Direction::Handling),
        )
        .await
    }

    fn inline_plan(&self, contract: &str, error: &(dyn Error + 'static)) -> Option<&Plan> {
        if self.is_terminal(contract, error) {
            return None;
        }
        self.first_match(self.messages.get(contract).map(Vec::as_slice), None, error)
    }

    fn first_match<'a>(
        &'a self,
        message: Option<&'a [Rule]>,
        endpoint: Option<&'a [Rule]>,
        error: &(dyn Error + 'static),
    ) -> Option<&'a Plan> {
        message
            .into_iter()
            .flatten()
            .chain(endpoint.into_iter().flatten())
            .chain(&self.global)
            .find(|rule| rule.filter.matches(error))
            .map(|rule| &rule.plan)
    }
}
