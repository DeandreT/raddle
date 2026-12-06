//! Opt-in one-shot model calls and ordinary answer messages on SQLite workers.

use std::collections::{HashMap, hash_map::Entry};
use std::future::Future;
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use raddle::SubscriptionName;
use raddle::wire::{Codecs, Envelope, WireError, WireMessage};
use schemars::{JsonSchema, Schema};
use serde::{Deserialize, Serialize};

use crate::{Delivery, DeliveryKind, Error, FailureDisposition, Scope, Worker};

mod budget;
mod hosted;
#[cfg(feature = "model-callout-metrics")]
mod metrics;
pub mod testing;
pub use budget::TokenBudget;
pub use hosted::CalloutReceiver;

/// Dedicated local queue for all model callouts.
pub const CALLOUT_QUEUE: &str = "llm-callouts";

#[derive(Deserialize, Eq, Hash, PartialEq, Serialize)]
struct ResponseContract {
    name: String,
    version: u32,
}

impl ResponseContract {
    fn of<R: WireMessage>() -> Result<Self, WireError> {
        SubscriptionName::try_new(R::NAME)
            .map_err(|_| WireError::Invalid("invalid model response contract"))?;
        if R::VERSION == 0 {
            return Err(WireError::Invalid("zero model response version"));
        }
        Ok(Self {
            name: R::NAME.into(),
            version: R::VERSION,
        })
    }
}

/// Optional settings persisted on a callout. The model ID selects a model on
/// the registered provider; it never selects a provider or credentials.
#[derive(Default, Deserialize, Serialize)]
pub struct ModelOptions {
    /// Override the worker's default system prompt.
    pub system_prompt: Option<String>,
    /// Override the worker's default model ID.
    pub model_id: Option<String>,
    /// Provider sampling temperature, if requested.
    pub temperature: Option<f32>,
    /// Maximum generated tokens requested from the provider.
    pub max_output_tokens: Option<u32>,
}

/// A durable one-shot request. Encode it as an ordinary [`Envelope`] and stage
/// it with [`Self::delivery`] on a [`Scope`].
#[derive(Deserialize, Serialize)]
pub struct ModelCallout {
    /// Application-rendered user prompt.
    pub prompt: String,
    context: Option<String>,
    /// Application label carried through to a plain-text result.
    pub tag: Option<String>,
    /// Per-call options, captured in the durable message body.
    pub options: ModelOptions,
    response: Option<ResponseContract>,
}

impl WireMessage for ModelCallout {
    const NAME: &'static str = "raddle.model-callout";
    const VERSION: u32 = 1;
}

impl ModelCallout {
    /// Requests a structured answer with `R`'s exact wire contract and version.
    pub fn ask<R: WireMessage + JsonSchema>(prompt: impl Into<String>) -> Result<Self, WireError> {
        Ok(Self {
            response: Some(ResponseContract::of::<R>()?),
            ..Self::ask_text(prompt)
        })
    }

    /// Requests a plain-text [`ModelTextResult`].
    pub fn ask_text(prompt: impl Into<String>) -> Self {
        Self {
            prompt: prompt.into(),
            context: None,
            tag: None,
            options: ModelOptions::default(),
            response: None,
        }
    }

    /// Serializes context now. The worker appends this snapshot to the prompt.
    pub fn with_context(mut self, context: &impl Serialize) -> Result<Self, WireError> {
        self.context = Some(serde_json::to_string(context)?);
        Ok(self)
    }

    /// The captured JSON context, if supplied.
    pub fn context(&self) -> Option<&str> {
        self.context.as_deref()
    }

    /// The normal durable local delivery. Its schedule, expiry and attempt
    /// limit can be configured like any other delivery.
    pub fn delivery(now: DateTime<Utc>) -> Delivery {
        Delivery::new(DeliveryKind::Local, CALLOUT_QUEUE, now)
    }
}

/// Plain-text answer and the original callout body, including its optional tag.
#[derive(Deserialize, Serialize)]
pub struct ModelTextResult {
    /// The provider's answer.
    pub text: String,
    /// The request as persisted, without execution-time defaults.
    pub callout: ModelCallout,
}

impl WireMessage for ModelTextResult {
    const NAME: &'static str = "raddle.model-text-result";
    const VERSION: u32 = 1;
}

/// Defaults held by the registered worker, never serialized on the callout.
#[derive(Default)]
pub struct ModelDefaults {
    /// System prompt used without a per-call override.
    pub system_prompt: Option<String>,
    /// Model ID used without a per-call override.
    pub model_id: Option<String>,
}

/// One invocation of the configured provider.
#[non_exhaustive]
pub struct ModelRequest {
    /// User prompt with its saved JSON context appended, if any.
    pub prompt: String,
    /// Resolved system prompt.
    pub system_prompt: Option<String>,
    /// Resolved model ID.
    pub model_id: Option<String>,
    /// Optional sampling temperature.
    pub temperature: Option<f32>,
    /// Optional requested output token cap.
    pub max_output_tokens: Option<u32>,
    /// JSON schema for the registered response type; absent for text.
    pub response_schema: Option<Schema>,
}

/// Provider answer with optional reported token usage.
#[non_exhaustive]
pub struct ModelCompletion {
    /// Raw plain-text or structured JSON answer.
    pub text: String,
    /// Actual total tokens reported by the provider, when available.
    pub total_tokens: Option<u64>,
    /// Input tokens reported by the provider, when available.
    pub input_tokens: Option<u64>,
    /// Output tokens reported by the provider, when available.
    pub output_tokens: Option<u64>,
    /// Model identifier returned by the provider, which may differ from the request.
    pub model_id: Option<String>,
}

impl ModelCompletion {
    /// Creates an answer from the provider and its reported total token count.
    /// Use `None` if the provider did not supply usage.
    pub fn new(text: String, total_tokens: Option<u64>) -> Self {
        Self {
            text,
            total_tokens,
            input_tokens: None,
            output_tokens: None,
            model_id: None,
        }
    }
}

/// Application-owned adapter for a single model completion. Return plain text
/// or the structured answer as JSON text. Provider errors follow the worker's
/// retry policy. The future must yield cooperatively and may be dropped on
/// timeout; dropping it does not guarantee the provider stopped processing.
pub trait ModelProvider: Send + Sync + 'static {
    /// Provider failure. Its details are not written into the durable job.
    type Error: std::error::Error + Send + Sync + 'static;

    /// Makes one request with no streaming or automatic tool execution.
    fn complete(
        &self,
        request: ModelRequest,
    ) -> impl Future<Output = Result<String, Self::Error>> + Send;

    /// Returns provider usage with the answer when supported. Existing providers
    /// without usage reporting keep their original behavior.
    fn complete_with_usage(
        &self,
        request: ModelRequest,
    ) -> impl Future<Output = Result<ModelCompletion, Self::Error>> + Send {
        async move {
            self.complete(request)
                .await
                .map(|text| ModelCompletion::new(text, None))
        }
    }
}

struct ResultRoute {
    destination: SubscriptionName,
    schema: Option<Schema>,
    bind: fn(ModelCallout, String) -> Result<Envelope, WireError>,
}

/// Application configuration for the ordinary callout worker handler.
pub struct CalloutHandler<P> {
    provider: P,
    defaults: ModelDefaults,
    routes: HashMap<Option<ResponseContract>, ResultRoute>,
    prompt_limit: Option<NonZeroUsize>,
    provider_timeout: Duration,
    provider_failure: FailureDisposition,
    token_budget: Option<TokenBudget>,
    #[cfg(feature = "model-callout-metrics")]
    metrics: Option<metrics::UsageMetrics>,
}

impl<P: ModelProvider> CalloutHandler<P> {
    /// Selects the provider and defaults for this worker.
    pub fn new(provider: P, defaults: ModelDefaults) -> Self {
        Self {
            provider,
            defaults,
            routes: HashMap::new(),
            prompt_limit: None,
            provider_timeout: Duration::from_secs(120),
            provider_failure: FailureDisposition::Retry,
            token_budget: None,
            #[cfg(feature = "model-callout-metrics")]
            metrics: None,
        }
    }

    /// Rejects a composed user prompt before contacting the provider if it
    /// exceeds this many UTF-16 code units. The limit includes the serialized
    /// context and its separator; it does not include system instructions.
    #[must_use]
    pub fn with_prompt_limit(mut self, limit: NonZeroUsize) -> Self {
        self.prompt_limit = Some(limit);
        self
    }

    /// Sets the one-shot provider deadline (default two minutes). The worker's
    /// own deadline still bounds the whole job. Provider timeouts are retryable.
    pub fn with_provider_timeout(mut self, timeout: Duration) -> Result<Self, Error> {
        if timeout.is_zero() || timeout > Duration::from_secs(3600) {
            return Err(Error::Invalid("invalid model provider timeout"));
        }
        self.provider_timeout = timeout;
        Ok(self)
    }

    /// Uses a fixed retry cooldown in milliseconds for provider failures and
    /// provider deadlines. Delivery attempt limits and expiry still apply.
    /// Worker deadlines and storage errors keep their existing retry policy.
    #[must_use]
    pub fn with_provider_retry_cooldown(mut self, millis: NonZeroU32) -> Self {
        self.provider_failure = FailureDisposition::RetryAfter(millis);
        self
    }

    /// Refuses a callout once the shared process-local window has reached its
    /// limit. Clone and reuse the same budget across this node's handlers.
    #[must_use]
    pub fn with_token_budget(mut self, budget: TokenBudget) -> Self {
        self.token_budget = Some(budget);
        self
    }

    /// Records provider-reported token usage on an application-supplied meter.
    /// Use callout tags suitable for metrics; prompts and answers are not recorded.
    #[cfg(feature = "model-callout-metrics")]
    #[must_use]
    pub fn with_usage_metrics(mut self, meter: &opentelemetry::metrics::Meter) -> Self {
        self.metrics = Some(metrics::UsageMetrics::new(meter));
        self
    }

    /// Binds a structured response type and its JSON schema to a separate
    /// application-configured local result destination.
    pub fn route<R: WireMessage + JsonSchema>(&mut self, destination: &str) -> Result<(), Error> {
        self.add_route(
            Some(ResponseContract::of::<R>()?),
            destination,
            Some(schemars::schema_for!(R)),
            |_, text| {
                let answer = serde_json::from_str::<Option<R>>(&text)?
                    .ok_or(WireError::Invalid("null model response"))?;
                Envelope::encode(&answer)
            },
        )
    }

    /// Binds plain-text results to a separate local destination.
    pub fn route_text(&mut self, destination: &str) -> Result<(), Error> {
        self.add_route(None, destination, None, |callout, text| {
            Envelope::encode(&ModelTextResult { text, callout })
        })
    }

    fn add_route(
        &mut self,
        contract: Option<ResponseContract>,
        destination: &str,
        schema: Option<Schema>,
        bind: fn(ModelCallout, String) -> Result<Envelope, WireError>,
    ) -> Result<(), Error> {
        let destination = SubscriptionName::try_new(destination)
            .map_err(|_| Error::Invalid("invalid model result destination"))?;
        if destination.as_str() == CALLOUT_QUEUE {
            return Err(Error::Invalid(
                "model results require a separate destination",
            ));
        }
        match self.routes.entry(contract) {
            Entry::Occupied(_) => Err(Error::Invalid("duplicate model response route")),
            Entry::Vacant(entry) => {
                entry.insert(ResultRoute {
                    destination,
                    schema,
                    bind,
                });
                Ok(())
            }
        }
    }

    /// Registers on the existing worker. Configure the worker's timeout and
    /// the incoming delivery's attempt limit as for other durable jobs. This
    /// SQLite worker holds its write transaction while awaiting the provider.
    pub fn register(self, worker: &mut Worker) -> Result<(), Error> {
        if self.routes.is_empty() {
            return Err(Error::Invalid("no model response routes configured"));
        }
        let handler = Arc::new(self);
        worker.handle(CALLOUT_QUEUE, Codecs::default(), move |callout, scope| {
            let handler = Arc::clone(&handler);
            Box::pin(async move { handler.execute(callout, scope).await })
        })
    }

    async fn execute(
        &self,
        callout: ModelCallout,
        scope: &mut Scope<'_>,
    ) -> Result<(), FailureDisposition> {
        let tenant = scope.tenant().ok_or(FailureDisposition::Reject)?.to_owned();
        let incoming = scope
            .envelope()
            .map_err(|_| FailureDisposition::Reject)?
            .ok_or(FailureDisposition::Reject)?;
        let (result, delivery) = self.answer(callout, &incoming).await?;
        scope
            .stage(CALLOUT_QUEUE, &tenant, &result, &[delivery])
            .await
            .map_err(|_| FailureDisposition::Retry)?;
        Ok(())
    }

    async fn answer(
        &self,
        callout: ModelCallout,
        incoming: &Envelope,
    ) -> Result<(Envelope, Delivery), FailureDisposition> {
        let route = self
            .routes
            .get(&callout.response)
            .ok_or(FailureDisposition::Reject)?;
        let prompt = match callout.context() {
            Some(context) if !context.is_empty() => format!("{}\n\n{context}", callout.prompt),
            _ => callout.prompt.clone(),
        };
        if let Some(limit) = self.prompt_limit
            && prompt.encode_utf16().nth(limit.get()).is_some()
        {
            return Err(FailureDisposition::Reject);
        }
        if self
            .token_budget
            .as_ref()
            .is_some_and(TokenBudget::is_exhausted)
        {
            return Err(FailureDisposition::Reject);
        }
        let request = ModelRequest {
            prompt,
            system_prompt: callout
                .options
                .system_prompt
                .clone()
                .or_else(|| self.defaults.system_prompt.clone()),
            model_id: callout
                .options
                .model_id
                .clone()
                .or_else(|| self.defaults.model_id.clone()),
            temperature: callout.options.temperature,
            max_output_tokens: callout.options.max_output_tokens,
            response_schema: route.schema.clone(),
        };
        let answer = tokio::time::timeout(
            self.provider_timeout,
            self.provider.complete_with_usage(request),
        )
        .await
        .map_err(|_| self.provider_failure)?
        .map_err(|_| self.provider_failure)?;
        if let (Some(budget), Some(total)) = (&self.token_budget, answer.total_tokens) {
            budget.record(total);
        }
        #[cfg(feature = "model-callout-metrics")]
        if let Some(metrics) = &self.metrics {
            metrics.record(callout.tag.as_deref(), &answer);
        }
        let result = (route.bind)(callout, answer.text)
            .and_then(|envelope| {
                envelope.correlated(
                    incoming.correlation_id().unwrap_or(incoming.id()),
                    incoming.id(),
                )
            })
            .map_err(|_| FailureDisposition::Reject)?;
        let delivery = Delivery::new(DeliveryKind::Local, route.destination.as_str(), Utc::now());
        Ok((result, delivery))
    }
}
