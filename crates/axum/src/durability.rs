//! Explicitly authorized HTTP trigger for one bounded serverless durability pass.

use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Query, State, rejection::QueryRejection};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use raddle::transport::Transport;
use raddle_host::{HostDurabilityError, HostHandle};
use raddle_postgres::{
    DurabilityPass, DurabilityStage, DurabilityStageOutcome, DurabilityStore,
    DurabilityStoresReport,
};
use serde::{Deserialize, Serialize};

use crate::{ApiError, native::Problem};

type Authorization = dyn Fn(&HeaderMap) -> Result<(), ApiError> + Send + Sync;

/// Request budget and configured stores for the relative `POST /pass` route.
pub struct DurabilityControl<T> {
    host: HostHandle,
    authorize: Box<Authorization>,
    max_batch_size: u32,
    max_duration: Duration,
    stores: Vec<(String, DurabilityPass<T>)>,
}

impl<T: Transport + 'static> DurabilityControl<T> {
    /// Requires an application authorization decision. Use an allow-always
    /// callback only when protection is provided by the enclosing application.
    /// This control can process all configured stores, not just one tenant.
    pub fn new(
        host: HostHandle,
        max_batch_size: u32,
        max_duration: Duration,
        authorize: impl Fn(&HeaderMap) -> Result<(), ApiError> + Send + Sync + 'static,
    ) -> Result<Self, ApiError> {
        if !(1..=256).contains(&max_batch_size)
            || !(Duration::from_millis(1)..=Duration::from_secs(3600)).contains(&max_duration)
        {
            return Err(ApiError::invalid());
        }
        Ok(Self {
            host,
            authorize: Box::new(authorize),
            max_batch_size,
            max_duration,
            stores: Vec::new(),
        })
    }

    /// Registers a store under a safe, unique reporting alias (maximum 64).
    /// No database call, worker or transport is started during registration.
    pub fn store(&mut self, name: &str, pass: DurabilityPass<T>) -> Result<&mut Self, ApiError> {
        if self.stores.len() >= 64
            || raddle::SubscriptionName::try_new(name).is_err()
            || self.stores.iter().any(|(alias, _)| alias == name)
        {
            return Err(ApiError::invalid());
        }
        self.stores.push((name.to_owned(), pass));
        Ok(self)
    }

    /// Builds a router for use as a nested operations endpoint. Only positive
    /// query overrides are used, and they may only lower the configured caps.
    /// The batch cap limits each claim; the host may claim multiple batches
    /// within the pass duration.
    pub fn router(self) -> Result<Router, ApiError> {
        if self.stores.is_empty() {
            return Err(ApiError::invalid());
        }
        Ok(Router::new()
            .route("/pass", post(run_pass::<T>))
            .with_state(Arc::new(self)))
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PassQuery {
    batch_size: Option<u32>,
    max_duration: Option<u64>,
}

async fn run_pass<T: Transport + 'static>(
    State(control): State<Arc<DurabilityControl<T>>>,
    headers: HeaderMap,
    query: Result<Query<PassQuery>, QueryRejection>,
) -> Result<Response, ApiError> {
    (control.authorize)(&headers)?;
    let Query(query) = query.map_err(|_| ApiError::invalid())?;
    let batch_size = query
        .batch_size
        .filter(|value| *value > 0)
        .unwrap_or(control.max_batch_size)
        .min(control.max_batch_size);
    let duration = query
        .max_duration
        .filter(|value| *value > 0)
        .map(Duration::from_secs)
        .unwrap_or(control.max_duration)
        .min(control.max_duration);
    let stores: Vec<_> = control
        .stores
        .iter()
        .map(|(name, pass)| DurabilityStore {
            name,
            pass,
            retention: None,
            extensions: &[],
        })
        .collect();
    Ok(
        match control
            .host
            .run_durability_pass(&stores, batch_size, duration)
            .await
        {
            Ok(report) => {
                let view = PassView::from(report);
                let status =
                    if view.failed_steps > 0 || view.stores.iter().any(|store| store.lock_failed) {
                        StatusCode::INTERNAL_SERVER_ERROR
                    } else {
                        StatusCode::OK
                    };
                (status, Json(view)).into_response()
            }
            Err(HostDurabilityError::Mode(_)) => Problem::new(StatusCode::CONFLICT).into_response(),
            Err(_) => Problem::new(StatusCode::INTERNAL_SERVER_ERROR).into_response(),
        },
    )
}

#[derive(Serialize)]
struct PassView {
    timed_out: bool,
    has_more_work: bool,
    failed_steps: usize,
    stores: Vec<StoreView>,
}

#[derive(Serialize)]
struct StoreView {
    name: String,
    attempted: bool,
    skipped: bool,
    timed_out: bool,
    lock_failed: bool,
    steps: Vec<StepView>,
}

#[derive(Serialize)]
struct StepView {
    name: &'static str,
    status: &'static str,
    processed: Option<u64>,
    remaining: Option<bool>,
}

impl From<DurabilityStoresReport<'_>> for PassView {
    fn from(report: DurabilityStoresReport<'_>) -> Self {
        let timed_out = report.timed_out;
        let has_more_work = report.has_more_work();
        let mut failed_steps = 0;
        let mut stores = Vec::with_capacity(report.stores.len());
        for (name, sample) in report.stores {
            let attempted = sample.is_some();
            let sample = sample.unwrap_or_default();
            let mut steps = Vec::with_capacity(sample.stages.len());
            for (step, outcome) in sample.stages {
                let name = match step {
                    DurabilityStage::Incoming => "incoming",
                    DurabilityStage::Outgoing => "outgoing",
                    DurabilityStage::CompletedRetention => "completed_retention",
                    DurabilityStage::IdempotencyRetention => "idempotency_retention",
                    _ => "other",
                };
                let (status, processed, remaining) = match outcome {
                    DurabilityStageOutcome::Completed(progress) => (
                        "completed",
                        Some(progress.processed),
                        Some(progress.remaining),
                    ),
                    DurabilityStageOutcome::Failed(_) => {
                        failed_steps += 1;
                        ("failed", None, None)
                    }
                    DurabilityStageOutcome::TimedOut => ("timed_out", None, None),
                    _ => ("not_run", None, None),
                };
                steps.push(StepView {
                    name,
                    status,
                    processed,
                    remaining,
                });
            }
            stores.push(StoreView {
                name: name.to_owned(),
                attempted,
                skipped: sample.skipped,
                timed_out: sample.timed_out,
                lock_failed: sample.lock_error.is_some(),
                steps,
            });
        }
        Self {
            timed_out,
            has_more_work,
            failed_steps,
            stores,
        }
    }
}
