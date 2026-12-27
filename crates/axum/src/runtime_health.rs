use std::num::NonZeroU16;

use axum::http::StatusCode;
use axum::routing::get;
use axum::{Extension, Json};
use schemars::JsonSchema;
use schemars::generate::Contract;
use serde::Serialize;
use serde_json::json;

use crate::{ApiBuilder, ApiError, Permission, Principal, specification};

/// Locally reported state of an enrolled listener.
#[derive(Clone, Copy, Debug, Eq, PartialEq, JsonSchema, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ListenerState {
    /// Currently accepting traffic.
    Accepting,
    /// Paused by listener backpressure.
    TooBusy,
    /// Paused by an application-wide latch.
    GloballyLatched,
    /// No longer accepting traffic.
    Stopped,
    /// The current state is unavailable.
    Unknown,
}

/// One local listener sample, identified by an application-chosen public URI.
#[derive(Clone, Debug, Eq, PartialEq, JsonSchema, Serialize)]
pub struct ListenerHealth {
    uri: String,
    state: ListenerState,
    in_flight_limit: Option<NonZeroU16>,
    partition_depth: Option<ListenerPartitionDepth>,
}

/// Observed waiting and active work in an enrolled partitioned listener.
#[derive(Clone, Copy, Debug, Eq, PartialEq, JsonSchema, Serialize)]
pub struct ListenerPartitionDepth {
    /// Configured execution lanes, excluding the exempt lane.
    pub lane_count: usize,
    /// Accepted waiting work, including exempt jobs and excluding active jobs.
    pub waiting: usize,
    /// Waiting work in the busiest execution lane, excluding exempt work.
    pub busiest_lane: usize,
    /// Waiting work that does not use an execution lane.
    pub exempt_waiting: usize,
    /// Active work, sampled independently of the waiting depths.
    pub active: usize,
}

impl ListenerHealth {
    /// Supplies a safe display URI, never a connection string. Credentials,
    /// query strings and fragments are rejected.
    pub fn new(uri: &str, state: ListenerState) -> Result<Self, ApiError> {
        let parsed = url::Url::parse(uri).map_err(|_| ApiError::invalid())?;
        if uri.len() > 512
            || parsed.cannot_be_a_base()
            || !parsed.username().is_empty()
            || parsed.password().is_some()
            || parsed.query().is_some()
            || parsed.fragment().is_some()
        {
            return Err(ApiError::invalid());
        }
        Ok(Self {
            uri: parsed.into(),
            state,
            in_flight_limit: None,
            partition_depth: None,
        })
    }

    /// Adds a per-consumer limit observed by the adapter. Use `None` if the
    /// transport does not report a limit or the consumer's limit is unavailable.
    /// This is distinct from a queue depth, batch size or local buffering limit.
    pub fn with_in_flight_limit(mut self, limit: Option<NonZeroU16>) -> Self {
        self.in_flight_limit = limit;
        self
    }

    /// Adds an actual partition depth sample. An unpartitioned listener or
    /// unavailable sample stays `null`; a sampled empty queue reports zero.
    pub fn with_partition_depth(mut self, depth: Option<ListenerPartitionDepth>) -> Self {
        self.partition_depth = depth;
        self
    }

    /// The listener's display URI, suitable for selecting a readiness scope.
    pub fn uri(&self) -> &str {
        &self.uri
    }
}

#[derive(Serialize, JsonSchema)]
struct RuntimeLive {
    live: bool,
}

#[derive(Clone, Copy, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
enum Health {
    Healthy,
    Degraded,
    Unhealthy,
}

impl Health {
    fn status(self) -> StatusCode {
        match self {
            Self::Healthy | Self::Degraded => StatusCode::OK,
            Self::Unhealthy => StatusCode::SERVICE_UNAVAILABLE,
        }
    }
}

#[derive(Serialize, JsonSchema)]
struct RuntimeReady {
    status: Health,
    runtime_open: bool,
    listeners: Vec<ListenerHealth>,
}

impl ApiBuilder {
    /// Mounts `/live` and `/ready` under `prefix`, both requiring Inspect.
    ///
    /// Liveness checks runtime admission. Readiness also reports local listener
    /// samples from the supplied closure. Select the desired listener scope in
    /// that closure; an empty selection does not fail an open runtime. Busy or
    /// latched or unavailable listeners degrade readiness; if every selected listener is
    /// stopped, readiness fails. This is not a database or broker health probe.
    pub fn runtime_health(
        &mut self,
        prefix: &str,
        listeners: impl Fn() -> Vec<ListenerHealth> + Send + Sync + 'static,
    ) -> Result<&mut Self, ApiError> {
        let live_path = format!("{prefix}/live");
        let ready_path = format!("{prefix}/ready");
        let live_index = self.reserve(&live_path, "get")?;
        let ready_index = match self.reserve(&ready_path, "get") {
            Ok(index) => index,
            Err(error) => {
                self.registered.remove(&(live_path, "get".into()));
                return Err(error);
            }
        };
        let live = specification::schema::<RuntimeLive>(
            "RuntimeLiveness",
            Contract::Serialize,
            &mut self.schemas,
        );
        let ready = specification::schema::<RuntimeReady>(
            "RuntimeReadiness",
            Contract::Serialize,
            &mut self.schemas,
        );
        for (path, schema, index, tag) in [
            (&live_path, live, live_index, "liveness"),
            (&ready_path, ready, ready_index, "readiness"),
        ] {
            let mut operation = specification::operation("get", index, None, schema.clone(), 200);
            operation["tags"] = json!([tag]);
            operation["responses"]["503"] = json!({
                "description":"The runtime or configured listener scope is unavailable",
                "content":{"application/json":{"schema":schema}}
            });
            self.paths.entry(path.clone()).or_insert_with(|| json!({}))["get"] = operation;
        }
        let live_runtime = self.runtime.clone();
        let ready_runtime = self.runtime.clone();
        let listeners = std::sync::Arc::new(listeners);
        self.router = self
            .router
            .clone()
            .route(
                &live_path,
                get(move |Extension(principal): Extension<Principal>| {
                    let live = !live_runtime.is_closed();
                    async move {
                        principal.require(Permission::Inspect)?;
                        let status = if live {
                            StatusCode::OK
                        } else {
                            StatusCode::SERVICE_UNAVAILABLE
                        };
                        Ok::<_, ApiError>((status, Json(RuntimeLive { live })))
                    }
                }),
            )
            .route(
                &ready_path,
                get(move |Extension(principal): Extension<Principal>| {
                    let runtime = ready_runtime.clone();
                    let listeners = listeners.clone();
                    async move {
                        principal.require(Permission::Inspect)?;
                        let listeners = listeners();
                        let runtime_open = !runtime.is_closed();
                        let status = if !runtime_open
                            || (!listeners.is_empty()
                                && listeners
                                    .iter()
                                    .all(|row| row.state == ListenerState::Stopped))
                        {
                            Health::Unhealthy
                        } else if listeners.iter().any(|row| {
                            matches!(
                                row.state,
                                ListenerState::TooBusy
                                    | ListenerState::GloballyLatched
                                    | ListenerState::Unknown
                            )
                        }) {
                            Health::Degraded
                        } else {
                            Health::Healthy
                        };
                        Ok::<_, ApiError>((
                            status.status(),
                            Json(RuntimeReady {
                                status,
                                runtime_open,
                                listeners,
                            }),
                        ))
                    }
                }),
            );
        Ok(self)
    }
}
