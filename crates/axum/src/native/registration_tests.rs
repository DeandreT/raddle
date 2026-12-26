#![allow(clippy::unwrap_used)]

use std::time::Duration;

use axum::http::StatusCode;
use raddle::{RuntimeBuilder, wire::WireMessage};
use serde::{Deserialize, Serialize};
use sqlx::{postgres::PgPoolOptions, sqlite::SqlitePoolOptions};

use crate::native::{
    Endpoint, EndpointContext, EndpointContract, EndpointOutput, EndpointRegistration,
    HttpForwarding, HttpForwardingMode, HttpForwardingPhase, HttpMethod, Problem, ReplayMode,
    ReplayPolicy, ReplayScope, RequestInput, SqliteReplayPolicy,
};

#[derive(Deserialize, Serialize)]
struct Work;

impl WireMessage for Work {
    const NAME: &'static str = "registration-work";
    const VERSION: u32 = 1;
}

impl Endpoint for Work {
    type Input = ();
    type Resource = ();
    type Error = Problem;

    async fn bind(&self, _: &mut RequestInput) -> Result<(), Problem> {
        unreachable!("registration must not bind a request");
    }

    async fn handle(&self, _: &mut EndpointContext, _: ()) -> Result<EndpointOutput<()>, Problem> {
        unreachable!("registration must not execute a handler or open its business scope");
    }

    fn forwarding(&self) -> Vec<HttpForwarding> {
        vec![HttpForwarding::of::<Work>(
            HttpForwardingMode::Send,
            HttpForwardingPhase::AfterCommit,
        )]
    }
}

#[tokio::test]
async fn after_commit_forwarding_requires_postgres_replay() {
    let sqlite = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    let claims = raddle_sqlite::Store::new(sqlite)
        .enable_response_claims()
        .await
        .unwrap();
    let postgres = raddle_postgres::Store::new(
        PgPoolOptions::new()
            .connect_lazy("postgresql://localhost/unused")
            .unwrap(),
    );
    let ttl = Duration::from_secs(60);

    for mode in [ReplayMode::SeparateClaim, ReplayMode::SameTransaction] {
        let mut runtime = RuntimeBuilder::default();
        let mut contract = EndpointContract::new(HttpMethod::Post, "/work", "registration-work");
        contract.sqlite_replay = Some(SqliteReplayPolicy {
            store: claims.clone(),
            ttl,
        });
        let error = EndpointRegistration::prepare(&mut runtime, contract.clone(), Work)
            .err()
            .unwrap();
        assert_eq!(error.status, StatusCode::BAD_REQUEST.as_u16());
        assert!(
            error
                .errors
                .contains_key("after-commit forwarding requires a transaction")
        );

        contract.replay = Some(ReplayPolicy {
            store: postgres.clone(),
            scope: ReplayScope {
                tenant: false,
                user: false,
                endpoint: true,
            },
            mode,
            required: true,
            ttl,
        });
        let error = EndpointRegistration::prepare(&mut runtime, contract.clone(), Work)
            .err()
            .unwrap();
        assert!(error.errors.contains_key("SQLite response replay policy"));

        // Refusals happened before registering this endpoint type on the builder.
        contract.sqlite_replay = None;
        EndpointRegistration::prepare(&mut runtime, contract, Work).unwrap();
    }
}
