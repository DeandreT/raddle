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

#[cfg(feature = "mysql-replay")]
#[tokio::test]
async fn mysql_replay_rejects_other_providers_before_registration() {
    let mysql = crate::native::MySqlReplayPolicy {
        store: raddle_mysql::Store::new(
            sqlx::mysql::MySqlPoolOptions::new()
                .connect_lazy("mysql://localhost/unused")
                .unwrap(),
        ),
    };
    let postgres = raddle_postgres::Store::new(
        PgPoolOptions::new()
            .connect_lazy("postgresql://localhost/unused")
            .unwrap(),
    );
    let sqlite = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    let ttl = Duration::from_secs(60);
    let clean = EndpointContract::new(HttpMethod::Post, "/work", "registration-work");
    let mut visible = clean.clone();
    visible.sqlite_replay = Some(SqliteReplayPolicy {
        store: raddle_sqlite::Store::new(sqlite)
            .enable_response_claims()
            .await
            .unwrap(),
        ttl,
    });
    let mut optional = clean.clone();
    optional.replay = Some(ReplayPolicy {
        store: postgres.clone(),
        scope: ReplayScope {
            tenant: true,
            user: true,
            endpoint: true,
        },
        mode: ReplayMode::SameTransaction,
        required: false,
        ttl,
    });
    let mut runtime = RuntimeBuilder::default();
    let retention = raddle_mysql::responses::ResponseRetention::new(ttl).unwrap();
    for invalid in [visible, optional] {
        let error = EndpointRegistration::prepare_with_mysql_claims(
            &mut runtime,
            invalid.clone(),
            Work,
            mysql.clone(),
            retention,
        )
        .err()
        .unwrap();
        assert!(
            error
                .errors
                .contains_key("MySQL replay requires one authenticated policy")
        );
        let error = EndpointRegistration::prepare_with_mysql_replay(
            &mut runtime,
            invalid,
            Work,
            mysql.clone(),
        )
        .err()
        .unwrap();
        assert!(
            error
                .errors
                .contains_key("MySQL replay requires one authenticated policy")
        );
    }
    let error = EndpointRegistration::prepare_with_mysql_replay(
        &mut runtime,
        clean.clone(),
        Work,
        mysql.clone(),
    )
    .err()
    .unwrap();
    assert!(
        error
            .errors
            .contains_key("after-commit forwarding requires a transaction")
    );
    let error = EndpointRegistration::prepare_with_mysql_claims(
        &mut runtime,
        clean,
        Work,
        mysql,
        retention,
    )
    .err()
    .unwrap();
    assert!(
        error
            .errors
            .contains_key("after-commit forwarding requires a transaction")
    );
}
