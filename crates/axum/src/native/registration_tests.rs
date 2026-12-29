#![allow(clippy::unwrap_used)]

use std::time::Duration;

use axum::http::StatusCode;
use raddle::{RuntimeBuilder, wire::WireMessage};
use serde::{Deserialize, Serialize};
use sqlx::{postgres::PgPoolOptions, sqlite::SqlitePoolOptions};

use crate::native::{
    DeduplicationPolicy, Endpoint, EndpointContext, EndpointContract, EndpointOutput,
    EndpointRegistration, HttpForwarding, HttpForwardingMode, HttpForwardingPhase, HttpMethod,
    Problem, ReplayMode, ReplayPolicy, ReplayScope, RequestInput, SqliteReplayPolicy,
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

fn versioned_work(version: &str) -> EndpointContract {
    let mut contract = EndpointContract::new(HttpMethod::Post, "/work", "registration-work");
    contract.versioning = Some(super::Versioning {
        supported: vec![super::ApiVersion::new(version)],
        mapped: vec![],
        readers: vec![super::VersionReader::Header("X-Api-Version".into())],
        default: None,
        neutral: false,
    });
    contract
}

fn refusal() -> DeduplicationPolicy {
    DeduplicationPolicy::new(raddle_postgres::Store::new(
        PgPoolOptions::new()
            .connect_lazy("postgresql://localhost/unused")
            .unwrap(),
    ))
}

#[tokio::test]
async fn intent_headers_must_be_independent_of_active_selectors() {
    use super::{CookieSessions, CsrfPolicy, DeduplicationKey, VersionReader};
    for (header, reader, neutral, session, accepted) in [
        (
            "X-API-Version",
            VersionReader::Header("X-Api-Version".into()),
            false,
            false,
            false,
        ),
        (
            "X-API-Version",
            VersionReader::Header("X-Api-Version".into()),
            true,
            false,
            true,
        ),
        (
            "X-API-Version",
            VersionReader::Query("X-API-Version".into()),
            false,
            false,
            true,
        ),
        (
            "Content-Type",
            VersionReader::MediaType("v".into()),
            false,
            false,
            false,
        ),
        (
            "X-Csrf-Token",
            VersionReader::Query("v".into()),
            false,
            true,
            false,
        ),
        (
            "X-Csrf-Token",
            VersionReader::Query("v".into()),
            false,
            false,
            true,
        ),
        (
            "X-Intent",
            VersionReader::Header("X-Api-Version".into()),
            false,
            true,
            true,
        ),
    ] {
        let mut contract = versioned_work("1");
        let config = contract.versioning.as_mut().unwrap();
        config.readers = vec![reader];
        config.neutral = neutral;
        if session {
            contract.csrf = CsrfPolicy::Session(CookieSessions::new(4, false).unwrap());
        }
        let mut policy = refusal();
        policy.key = DeduplicationKey::Header(header.parse().unwrap());
        contract.deduplication = Some(policy);
        let result = EndpointRegistration::prepare(&mut RuntimeBuilder::default(), contract, Work);
        if accepted {
            result.unwrap();
        } else {
            assert!(
                result
                    .err()
                    .unwrap()
                    .errors
                    .contains_key("deduplication header")
            );
        }
    }
}

#[tokio::test]
async fn shared_operation_preserves_duplicate_marker_in_either_order() {
    struct Plain;

    impl Endpoint for Plain {
        type Input = ();
        type Resource = ();
        type Error = Problem;

        async fn bind(&self, _: &mut RequestInput) -> Result<(), Problem> {
            unreachable!()
        }

        async fn handle(
            &self,
            _: &mut EndpointContext,
            _: (),
        ) -> Result<EndpointOutput<()>, Problem> {
            unreachable!()
        }
    }

    for plain_first in [true, false] {
        let mut runtime = RuntimeBuilder::default();
        let mut plain = versioned_work("1");
        plain.name = "plain-work".into();
        let plain = EndpointRegistration::prepare(&mut runtime, plain, Plain).unwrap();
        let mut guarded = versioned_work("2");
        guarded.deduplication = Some(refusal());
        let guarded = EndpointRegistration::prepare(&mut runtime, guarded, Work).unwrap();
        let sessions = super::CookieSessions::new(4, false).unwrap();
        let mut builder = super::NativeApiBuilder::cookie_sessions(runtime.build(), sessions);
        if plain_first {
            builder.endpoint(plain).unwrap().endpoint(guarded).unwrap();
        } else {
            builder.endpoint(guarded).unwrap().endpoint(plain).unwrap();
        }
        let api = builder.build();
        let responses = &api.specification()["paths"]["/work"]["post"]["responses"];
        assert_eq!(responses["409"]["x-duplicate-request"], true);
        assert!(responses["400"]["x-duplicate-request"].is_null());
    }
}

#[tokio::test]
async fn after_commit_forwarding_requires_a_postgres_scope() {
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

        let mut dedup = DeduplicationPolicy::new(postgres.clone());
        dedup.required = false;
        contract.deduplication = Some(dedup.clone());
        let error = EndpointRegistration::prepare(&mut runtime, contract.clone(), Work)
            .err()
            .unwrap();
        assert!(error.errors.contains_key("logical deduplication policy"));

        contract.deduplication = None;
        contract.replay = Some(ReplayPolicy {
            store: postgres.clone(),
            scope: ReplayScope {
                tenant: false,
                user: false,
                endpoint: true,
            },
            mode,
            required: false,
            ttl,
        });
        let error = EndpointRegistration::prepare(&mut runtime, contract.clone(), Work)
            .err()
            .unwrap();
        assert!(error.errors.contains_key("SQLite response replay policy"));

        contract.sqlite_replay = None;
        contract.deduplication = Some(dedup);
        let error = EndpointRegistration::prepare(&mut runtime, contract.clone(), Work)
            .err()
            .unwrap();
        assert!(error.errors.contains_key("logical deduplication policy"));

        // Refusals happened before registering this endpoint type on the builder.
        contract.deduplication = None;
        EndpointRegistration::prepare(&mut runtime, contract, Work).unwrap();
    }

    let mut runtime = RuntimeBuilder::default();
    let mut contract = EndpointContract::new(HttpMethod::Post, "/work", "registration-work");
    contract.deduplication = Some(DeduplicationPolicy::new(postgres));
    EndpointRegistration::prepare(&mut runtime, contract, Work).unwrap();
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
    let mut dedup = clean.clone();
    let mut policy = DeduplicationPolicy::new(postgres);
    policy.required = false;
    dedup.deduplication = Some(policy);
    let mut runtime = RuntimeBuilder::default();
    let retention = raddle_mysql::responses::ResponseRetention::new(ttl).unwrap();
    for invalid in [visible, optional, dedup] {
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
