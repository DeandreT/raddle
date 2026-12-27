//! One application registering HTTP, gRPC, queue policies and remote aliases
//! before selecting the normal offline diagnostics command.
#![allow(clippy::unwrap_used)]

use std::convert::Infallible;
use std::io::{self, Write};
use std::process::ExitCode;
use std::time::Duration;

use raddle::routing::EndpointAlias;
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle::{Request, RuntimeBuilder};
use raddle_admin::application::{ApplicationDescription, CommandError, write_command};
use raddle_axum::native::{
    Endpoint, EndpointContext, EndpointContract, EndpointOutput, EndpointRegistration,
    EndpointResponse, HttpMethod, NativeApiBuilder, Problem, RequestInput,
};
use raddle_grpc::{Authenticated, AuthenticationError, GrpcBuilder};
use raddle_messaging::diagnostics::RejectedRouting;
use raddle_messaging::routing::{MessageDeclaration, MessageRole, RoutingConfig, SourceOptions};
use raddle_messaging::{BusBuilder, EndpointPolicies, MessageBus, PolicyQueueBuilder};
use raddle_policies::{
    Action, ErrorFilter, Jitter, Plan, PolicySet, ReplaySafety, Rule, Step, Tail,
};
use raddle_postgres::Store;
use raddle_rabbitmq::{Connection, Route};
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgPoolOptions;

#[derive(Deserialize, Serialize)]
struct Notice<const ACCOUNTING: bool>;

impl<const ACCOUNTING: bool> WireMessage for Notice<ACCOUNTING> {
    const NAME: &'static str = if ACCOUNTING {
        "accounting.notice"
    } else {
        "sales.notice"
    };
    const VERSION: u32 = 1;
}

impl Request for Notice<false> {
    type Reply = String;
    type Error = Infallible;
}

struct HttpNotice;

impl Endpoint for HttpNotice {
    type Input = ();
    type Resource = String;
    type Error = Infallible;

    async fn bind(&self, _: &mut RequestInput) -> Result<(), Problem> {
        Ok(())
    }

    async fn handle(
        &self,
        _: &mut EndpointContext,
        (): (),
    ) -> Result<EndpointOutput<String>, Infallible> {
        Ok(EndpointResponse::Json("ready".to_owned()).into())
    }
}

struct OnDemandBroker(String);

impl Transport for OnDemandBroker {
    async fn publish(&self, alias: &str, envelope: &Envelope) -> Result<(), TransportError> {
        let connection = Connection::connect(&self.0)
            .await
            .map_err(|_| TransportError::Transient)?;
        let publisher = connection
            .publisher([Route {
                alias: alias.to_owned(),
                exchange: String::new(),
                routing_key: "notices".to_owned(),
            }])
            .await
            .map_err(|_| TransportError::Transient)?;
        let outcome = publisher.publish(alias, envelope).await;
        drop(publisher);
        let _ = connection.close().await;
        outcome
    }
}

fn bus(database: &str, broker: &str, rejected: bool) -> Result<MessageBus, RejectedRouting> {
    let mut policies = PolicySet::default();
    policies.endpoint(
        "notices",
        Rule {
            filter: ErrorFilter::any(),
            plan: Plan::new(
                vec![Step::new(Action::Schedule(Duration::from_secs(3)))],
                Tail::Terminal(Action::DeadLetter),
                Jitter::None,
            )
            .unwrap(),
        },
    );
    let mut queue = PolicyQueueBuilder::new(
        "notices",
        8,
        Duration::from_secs(10),
        EndpointPolicies::new(policies),
    )
    .unwrap();
    queue
        .handle::<Notice<false>, Infallible, _, _>(
            |_, _| async { Ok(()) },
            ReplaySafety::Idempotent,
        )
        .unwrap();
    let (queue, _runner) = queue.build().unwrap();
    let pool = PgPoolOptions::new().connect_lazy(database).unwrap();
    let mut bus = BusBuilder::new(RuntimeBuilder::default().build());
    bus.policy_queue(queue).unwrap();
    bus.durable("pg-store", Store::new(pool)).unwrap();
    bus.remote("broker", OnDemandBroker(broker.to_owned()))
        .unwrap();
    let mut routing = RoutingConfig::default();
    routing
        .declare(MessageDeclaration::of::<Notice<false>>(MessageRole::Handled).unwrap())
        .unwrap();
    routing
        .declare(MessageDeclaration::of::<Notice<true>>(MessageRole::PublishOnly).unwrap())
        .unwrap();
    routing
        .source(
            "audit-copy",
            "internal sensitive description",
            SourceOptions::PASS_THROUGH,
            |_: &MessageDeclaration| Ok(vec![EndpointAlias::try_new("broker").unwrap()]),
        )
        .unwrap();
    routing
        .source(
            "business",
            "dispatch configured source",
            SourceOptions::TERMINATING,
            move |message: &MessageDeclaration| {
                let alias = if rejected {
                    "unknown"
                } else if message.contract().name() == Notice::<false>::NAME {
                    "notices"
                } else {
                    "broker"
                };
                Ok(vec![EndpointAlias::try_new(alias).unwrap()])
            },
        )
        .unwrap();
    routing
        .convention("trailing", "not selected", |_: &MessageDeclaration| {
            Ok(vec![])
        })
        .unwrap();
    bus.build_routed_inspected(routing)
}

fn command(
    args: &[String],
    output: impl Write,
    database: &str,
    broker: &str,
    reject: bool,
) -> Result<bool, CommandError> {
    let mut runtime = RuntimeBuilder::default();
    runtime
        .handle(|_: Authenticated<Notice<false>>| async { Ok("ready".to_owned()) })
        .unwrap();
    let endpoint = EndpointRegistration::prepare(
        &mut runtime,
        EndpointContract::new(HttpMethod::Get, "/notices", "notice-status"),
        HttpNotice,
    )
    .unwrap();
    let runtime = runtime.build();
    let mut http = NativeApiBuilder::new(runtime.clone(), |_: &_| {
        panic!("offline command must not authenticate HTTP")
    });
    http.endpoint(endpoint).unwrap();
    let mut grpc = GrpcBuilder::new(runtime, |_: String| async {
        Err(AuthenticationError::Rejected)
    });
    grpc.request::<Notice<false>>("read.notices").unwrap();
    let grpc = grpc.build();
    let report = bus(database, broker, reject)
        .map(|bus| ApplicationDescription::capture(&bus, &http, &grpc, []));
    write_command(args, report, output)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let database =
        std::env::var("DATABASE_URL").unwrap_or_else(|_| "postgresql://127.0.0.1:1/offline".into());
    let broker =
        std::env::var("RADDLE_RABBITMQ_URL").unwrap_or_else(|_| "amqp://127.0.0.1:1/%2f".into());
    match command(&args, io::stdout().lock(), &database, &broker, false) {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::from(1),
        Err(error) => {
            eprintln!("{error}");
            ExitCode::from(2)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn offline_command_freezes_real_registrations_and_never_touches_configured_providers() {
        let pg = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let amqp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let postgres = format!(
            "postgresql://fixture:private-password@{}/db",
            pg.local_addr().unwrap()
        );
        let rabbit = format!(
            "amqp://fixture:other-private-password@{}/%2f",
            amqp.local_addr().unwrap()
        );
        let run = |args: &[&str], reject| {
            let mut bytes = Vec::new();
            let args: Vec<_> = args.iter().map(|arg| (*arg).to_owned()).collect();
            let ok = command(&args, &mut bytes, &postgres, &rabbit, reject).unwrap();
            assert!(!String::from_utf8_lossy(&bytes).contains("private-password"));
            assert!(!String::from_utf8_lossy(&bytes).contains("internal sensitive description"));
            (ok, bytes)
        };
        let (ok, accepted) = run(&["describe"], false);
        assert!(ok);
        assert_eq!(run(&["capabilities"], false), (true, accepted.clone()));
        let report: serde_json::Value = serde_json::from_slice(&accepted).unwrap();
        assert_eq!(report["schema_version"], 1);
        assert_eq!(report["http"][0]["route"], "/notices");
        assert_eq!(
            report["dispatch_contracts"][0]["permission"],
            "read.notices"
        );
        assert_eq!(report["grpc"][0]["path"], raddle_grpc::INVOKE_PATH);
        let endpoints = report["messaging"]["endpoints"].as_array().unwrap();
        let notices = endpoints.iter().find(|e| e["alias"] == "notices").unwrap();
        let rule = &notices["policy"]["handlers"][0]["rules"][0];
        assert_eq!(rule["scope"], "endpoint");
        assert_eq!(rule["plan"]["steps"][0]["action"]["schedule"]["secs"], 3);
        assert_eq!(rule["plan"]["tail"]["terminal"], "dead_letter");
        assert!(
            endpoints
                .iter()
                .any(|e| e["alias"] == "pg-store" && e["mode"] == "postgres_durable")
        );
        assert!(
            endpoints
                .iter()
                .any(|e| e["alias"] == "broker" && e["mode"] == "remote")
        );
        let (ok, selected) = run(&["describe-route", "accounting.notice@1"], false);
        assert!(ok);
        let selected: serde_json::Value = serde_json::from_slice(&selected).unwrap();
        assert_eq!(selected["declared_role"], "publish_only");
        assert_eq!(selected["handlers"], serde_json::json!([]));
        let stages = selected["sources"].as_array().unwrap();
        assert!(
            stages
                .iter()
                .any(|step| step["source"] == "audit-copy"
                    && step["options"]["pass_through"] == true)
        );
        assert!(
            stages
                .iter()
                .any(|step| step["source"] == "business" && step["blocking"] == 1)
        );
        assert!(
            stages
                .iter()
                .any(|step| step["source"] == "trailing" && step["skipped"] == true)
        );
        let (ok, ambiguity) = run(&["describe-route", "notice"], false);
        assert!(!ok);
        let ambiguity: serde_json::Value = serde_json::from_slice(&ambiguity).unwrap();
        assert_eq!(ambiguity["status"], "ambiguous");
        assert_eq!(ambiguity["candidates"].as_array().unwrap().len(), 2);
        let (ok, rejected) = run(&["describe"], true);
        assert!(!ok);
        let rejected: serde_json::Value = serde_json::from_slice(&rejected).unwrap();
        assert_eq!(rejected["reason"], "unknown_endpoint");
        assert_eq!(rejected["candidates"][1]["name"], "sales.notice");
        tokio::select! {
            _ = pg.accept() => panic!("offline command touched PostgreSQL"),
            _ = amqp.accept() => panic!("offline command touched RabbitMQ"),
            () = tokio::time::sleep(Duration::from_millis(50)) => {}
        }
    }
}
