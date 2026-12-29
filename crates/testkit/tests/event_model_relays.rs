//! Inspect real registrations without calling application code or a provider.
#![cfg(feature = "event-model-relays")]
#![allow(clippy::unwrap_used)]

use raddle::RuntimeBuilder;
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Codecs, Envelope, WireMessage};
use raddle_messaging::{BusBuilder, MessageBus};
use raddle_postgres::Store;
use raddle_postgres::events::{Aggregate, EventError, EventRelay, EventRelayMappings, EventStream};
use raddle_testkit::event_model::runtime::relays::{Error, Fold, FoldMatch, Outbound, describe};
use serde::{Deserialize, Serialize};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use uuid::Uuid;

#[derive(Deserialize, Serialize)]
struct Added<const V: u32>;
impl<const V: u32> WireMessage for Added<V> {
    const NAME: &'static str = "counter.added";
    const VERSION: u32 = V;
}

#[derive(Deserialize, Serialize)]
struct Notice<const V: u32>;
impl<const V: u32> WireMessage for Notice<V> {
    const NAME: &'static str = "counter.notice";
    const VERSION: u32 = V;
}

#[derive(Default)]
struct Counter<const EPOCH: u32, const VERSION: u32>;
impl<const E: u32, const V: u32> Aggregate for Counter<E, V> {
    const NAME: &'static str = "counter";
    const EPOCH: u32 = E;
    type Event = Added<V>;
    fn apply(&mut self, _: Self::Event) -> Result<(), EventError> {
        panic!("inspection folded an event")
    }
}

struct Offline;
impl Transport for Offline {
    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        panic!("inspection published a message")
    }
}

fn mapping<E, M>(_: E) -> Result<M, EventError> {
    panic!("inspection ran an event mapper")
}

async fn closed_store() -> Store {
    let pool = PgPoolOptions::new().connect_lazy_with(PgConnectOptions::new());
    pool.close().await;
    Store::new(pool)
}

fn publisher() -> BusBuilder {
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.remote("notices", Offline).unwrap();
    builder.route::<Notice<3>>("notices").unwrap();
    builder
}

fn relay<const INPUT: u32, const OUTPUT: u32>(
    store: &Store,
    stream: &EventStream,
    destination: &str,
) -> EventRelay {
    store
        .register_event_relay(
            "counter-relay",
            stream.clone(),
            Codecs::default(),
            destination,
            mapping::<Added<INPUT>, Notice<OUTPUT>>,
        )
        .unwrap()
}

#[tokio::test]
async fn actual_single_and_checked_relays_keep_exact_sorted_contracts_without_execution() {
    let store = closed_store().await;
    let id = Uuid::from_u128(99);
    let stream = EventStream::for_aggregate::<Counter<1, 2>>("private-tenant", id).unwrap();
    let single = relay::<2, 3>(&store, &stream, "notices");
    let mut mappings = EventRelayMappings::default();
    mappings
        .register(Codecs::default(), mapping::<Notice<1>, Notice<3>>)
        .unwrap();
    mappings
        .register(Codecs::default(), mapping::<Added<2>, Notice<3>>)
        .unwrap();
    // The execution registry keys by input name, even for a different version.
    assert!(
        mappings
            .register(Codecs::default(), mapping::<Added<1>, Notice<4>>)
            .is_err()
    );
    let checked = store
        .register_checked_event_relay("checked", stream, "notices", mappings)
        .unwrap();
    let mut builder = publisher();
    builder.external_system("notices", "billing").unwrap();
    assert!(builder.external_system("notices", "replacement").is_err());
    let bus = builder.build();
    let mut folds = [
        Fold::of::<Counter<2, 4>>().unwrap(),
        Fold::of::<Counter<1, 2>>().unwrap(),
    ];
    let report = describe(&bus, &folds, [&single, &checked]).unwrap();
    let [first, second, last] = report.relationships.as_slice() else {
        panic!("one single and two checked mappings expected");
    };
    assert_eq!(first.relay, "checked");
    assert_eq!(first.fold, FoldMatch::Exact);
    assert_eq!(second.fold, FoldMatch::DifferentEvent);
    assert_eq!(last.relay, "counter-relay");
    assert_eq!(last.outbound, Outbound::Named { system: "billing" });
    let json = serde_json::to_value(&report).unwrap();
    assert_eq!(
        json["folds"][0],
        serde_json::json!({
            "aggregate":"counter", "epoch":1, "event":{"name":"counter.added","version":2}
        })
    );
    assert_eq!(
        json["relationships"][2],
        serde_json::json!({
            "relay":"counter-relay", "aggregate":"counter", "epoch":1,
            "input":{"name":"counter.added","version":2},
            "output":{"name":"counter.notice","version":3},
            "destination":"notices", "fold":"exact",
            "outbound":{"status":"named","system":"billing"}
        })
    );
    let bytes = serde_json::to_string(&report).unwrap();
    assert!(!bytes.contains("private-tenant"));
    assert!(!bytes.contains(&id.to_string()));
    assert!(!bytes.contains("emitted_events"));
    folds.reverse();
    let reversed = describe(&bus, &folds, [&checked, &single]).unwrap();
    assert_eq!(serde_json::to_string(&reversed).unwrap(), bytes);
    let other = EventStream::for_aggregate::<Counter<1, 2>>("another-tenant", id).unwrap();
    let second_scope = relay::<2, 3>(&store, &other, "notices");
    let both = describe(&bus, &folds, [&single, &second_scope]).unwrap();
    assert_eq!(both.relationships.len(), 2);
    assert_eq!(both.relationships[0], both.relationships[1]);
}

#[tokio::test]
async fn fold_and_publisher_mismatches_are_independent_and_do_not_leak_external_names() {
    let store = closed_store().await;
    let stream =
        EventStream::for_aggregate::<Counter<1, 2>>("private", Uuid::from_u128(1)).unwrap();
    let folds = [Fold::of::<Counter<1, 2>>().unwrap()];
    let mut builder = publisher();
    builder.external_system("notices", "billing").unwrap();
    builder.remote("elsewhere", Offline).unwrap();
    builder.external_system("elsewhere", "warehouse").unwrap();
    let bus = builder.build();
    let wrong = relay::<1, 4>(&store, &stream, "notices");
    let report = describe(&bus, &folds, [&wrong]).unwrap();
    assert_eq!(report.relationships[0].fold, FoldMatch::DifferentVersion);
    assert_eq!(report.relationships[0].outbound, Outbound::DifferentVersion);
    assert!(!serde_json::to_string(&report).unwrap().contains("billing"));
    let other = relay::<2, 3>(&store, &stream, "elsewhere");
    let other_epoch = [Fold::of::<Counter<2, 2>>().unwrap()];
    let report = describe(&bus, &other_epoch, [&other]).unwrap();
    assert_eq!(report.relationships[0].fold, FoldMatch::DifferentEpoch);
    assert_eq!(report.relationships[0].outbound, Outbound::NoDirectRoute);
    assert!(
        !serde_json::to_string(&report)
            .unwrap()
            .contains("warehouse")
    );
    let missing = relay::<2, 3>(&store, &stream, "unknown");
    let report = describe(&bus, &[], [&missing]).unwrap();
    assert_eq!(report.relationships[0].fold, FoldMatch::UnknownAggregate);
    assert_eq!(report.relationships[0].outbound, Outbound::Unbound);
    let exact = relay::<2, 3>(&store, &stream, "notices");
    let check = |bus: MessageBus, expected| {
        let report = describe(&bus, &folds, [&exact]).unwrap();
        assert_eq!(report.relationships[0].outbound, expected);
    };
    check(publisher().build(), Outbound::Unnamed);
    let mut no_route = BusBuilder::new(RuntimeBuilder::default().build());
    no_route.remote("notices", Offline).unwrap();
    no_route.external_system("notices", "billing").unwrap();
    check(no_route.build(), Outbound::UnknownOutput);
    let mut stub = publisher();
    stub.external_system("notices", "billing").unwrap();
    stub.stub_remote_publications(Offline);
    check(stub.build(), Outbound::Unbound);
    let mut discard = BusBuilder::new(RuntimeBuilder::default().build());
    discard.discard_direct_publications("notices").unwrap();
    assert!(discard.external_system("notices", "billing").is_err());
    check(discard.build(), Outbound::Unbound);
    let mut local = BusBuilder::new(RuntimeBuilder::default().build());
    local.durable("notices", store).unwrap();
    local.route::<Notice<3>>("notices").unwrap();
    assert!(local.external_system("notices", "billing").is_err());
    check(local.build(), Outbound::Unbound);
}

#[test]
fn invalid_and_duplicate_declarations_never_become_relationships() {
    #[derive(Default)]
    struct Invalid;
    impl Aggregate for Invalid {
        const NAME: &'static str = "invalid/name";
        const EPOCH: u32 = 1;
        type Event = Added<2>;
        fn apply(&mut self, _: Self::Event) -> Result<(), EventError> {
            panic!("invalid aggregate")
        }
    }
    assert_eq!(Fold::of::<Invalid>().unwrap_err(), Error::InvalidName);
    assert_eq!(
        Fold::of::<Counter<0, 1>>().unwrap_err(),
        Error::InvalidEpoch
    );
    assert_eq!(
        Fold::of::<Counter<{ u32::MAX }, 1>>().unwrap_err(),
        Error::InvalidEpoch
    );
    assert_eq!(
        Fold::of::<Counter<1, 0>>().unwrap_err(),
        Error::InvalidEvent
    );
    let mut builder = publisher();
    assert!(
        builder
            .external_system("notices", "https://private")
            .is_err()
    );
    assert!(builder.external_system("missing", "billing").is_err());
    let bus = builder.build();
    let folds = [
        Fold::of::<Counter<1, 1>>().unwrap(),
        Fold::of::<Counter<1, 2>>().unwrap(),
    ];
    assert_eq!(
        describe(&bus, &folds, []).unwrap_err(),
        Error::DuplicateFold
    );
    let mut mappings = EventRelayMappings::default();
    assert!(
        mappings
            .register(Codecs::default(), mapping::<Added<0>, Notice<3>>)
            .is_err()
    );
    assert!(
        mappings
            .register(Codecs::default(), mapping::<Added<1>, Notice<0>>)
            .is_err()
    );
    mappings
        .register(Codecs::default(), mapping::<Added<1>, Notice<3>>)
        .unwrap();
}

#[tokio::test]
async fn projected_output_cannot_stand_in_for_the_registered_relay_output() {
    use raddle::routing::EndpointAlias;
    use raddle_messaging::routing::{
        MessageDeclaration, MessageRole, MessageSelector, RoutingConfig,
    };

    let store = closed_store().await;
    let stream =
        EventStream::for_aggregate::<Counter<1, 2>>("private", Uuid::from_u128(2)).unwrap();
    let relay = relay::<2, 3>(&store, &stream, "notices");
    let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
    builder.remote("notices", Offline).unwrap();
    builder.external_system("notices", "billing").unwrap();
    let mut routes = RoutingConfig::default();
    routes
        .declare(MessageDeclaration::of::<Notice<3>>(MessageRole::Outgoing).unwrap())
        .unwrap();
    routes
        .declare(MessageDeclaration::of::<Added<2>>(MessageRole::PublishOnly).unwrap())
        .unwrap();
    routes
        .transform::<Notice<3>, Added<2>>("project", 1, |_| {
            panic!("inspection projected a message")
        })
        .unwrap();
    routes
        .rule(
            "only-projected",
            "Projected destination",
            MessageSelector::exact::<Added<2>>().unwrap(),
            vec![EndpointAlias::try_new("notices").unwrap()],
        )
        .unwrap();
    let bus = builder.build_routed(routes).unwrap();
    let plan = bus.explain_contract(Notice::<3>::NAME, 3).unwrap();
    assert_eq!(plan.routes.len(), 1);
    assert!(!plan.routes[0].projections.is_empty());
    let report = describe(&bus, &[], [&relay]).unwrap();
    assert_eq!(report.relationships[0].outbound, Outbound::Projected);
}
