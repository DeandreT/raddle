//! Inspect ordinary outgoing deliveries before any dispatch or persistence.

use std::time::Duration;

use chrono::{TimeDelta, TimeZone, Utc};
use raddle::transport::{Transport, TransportError};
use raddle::wire::{Envelope, WireMessage};
use raddle::{Request, RuntimeBuilder};
use raddle_messaging::effects::{Effect, Effects, HandlerOutput};
use raddle_messaging::{BusBuilder, BusError, MessageContext, TrustedOrigin};
use raddle_postgres::DeliveryKind;
use raddle_testkit::scenario::{Checks, ScenarioError, run};
use uuid::Uuid;

use super::Reserved;

struct Offline;

impl Transport for Offline {
    async fn publish(&self, _: &str, _: &Envelope) -> Result<(), TransportError> {
        panic!("inspecting returned effects must not publish")
    }
}

#[derive(Clone, Copy, Debug)]
enum Case {
    Scheduled,
    Empty,
    Immediate,
    Mixed,
    Late,
    OtherDestination,
    OtherIdentity,
}

struct Schedule(MessageContext, Case);

impl Request for Schedule {
    type Reply = HandlerOutput<Uuid, ()>;
    type Error = BusError;
}

async fn scenario(case: Case) -> Result<(), ScenarioError<BusError>> {
    let now = Utc.timestamp_opt(1_800_000_000, 123_456_000).unwrap();
    let due = now + TimeDelta::minutes(5);
    let root = Envelope::encode(&Reserved(7)).unwrap();
    let parent = root.id();
    let context = MessageContext::new(
        TrustedOrigin::authenticated("tenant", "orders", None).unwrap(),
        root,
        now,
    );
    let correlation = context.correlation_id();
    run(
        Duration::from_secs(5),
        async {
            let mut builder = BusBuilder::new(RuntimeBuilder::default().build());
            let alias = if matches!(case, Case::OtherDestination) {
                "other"
            } else {
                "reminders"
            };
            builder.remote(alias, Offline)?;
            builder.route::<Reserved>(alias)?;
            let bus = builder.build();
            let mut runtime = RuntimeBuilder::default();
            runtime
                .handle(move |Schedule(context, case)| {
                    let bus = bus.clone();
                    async move {
                        let reminder = bus.intent(&Reserved(8), &context, true)?;
                        let reply = reminder.envelope.id();
                        let scheduled = reminder
                            .clone()
                            .with_available_at(context.now() + TimeDelta::seconds(300));
                        let immediate = || bus.intent(&Reserved(8), &context, true);
                        let intents = match case {
                            Case::Scheduled | Case::OtherDestination => vec![scheduled],
                            Case::Empty => vec![],
                            Case::Immediate => vec![reminder],
                            Case::Mixed => vec![scheduled, immediate()?],
                            Case::Late => {
                                vec![scheduled.with_available_at(due + TimeDelta::microseconds(1))]
                            }
                            Case::OtherIdentity => vec![immediate()?.with_available_at(due)],
                        };
                        Ok(HandlerOutput {
                            reply,
                            effects: Effects::returned((
                                Effect::inline(|_, _, _| panic!("inspection ran a callback")),
                                intents
                                    .into_iter()
                                    .map(Effect::Outgoing)
                                    .collect::<Vec<_>>(),
                            ))
                            .unwrap(),
                        })
                    }
                })
                .unwrap();
            Ok(runtime.build())
        },
        |runtime| async move { Ok(runtime.invoke(Schedule(context, case)).await.unwrap()) },
        |output| async move {
            let mut checks = Checks::default();
            let mut count = 0;
            for intent in output.effects.outgoing() {
                let message = &intent.envelope;
                checks.require(
                    message.id() == output.reply && message.id() != parent,
                    "identity",
                );
                checks.require(message.causation_id() == Some(parent), "causation");
                checks.correlated(message, correlation);
                checks.require(
                    message.contract() == Reserved::NAME && message.version() == Reserved::VERSION,
                    "contract",
                );
                for delivery in &intent.deliveries {
                    count += 1;
                    checks.require(
                        delivery.kind == DeliveryKind::Remote
                            && delivery.destination == "reminders",
                        "destination",
                    );
                    checks.require(delivery.available_at > now, "immediate delivery");
                    checks.require(delivery.available_at == due, "due time");
                }
            }
            checks.require(count == 1, "delivery count");
            checks
        },
    )
    .await
}

#[tokio::test]
async fn schedule_only_checks_reject_immediate_and_missing_deliveries() {
    scenario(Case::Scheduled).await.unwrap();
    for (case, expected) in [
        (Case::Empty, vec!["delivery count"]),
        (Case::Immediate, vec!["immediate delivery", "due time"]),
        (
            Case::Mixed,
            vec![
                "identity",
                "immediate delivery",
                "due time",
                "delivery count",
            ],
        ),
        (Case::Late, vec!["due time"]),
        (Case::OtherDestination, vec!["destination"]),
        (Case::OtherIdentity, vec!["identity"]),
    ] {
        let Err(ScenarioError::Assertions(reasons)) = scenario(case).await else {
            panic!("expected failed assertions for {case:?}");
        };
        assert_eq!(reasons, expected, "{case:?}");
    }
}
