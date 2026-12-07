//! Inspect the prepared application without executing its registered handlers.

use std::convert::Infallible;
use std::error::Error;
use std::io::{self, Write};
use std::process::ExitCode;
use std::time::Duration;

use raddle::wire::WireMessage;
use raddle::{Event, Request, RuntimeBuilder, SubscriptionName};
use raddle_testkit::event_model::monitor::publish;
use raddle_testkit::event_model::runtime::{Contract, Declared, Registered, Role, describe};
use serde::{Deserialize, Serialize};

#[derive(Deserialize, Serialize)]
struct Place;

impl WireMessage for Place {
    const NAME: &'static str = "orders.place";
    const VERSION: u32 = 2;
}

impl Request for Place {
    type Reply = ();
    type Error = Infallible;
}

#[derive(Deserialize, Serialize)]
struct Find;

impl WireMessage for Find {
    const NAME: &'static str = "orders.find";
    const VERSION: u32 = 1;
}

impl Request for Find {
    type Reply = Order;
    type Error = Infallible;
}

#[derive(Deserialize, Serialize)]
struct Order;

impl WireMessage for Order {
    const NAME: &'static str = "orders.order";
    const VERSION: u32 = 3;
}

impl Event for Order {
    type Error = Infallible;
}

async fn run(module: Option<&str>, monitor: Option<&str>) -> Result<(), Box<dyn Error>> {
    let subscriber = SubscriptionName::try_new("audit-order")?;
    let mut runtime = RuntimeBuilder::default();
    runtime.handle(|_: Place| async { panic!("inspection executed a command") })?;
    runtime.handle(|_: Find| async { panic!("inspection executed a query") })?;
    runtime.subscribe::<Order, _, _>(subscriber.clone(), |_| async {
        panic!("inspection executed an event subscriber")
    })?;
    let runtime = runtime.build();

    let declared = [
        Declared {
            slice: "orders.place",
            module: "ordering",
            role: Role::Command {
                input: Contract::of::<Place>()?,
            },
        },
        Declared {
            slice: "orders.find",
            module: "ordering",
            role: Role::Query {
                input: Contract::of::<Find>()?,
                read_model: Contract::of::<Order>()?,
            },
        },
        Declared {
            slice: "orders.audit",
            module: "audit",
            role: Role::EventSubscriber {
                input: Contract::of::<Order>()?,
                subscription: subscriber.as_str().to_owned(),
            },
        },
    ];
    let registered = [
        Registered::command::<Place>(&runtime, "orders.place", "fulfillment")?
            .ok_or("missing command registration")?,
        Registered::query::<Find>(&runtime, "orders.find", "ordering")?
            .ok_or("missing query registration")?,
        Registered::subscriber::<Order>(&runtime, "orders.audit", "audit", &subscriber)?
            .ok_or("missing subscription")?,
    ];
    let report = describe(&declared, &registered, module).map_err(|error| error.to_string())?;
    if let Some(url) = monitor {
        publish(url, &report, Duration::from_secs(5)).await?;
    } else {
        let mut stdout = io::stdout().lock();
        serde_json::to_writer(&mut stdout, &report)?;
        stdout.write_all(b"\n")?;
        stdout.flush()?;
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let (module, monitor) = match args.as_slice() {
        [command, rest @ ..] if command == "describe" && rest.len() <= 1 => {
            (rest.first().map(String::as_str), None)
        }
        [command, url, rest @ ..] if command == "publish" && rest.len() <= 1 => {
            (rest.first().map(String::as_str), Some(url.as_str()))
        }
        _ => {
            eprintln!("usage: inspect_event_model describe [MODULE] | publish URL [MODULE]");
            return ExitCode::from(2);
        }
    };
    match run(module, monitor).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::from(1)
        }
    }
}
