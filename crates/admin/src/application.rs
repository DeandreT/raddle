//! Metadata commands to run before binding listeners or starting provider workers.

use std::io::{self, Write};

use raddle_axum::native::{HttpEndpointDescriptor, NativeApiBuilder};
use raddle_grpc::{GrpcService, RegisteredContract, RpcEndpoint};
use raddle_messaging::MessageBus;
use raddle_messaging::diagnostics::{BusDescription, ContractLookupError, RejectedRouting};
use serde::Serialize;

/// One frozen report assembled from the application's real endpoint registries.
#[derive(Serialize)]
pub struct ApplicationDescription<'a> {
    schema_version: u32,
    messaging: BusDescription,
    http: Vec<HttpEndpointDescriptor>,
    grpc: Vec<RpcEndpoint<'a>>,
    dispatch_contracts: Vec<RegisteredContract<'a>>,
}

impl<'a> ApplicationDescription<'a> {
    /// Reads registrations without invoking endpoints or opening provider sockets.
    /// Pass any additional protobuf-first service descriptors from the same
    /// application's prepared registrations.
    pub fn capture(
        bus: &MessageBus,
        http: &NativeApiBuilder,
        dispatch: &'a GrpcService,
        additional_rpc: impl IntoIterator<Item = RpcEndpoint<'a>>,
    ) -> Self {
        let mut mounted: Vec<_> = http.endpoint_descriptors().collect();
        mounted.sort_by(|left, right| {
            (
                &left.route,
                left.method,
                &left.version,
                &left.accepts,
                &left.name,
            )
                .cmp(&(
                    &right.route,
                    right.method,
                    &right.version,
                    &right.accepts,
                    &right.name,
                ))
        });
        let mut grpc: Vec<_> = std::iter::once(dispatch.endpoint_descriptor())
            .chain(additional_rpc)
            .collect();
        grpc.sort_by_key(|descriptor| (descriptor.path, descriptor.permission));
        Self {
            schema_version: 1,
            messaging: bus.describe(),
            http: mounted,
            grpc,
            dispatch_contracts: dispatch.registered_contracts().collect(),
        }
    }
}

/// Stops an offline command from producing a successful report.
#[derive(Debug, thiserror::Error)]
pub enum CommandError {
    /// Incorrect arguments; no host startup is necessary to report this.
    #[error("usage: describe | capabilities | describe-route CONTRACT[@VERSION]")]
    Usage,
    /// The command could not write a JSON document.
    #[error("could not write application diagnostics")]
    Output,
}

/// Selects and writes a stable JSON description from an already prepared app.
///
/// Returns `true` for a successful report and `false` when a candidate was
/// rejected or a query did not select one registered contract. Both outcomes
/// produce JSON. No operational database commands run on this path.
pub fn write_command(
    args: &[String],
    application: Result<ApplicationDescription<'_>, RejectedRouting>,
    mut output: impl Write,
) -> Result<bool, CommandError> {
    let query = match args {
        [command] if matches!(command.as_str(), "describe" | "capabilities") => None,
        [command, name] if command == "describe-route" => Some(name.as_str()),
        _ => return Err(CommandError::Usage),
    };
    let accepted = match application {
        Err(rejected) => {
            write_json(&mut output, &rejected)?;
            false
        }
        Ok(application) => match query {
            None => {
                write_json(&mut output, &application)?;
                true
            }
            Some(name) => match application.messaging.lookup(name) {
                Ok(selected) => {
                    write_json(&mut output, selected)?;
                    true
                }
                Err(error @ (ContractLookupError::Unknown | ContractLookupError::Ambiguous(_))) => {
                    write_json(&mut output, &error)?;
                    false
                }
            },
        },
    };
    Ok(accepted)
}

fn write_json(mut output: impl Write, value: &impl Serialize) -> Result<(), CommandError> {
    serde_json::to_writer_pretty(&mut output, value).map_err(|_| CommandError::Output)?;
    output
        .write_all(b"\n")
        .map_err(|_: io::Error| CommandError::Output)
}
