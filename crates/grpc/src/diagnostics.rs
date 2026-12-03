use std::collections::BTreeMap;

use prost::Message as _;
use prost_types::{FileDescriptorSet, MethodDescriptorProto, ServiceDescriptorProto};
use serde::Serialize;

use crate::ConfigurationError;
use crate::typed::identifier;

pub(crate) const BUILTIN_DESCRIPTORS: &[u8] =
    tonic::include_file_descriptor_set!("raddle_grpc_descriptor");

/// Native protobuf RPC call shape, as defined by the method's request and reply.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RpcShape {
    /// A single request and response.
    Unary,
    /// A single request and a response stream.
    ServerStreaming,
    /// A request stream and a single response.
    ClientStreaming,
    /// A request stream and a response stream.
    Bidirectional,
}

/// Diagnostic protobuf contract for one configured gRPC endpoint.
///
/// This is local configuration, independent of socket binding and peer
/// negotiation. Streaming types are the type of one item on that side.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[non_exhaustive]
pub struct RpcEndpoint<'a> {
    /// Fully qualified protobuf service name.
    pub service: &'a str,
    /// Case-sensitive protobuf method name.
    pub method: &'a str,
    /// Canonical HTTP/2 path.
    pub path: &'a str,
    /// Fully qualified protobuf input type, without a leading dot.
    pub request_type: &'a str,
    /// Fully qualified protobuf output type, without a leading dot.
    pub response_type: &'a str,
    /// Streaming directions declared by the protobuf method.
    pub shape: RpcShape,
    /// Configured permission alias; `None` means checked per wire contract.
    pub permission: Option<&'a str>,
}

/// An application wire contract configured on the generic Dispatch endpoint.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[non_exhaustive]
pub struct RegisteredContract<'a> {
    /// Exact wire identity registered by the application.
    pub name: &'a str,
    /// Exact accepted contract version.
    pub version: u32,
    /// Permission required for this contract and version.
    pub permission: &'a str,
}

pub(crate) struct Schema {
    pub(crate) request_type: String,
    pub(crate) response_type: String,
    pub(crate) shape: RpcShape,
}

pub(crate) fn schemas(
    service: &str,
    descriptor_set: &[u8],
) -> Result<BTreeMap<String, MethodDescriptorProto>, ConfigurationError> {
    let descriptors = FileDescriptorSet::decode(descriptor_set)
        .map_err(|_| ConfigurationError::InvalidDescriptor)?;
    let mut matches = descriptors.file.into_iter().flat_map(|file| {
        let package = file.package.unwrap_or_default();
        file.service
            .into_iter()
            .filter(move |candidate| service_matches(service, &package, candidate))
    });
    let matching = matches
        .next()
        .ok_or(ConfigurationError::InvalidDescriptor)?;
    if matches.next().is_some() {
        return Err(ConfigurationError::InvalidDescriptor);
    }
    let mut methods = BTreeMap::new();
    for method in matching.method {
        let name = method.name().to_owned();
        if methods.insert(name, method).is_some() {
            return Err(ConfigurationError::InvalidDescriptor);
        }
    }
    Ok(methods)
}

fn service_matches(full_name: &str, package: &str, candidate: &ServiceDescriptorProto) -> bool {
    let (expected_package, expected_name) = full_name.rsplit_once('.').unwrap_or(("", full_name));
    package == expected_package && candidate.name() == expected_name
}

impl Schema {
    pub(crate) fn from_method(method: &MethodDescriptorProto) -> Result<Self, ConfigurationError> {
        let type_name = |name: &str| {
            name.strip_prefix('.')
                .filter(|name| !name.is_empty() && name.split('.').all(identifier))
                .map(str::to_owned)
                .ok_or(ConfigurationError::InvalidDescriptor)
        };
        let shape = match (method.client_streaming(), method.server_streaming()) {
            (false, false) => RpcShape::Unary,
            (false, true) => RpcShape::ServerStreaming,
            (true, false) => RpcShape::ClientStreaming,
            (true, true) => RpcShape::Bidirectional,
        };
        Ok(Self {
            request_type: type_name(method.input_type())?,
            response_type: type_name(method.output_type())?,
            shape,
        })
    }
}
