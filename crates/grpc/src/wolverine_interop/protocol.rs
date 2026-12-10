//! Generated protobuf modules and normalized wire descriptor comparison helpers for G1 and G2.

use prost::Message;
use prost_types::{FileDescriptorProto, FileDescriptorSet};
use serde::{Deserialize, Serialize};

use super::GrpcInteropError;

/// Generated `wolverine_grpc.WolverineTransport` client and server types (`wolverine.proto`).
#[allow(
    missing_docs,
    rustdoc::invalid_html_tags,
    clippy::unwrap_used,
    clippy::expect_used
)]
pub mod wolverine_grpc {
    tonic::include_proto!("wolverine_grpc");
}

/// Generated `examples.v1.Telemetry` application gRPC types (`telemetry.proto`).
#[allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]
pub mod telemetry_v1 {
    tonic::include_proto!("examples.v1");
}

/// Compiled `FileDescriptorSet` bytes for `wolverine_grpc.WolverineTransport` (`G1`).
pub const WOLVERINE_GRPC_DESCRIPTOR_SET: &[u8] =
    tonic::include_file_descriptor_set!("wolverine_grpc_descriptor");

/// Compiled `FileDescriptorSet` bytes containing `examples.v1.Telemetry` (`G2`).
pub const RADDLE_GRPC_DESCRIPTOR_SET: &[u8] =
    tonic::include_file_descriptor_set!("raddle_grpc_descriptor");

/// Normalized protobuf RPC method shape independent of file paths and language options.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NormalizedMethodDescriptor {
    /// Method name (e.g., `"Call"`, `"Lookup"`).
    pub name: String,
    /// Fully qualified input message type name.
    pub input_type: String,
    /// Fully qualified output message type name.
    pub output_type: String,
    /// Whether the request side is streaming.
    pub client_streaming: bool,
    /// Whether the response side is streaming.
    pub server_streaming: bool,
}

/// Normalized protobuf service declaration.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NormalizedServiceDescriptor {
    /// Service name (e.g., `"WolverineTransport"`, `"Telemetry"`).
    pub name: String,
    /// Ordered RPC methods.
    pub methods: Vec<NormalizedMethodDescriptor>,
}

/// Normalized protobuf message field declaration.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NormalizedFieldDescriptor {
    /// Field name.
    pub name: String,
    /// Wire field number.
    pub number: i32,
    /// Field label enum discriminant (`1=optional`, `2=required`, `3=repeated`).
    pub label: i32,
    /// Field wire type enum discriminant (`prost_types::field_descriptor_proto::Type`).
    pub field_type: i32,
    /// Referenced message/enum type name if applicable.
    pub type_name: Option<String>,
}

/// Normalized protobuf message declaration.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NormalizedMessageDescriptor {
    /// Message name.
    pub name: String,
    /// Ordered field declarations.
    pub fields: Vec<NormalizedFieldDescriptor>,
}

/// Normalized `FileDescriptorProto` projection stripping volatile file paths, source info, and
/// language-specific options (such as `csharp_namespace`) for cross-generator wire comparison.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct NormalizedFileDescriptor {
    /// Protobuf package name (e.g., `"wolverine_grpc"`, `"examples.v1"`).
    pub package: String,
    /// Declared services and RPC methods.
    pub services: Vec<NormalizedServiceDescriptor>,
    /// Declared messages and numbered fields.
    pub messages: Vec<NormalizedMessageDescriptor>,
}

/// Extracts and normalizes the [`FileDescriptorProto`] for `package` from either a compiled
/// `FileDescriptorSet` or a single `FileDescriptorProto` (such as `.NET`
/// `FileDescriptor.SerializedData`).
pub fn extract_normalized_descriptor(
    bytes: &[u8],
    package: &str,
) -> Result<NormalizedFileDescriptor, GrpcInteropError> {
    if let Ok(set) = FileDescriptorSet::decode(bytes)
        && let Some(file) = set
            .file
            .into_iter()
            .find(|file| file.package.as_deref() == Some(package))
    {
        return Ok(normalize_file_descriptor(&file));
    }

    let single =
        FileDescriptorProto::decode(bytes).map_err(|_| GrpcInteropError::DescriptorMismatch)?;
    if single.package.as_deref() != Some(package) {
        return Err(GrpcInteropError::DescriptorMismatch);
    }
    Ok(normalize_file_descriptor(&single))
}

/// Compares Rust's compiled descriptor bytes against a foreign `.NET` descriptor blob for
/// `package`, normalizing away only file paths, source info, and language-specific options.
pub fn compare_normalized_descriptors(
    rust_bytes: &[u8],
    foreign_bytes: &[u8],
    package: &str,
) -> Result<NormalizedFileDescriptor, GrpcInteropError> {
    let rust = extract_normalized_descriptor(rust_bytes, package)?;
    let foreign = extract_normalized_descriptor(foreign_bytes, package)?;
    if rust != foreign {
        return Err(GrpcInteropError::DescriptorMismatch);
    }
    Ok(rust)
}

/// Extracts the raw encoded `FileDescriptorProto` bytes for `package` from a `FileDescriptorSet`.
pub fn extract_raw_file_descriptor_bytes(
    set_bytes: &[u8],
    package: &str,
) -> Result<Vec<u8>, GrpcInteropError> {
    let set =
        FileDescriptorSet::decode(set_bytes).map_err(|_| GrpcInteropError::DescriptorMismatch)?;
    let file = set
        .file
        .into_iter()
        .find(|file| file.package.as_deref() == Some(package))
        .ok_or(GrpcInteropError::DescriptorMismatch)?;
    Ok(file.encode_to_vec())
}

/// Minimal RFC 4648 standard base64 encoder for exporting descriptor bytes without adding crates.
#[must_use]
pub fn encode_base64(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = chunk.get(1).copied().map_or(0u32, u32::from);
        let b2 = chunk.get(2).copied().map_or(0u32, u32::from);
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((triple >> 6) & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(triple & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

fn normalize_file_descriptor(file: &FileDescriptorProto) -> NormalizedFileDescriptor {
    let services = file
        .service
        .iter()
        .map(|svc| NormalizedServiceDescriptor {
            name: svc.name.clone().unwrap_or_default(),
            methods: svc
                .method
                .iter()
                .map(|m| NormalizedMethodDescriptor {
                    name: m.name.clone().unwrap_or_default(),
                    input_type: m.input_type.clone().unwrap_or_default(),
                    output_type: m.output_type.clone().unwrap_or_default(),
                    client_streaming: m.client_streaming.unwrap_or(false),
                    server_streaming: m.server_streaming.unwrap_or(false),
                })
                .collect(),
        })
        .collect();

    let messages = file
        .message_type
        .iter()
        .map(|msg| NormalizedMessageDescriptor {
            name: msg.name.clone().unwrap_or_default(),
            fields: msg
                .field
                .iter()
                .map(|f| NormalizedFieldDescriptor {
                    name: f.name.clone().unwrap_or_default(),
                    number: f.number.unwrap_or(0),
                    label: f.label.unwrap_or(0),
                    field_type: f.r#type.unwrap_or(0),
                    type_name: f.type_name.clone().filter(|s| !s.is_empty()),
                })
                .collect(),
        })
        .collect();

    NormalizedFileDescriptor {
        package: file.package.clone().unwrap_or_default(),
        services,
        messages,
    }
}
