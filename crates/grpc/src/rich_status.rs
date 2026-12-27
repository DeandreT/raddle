use std::any::TypeId;
use std::collections::HashMap;
use std::error::Error;

use bytes::Bytes;
use prost::Message;
use prost_types::Any;
use raddle::ExecutionError;
use tonic::{Code, Status};

use crate::error::runtime_status;
use crate::{Principal, RpcContext};

const MAX_DETAIL_BYTES: usize = 4096;
const MAX_DETAILS: usize = 16;
const MAX_MESSAGE: usize = 256;

/// Minimal Prost models for the standard `google.rpc` rich-status wire format.
pub mod google_rpc {
    /// The payload of `grpc-status-details-bin`; the code matches `grpc-status`.
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Status {
        /// Canonical numeric gRPC code.
        #[prost(int32, tag = "1")]
        pub code: i32,
        /// Public message, identical to the outer gRPC status message.
        #[prost(string, tag = "2")]
        pub message: String,
        /// Typed public details.
        #[prost(message, repeated, tag = "3")]
        pub details: Vec<prost_types::Any>,
    }

    /// Standard `google.rpc.BadRequest` validation detail.
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct BadRequest {
        /// One entry per invalid field.
        #[prost(message, repeated, tag = "1")]
        pub field_violations: Vec<FieldViolation>,
    }

    /// One `google.rpc.BadRequest.FieldViolation`.
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct FieldViolation {
        /// The protobuf field path, without any submitted value.
        #[prost(string, tag = "1")]
        pub field: String,
        /// A public validation explanation that never includes submitted values.
        #[prost(string, tag = "2")]
        pub description: String,
    }

    /// Minimal standard `google.rpc.ErrorInfo` with an opaque reason and domain.
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ErrorInfo {
        /// Stable machine-readable reason, without error or type text.
        #[prost(string, tag = "1")]
        pub reason: String,
        /// Registered diagnostic domain.
        #[prost(string, tag = "2")]
        pub domain: String,
    }
}

/// An explicitly public protobuf status detail. Construction bounds the encoded
/// value before allocating bytes. Never use private errors or submitted values.
pub struct RichDetail(Any);

impl RichDetail {
    /// Packs a message by its fully-qualified protobuf name.
    pub fn pack(name: &'static str, message: &impl Message) -> Option<Self> {
        if name.len() > 192
            || !name.contains('.')
            || !name.split('.').all(crate::typed::identifier)
            || message.encoded_len() > MAX_DETAIL_BYTES
        {
            return None;
        }
        Some(Self(Any {
            type_url: format!("type.googleapis.com/{name}"),
            value: message.encode_to_vec(),
        }))
    }

    /// Packs a standard field-validation detail, without submitted values.
    pub fn bad_request(detail: &google_rpc::BadRequest) -> Option<Self> {
        Self::pack("google.rpc.BadRequest", detail)
    }

    /// Packs a standard opaque diagnostic reason and domain.
    pub fn error_info(detail: &google_rpc::ErrorInfo) -> Option<Self> {
        Self::pack("google.rpc.ErrorInfo", detail)
    }
}

/// A sanitized application failure. A fixed public message avoids automatically
/// deriving outward diagnostics from a domain error.
pub struct Rejection {
    code: Code,
    public_message: &'static str,
    details: Vec<Any>,
}

impl Rejection {
    /// Forms a rejection. `Ok` and invalid public text become a fixed `Internal`.
    pub fn new(code: Code, public_message: &'static str) -> Self {
        let (code, public_message) = if code != Code::Ok
            && !public_message.is_empty()
            && public_message.len() <= MAX_MESSAGE
            && !public_message.chars().any(char::is_control)
        {
            (code, public_message)
        } else {
            (Code::Internal, "internal execution failure")
        };
        Self {
            code,
            public_message,
            details: Vec::new(),
        }
    }

    /// Adds public details. An oversized group is omitted in full; the primary
    /// code/message still reach the caller without a partial violation list.
    pub fn with_details(mut self, details: impl IntoIterator<Item = RichDetail>) -> Self {
        let details = details
            .into_iter()
            .take(MAX_DETAILS + 1)
            .map(|detail| detail.0);
        self.details = details.collect();
        self
    }

    /// Produces the ordinary status or its bounded `google.rpc.Status` equivalent.
    pub fn into_status(self) -> Status {
        if !self.details.is_empty() && self.details.len() <= MAX_DETAILS {
            let rich = google_rpc::Status {
                code: self.code as i32,
                message: self.public_message.into(),
                details: self.details,
            };
            if rich.encoded_len() <= MAX_DETAIL_BYTES {
                return Status::with_details(
                    self.code,
                    self.public_message,
                    Bytes::from(rich.encode_to_vec()),
                );
            }
        }
        Status::new(self.code, self.public_message)
    }
}

type RichProvider =
    Box<dyn Fn(&(dyn Error + 'static), &Principal, &RpcContext) -> Option<Rejection> + Send + Sync>;

/// Typed protobuf-first error policy. Rich providers run in insertion order;
/// first match wins, then optional opaque diagnostics, then the exact-type
/// plain table, then the adapter's fixed default.
#[derive(Default)]
pub struct ErrorPolicy {
    providers: Vec<RichProvider>,
    plain: HashMap<TypeId, (Code, &'static str)>,
    opaque_error_info: bool,
}

impl ErrorPolicy {
    /// Registers a provider for one concrete domain error, with request-scoped
    /// verified identity and deadline. `None` defers to the next provider.
    pub fn provide<E: Error + 'static>(
        &mut self,
        provider: impl Fn(&E, &Principal, &RpcContext) -> Option<Rejection> + Send + Sync + 'static,
    ) -> &mut Self {
        self.providers
            .push(Box::new(move |error, principal, context| {
                error
                    .downcast_ref::<E>()
                    .and_then(|error| provider(error, principal, context))
            }));
        self
    }

    /// Maps a domain error by its exact Rust type. A later registration for the
    /// same type replaces the earlier plain mapping.
    pub fn map<E: Error + 'static>(&mut self, code: Code, message: &'static str) -> &mut Self {
        self.plain.insert(TypeId::of::<E>(), (code, message));
        self
    }

    /// Opts in to a final rich provider returning only an opaque `ErrorInfo`;
    /// no error string, payload, Rust type name or backtrace is included.
    pub fn enable_opaque_error_info(&mut self) -> &mut Self {
        self.opaque_error_info = true;
        self
    }

    pub(crate) fn execution<E: Error + 'static>(
        &self,
        error: ExecutionError<E>,
        principal: &Principal,
        context: &RpcContext,
    ) -> Status {
        match error {
            ExecutionError::Handler(error) => self.domain(&error, principal, context),
            error => runtime_status(error),
        }
    }

    pub(crate) fn domain<E: Error + 'static>(
        &self,
        error: &E,
        principal: &Principal,
        context: &RpcContext,
    ) -> Status {
        for provider in &self.providers {
            if let Some(rejection) = provider(error, principal, context) {
                return rejection.into_status();
            }
        }
        if self.opaque_error_info {
            let detail = RichDetail::error_info(&google_rpc::ErrorInfo {
                reason: "HANDLER_FAILURE".into(),
                domain: "raddle.grpc".into(),
            });
            return Rejection::new(Code::Internal, "internal execution failure")
                .with_details(detail)
                .into_status();
        }
        self.plain.get(&TypeId::of::<E>()).map_or_else(
            || Status::failed_precondition("request rejected"),
            |&(code, message)| Rejection::new(code, message).into_status(),
        )
    }
}
