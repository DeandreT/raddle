use http::HeaderMap;
use tonic::Code;
use tracing::{Span, field};
use uuid::Uuid;

use crate::RpcContext;

pub(crate) const TRACEPARENT: &str = "traceparent";

#[derive(Clone, Copy, Debug)]
pub(crate) struct TraceContext {
    trace_id: Uuid,
    span_id: u64,
    parent_id: Option<u64>,
    flags: u8,
}

impl TraceContext {
    pub(crate) fn server(headers: &HeaderMap) -> Self {
        let mut values = headers.get_all(TRACEPARENT).iter();
        let parent = values
            .next()
            .filter(|_| values.next().is_none())
            .and_then(|value| value.to_str().ok())
            .and_then(parse_v00);
        // The high half includes the v4 marker and is therefore nonzero.
        let span_id = Uuid::new_v4().as_u64_pair().0;
        match parent {
            Some((trace_id, parent_id, flags)) => Self {
                trace_id,
                span_id,
                parent_id: Some(parent_id),
                flags,
            },
            None => Self {
                trace_id: Uuid::new_v4(),
                span_id,
                parent_id: None,
                flags: 0,
            },
        }
    }

    pub(crate) fn outbound(self) -> String {
        format!(
            "00-{}-{:016x}-{:02x}",
            self.trace_id.simple(),
            self.span_id,
            self.flags
        )
    }
}

fn parse_v00(header: &str) -> Option<(Uuid, u64, u8)> {
    if header.len() != 55
        || !header
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f' | b'-'))
    {
        return None;
    }
    let mut fields = header.split('-');
    let (Some("00"), Some(trace), Some(parent), Some(flags), None) = (
        fields.next(),
        fields.next(),
        fields.next(),
        fields.next(),
        fields.next(),
    ) else {
        return None;
    };
    if trace.len() != 32 || parent.len() != 16 || flags.len() != 2 {
        return None;
    }
    let trace_id = Uuid::parse_str(trace).ok().filter(|id| !id.is_nil())?;
    let parent_id = u64::from_str_radix(parent, 16).ok().filter(|id| *id != 0)?;
    Some((trace_id, parent_id, u8::from_str_radix(flags, 16).ok()?))
}

/// Owns the span through the response-body lifetime, without extending that
/// lifetime when a handler retains its RPC context.
pub(crate) struct Observation {
    pub(crate) span: Span,
    finished: bool,
}

impl Observation {
    pub(crate) fn start(path: &str, context: &RpcContext, trace: TraceContext) -> Self {
        let span = tracing::info_span!(
            "grpc.server",
            rpc.system = "grpc",
            rpc.method = path,
            rpc.grpc.status_code = field::Empty,
            trace_id = %trace.trace_id.simple(),
            span_id = %format_args!("{:016x}", trace.span_id),
            parent_span_id = field::Empty,
            correlation_id = field::Empty,
            tenant = field::Empty,
        );
        if let Some(parent) = trace.parent_id {
            span.record(
                "parent_span_id",
                field::display(format_args!("{parent:016x}")),
            );
        }
        if let Some(correlation) = context.correlation_id() {
            span.record("correlation_id", field::display(correlation));
        }
        Self {
            span,
            finished: false,
        }
    }

    pub(crate) fn finish(mut self, code: Code) {
        self.span
            .record("rpc.grpc.status_code", i64::from(code as i32));
        self.finished = true;
    }
}

impl Drop for Observation {
    fn drop(&mut self) {
        if !self.finished {
            self.span
                .record("rpc.grpc.status_code", i64::from(Code::Cancelled as i32));
        }
    }
}

pub(crate) fn grpc_code(headers: &HeaderMap) -> Option<Code> {
    headers
        .get("grpc-status")
        .map(|value| Code::from_bytes(value.as_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_one_well_formed_v00_header_can_supply_a_remote_parent() {
        const VALID: &str = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-03";
        let mut headers = HeaderMap::new();
        headers.insert(TRACEPARENT, http::HeaderValue::from_static(VALID));
        let child = TraceContext::server(&headers);
        assert_eq!(child.parent_id, Some(0x0123456789abcdef));
        assert_eq!(child.trace_id.simple().to_string(), &VALID[3..35]);
        assert!(child.outbound().ends_with("-03"));

        headers.append(TRACEPARENT, http::HeaderValue::from_static(VALID));
        assert!(TraceContext::server(&headers).parent_id.is_none());

        for malformed in [
            "ff-0123456789abcdef0123456789abcdef-0123456789abcdef-03",
            "00-00000000000000000000000000000000-0123456789abcdef-03",
            "00-0123456789abcdef0123456789abcdef-0000000000000000-03",
            "00-0123456789abcdef0123456789abcdeF-0123456789abcdef-03",
            "00-0123456789abcdef0123456789abcdef-0123456789abcdef-03-extra",
        ] {
            headers.insert(TRACEPARENT, http::HeaderValue::from_static(malformed));
            assert!(TraceContext::server(&headers).parent_id.is_none());
        }
    }
}
