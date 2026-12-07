use http::{HeaderMap, HeaderName};
use tonic::Status;

use crate::principal::identity;
use crate::{ConfigurationError, Principal};

/// How a configured tenant selector handles absent metadata.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MissingTenant {
    /// Preserve the credential verifier's default tenant.
    UseVerifiedDefault,
    /// Refuse the call with `InvalidArgument` before dispatch.
    Reject,
}

/// Opt-in tenant selection for one mounted typed service.
///
/// An initial metadata field may select among the tenants already granted by
/// the bearer verifier. It never grants membership or transfers permissions.
#[derive(Clone, Debug)]
pub struct TenantSelection {
    header: HeaderName,
    missing: MissingTenant,
}

impl TenantSelection {
    /// Selects the exact tenant from one ASCII application metadata field.
    /// The configured header name is case-insensitive.
    pub fn metadata(header: &str, missing: MissingTenant) -> Result<Self, ConfigurationError> {
        if header.len() > 64 {
            return Err(ConfigurationError::InvalidPrincipal);
        }
        let header = HeaderName::from_bytes(header.as_bytes())
            .map_err(|_| ConfigurationError::InvalidPrincipal)?;
        let name = header.as_str();
        if name.ends_with("-bin")
            || name.starts_with("grpc-")
            || matches!(
                name,
                "authorization"
                    | "content-type"
                    | "content-length"
                    | "host"
                    | "te"
                    | "user-agent"
                    | "correlation-id"
                    | "message-id"
                    | "parent-id"
                    | "conversation-id"
                    | "traceparent"
                    | "tracestate"
            )
        {
            return Err(ConfigurationError::InvalidPrincipal);
        }
        Ok(Self { header, missing })
    }

    #[allow(clippy::result_large_err)]
    pub(crate) fn select(
        &self,
        principal: Principal,
        headers: &HeaderMap,
    ) -> Result<Principal, Status> {
        let all = headers.get_all(&self.header);
        let mut values = all.iter();
        let requested = match values.next() {
            None if self.missing == MissingTenant::Reject => {
                return Err(Status::invalid_argument("tenant selection required"));
            }
            None => None,
            Some(value) if values.next().is_none() => Some(
                value
                    .to_str()
                    .ok()
                    // A proxy can combine duplicate fields into one comma-delimited value.
                    .filter(|tenant| identity(tenant) && !tenant.contains(','))
                    .ok_or_else(|| Status::invalid_argument("invalid tenant selection"))?,
            ),
            Some(_) => return Err(Status::invalid_argument("ambiguous tenant selection")),
        };
        principal
            .select_tenant(requested)
            .ok_or_else(|| Status::permission_denied("tenant selection not granted"))
    }
}
