//! Tenant selection is routing input. Only the separate application membership
//! check can authorize it for the verified principal.

use std::fmt;
use std::sync::Arc;

use axum::http::{HeaderName, StatusCode, Uri, header, uri::Authority};
use futures_util::future::BoxFuture;

use crate::Principal;

use super::{Parameters, Problem};

/// How one mounted native endpoint obtains its effective tenant.
#[derive(Clone, Debug, Default)]
#[non_exhaustive]
pub enum Tenancy {
    /// Retains existing behavior: use the verified principal's tenant.
    #[default]
    Principal,
    /// Selection must find a tenant and membership must permit it.
    Required(TenantResolution),
    /// A tenant may be absent; if selected, it still requires membership.
    Optional(TenantResolution),
    /// Ignore all selectors and expose no effective tenant.
    Disabled,
}

impl Tenancy {
    pub(crate) async fn select(
        &self,
        request: TenantRequest<'_>,
    ) -> Result<Option<String>, Problem> {
        match self {
            Self::Principal => Ok(request
                .principal
                .map(|principal| principal.tenant().to_owned())),
            Self::Disabled => Ok(None),
            Self::Required(resolution) | Self::Optional(resolution) => {
                let resolved = resolution.resolve(request).await?;
                if matches!(self, Self::Required(_)) && resolved.is_none() {
                    return Err(missing());
                }
                Ok(resolved)
            }
        }
    }
}

pub(super) fn missing() -> Problem {
    Problem::new(StatusCode::BAD_REQUEST).detail("Tenant selection is required")
}

/// Immutable request metadata available to an application detector.
#[derive(Clone, Copy)]
pub struct TenantRequest<'a> {
    /// Captured path/query/header values from the matched route.
    pub parameters: &'a Parameters,
    /// The original request URI.
    pub uri: &'a Uri,
    /// The authenticated identity, if available. A detector cannot replace it.
    pub principal: Option<&'a Principal>,
}

/// Safe result of an application membership check.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum TenantAccess {
    /// The verified caller has membership in this selected tenant.
    Allowed,
    /// The application chose to distinguish an unknown tenant.
    Unknown,
    /// The caller is not permitted to use this tenant.
    Denied,
    /// Tenant lookup or authorization is temporarily unavailable.
    Unavailable,
}

type Detector = dyn for<'a> Fn(TenantRequest<'a>) -> BoxFuture<'a, Result<Option<String>, Problem>>
    + Send
    + Sync;
type Authorize =
    dyn for<'a> Fn(&'a Principal, &'a str) -> BoxFuture<'a, TenantAccess> + Send + Sync;

/// One ordered source of a candidate tenant. A malformed value stops
/// selection instead of giving a lower-priority hint control.
#[derive(Clone)]
pub struct TenantSource(Source);

#[derive(Clone)]
enum Source {
    Route(String),
    Query(String),
    Header(HeaderName),
    Subdomain(String),
    Principal,
    Fallback(String),
    Custom(Arc<Detector>),
}

impl TenantSource {
    /// Uses a matched route capture.
    pub fn route(name: impl Into<String>) -> Self {
        Self(Source::Route(name.into()))
    }

    /// Uses one query value. Repeated values are rejected.
    pub fn query(name: impl Into<String>) -> Self {
        Self(Source::Query(name.into()))
    }

    /// Uses one header value. Repeated or non-text values are rejected.
    pub fn header(name: HeaderName) -> Self {
        Self(Source::Header(name))
    }

    /// Uses a single label before an exact configured DNS suffix. Forwarding
    /// headers are ignored. The chosen value still requires membership.
    pub fn subdomain(suffix: &str) -> Result<Self, Problem> {
        if !suffix.split('.').all(valid_dns_label) {
            return Err(Problem::invalid("tenant domain"));
        }
        Ok(Self(Source::Subdomain(suffix.to_ascii_lowercase())))
    }

    /// Uses the authenticator's verified tenant value as a candidate.
    pub fn verified_principal() -> Self {
        Self(Source::Principal)
    }

    /// An explicit application fallback; it still requires membership.
    pub fn fallback(tenant: impl Into<String>) -> Self {
        Self(Source::Fallback(tenant.into()))
    }

    /// Asynchronous application detection, executed inside endpoint admission
    /// before reading the body. `None` continues to the next source.
    pub fn custom(
        detect: impl for<'a> Fn(TenantRequest<'a>) -> BoxFuture<'a, Result<Option<String>, Problem>>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        Self(Source::Custom(Arc::new(detect)))
    }

    async fn candidate(&self, request: TenantRequest<'_>) -> Result<Option<String>, Problem> {
        match &self.0 {
            Source::Route(name) => Ok(request.parameters.path.get(name).cloned()),
            Source::Query(name) => match request.parameters.query.get(name).map(Vec::as_slice) {
                Some([value]) => Ok(Some(value.clone())),
                None => Ok(None),
                Some(_) => Err(Problem::invalid("tenant")),
            },
            Source::Header(name) => Ok(one_header(request.parameters, name)?.map(str::to_owned)),
            Source::Subdomain(suffix) => {
                let authority = match request.uri.authority() {
                    Some(authority) => Some(authority.clone()),
                    None => one_header(request.parameters, &header::HOST)?
                        .map(str::parse::<Authority>)
                        .transpose()
                        .map_err(|_| Problem::invalid("host"))?,
                };
                let host = authority
                    .as_ref()
                    .map(|authority| authority.host().to_ascii_lowercase());
                let label = host
                    .as_deref()
                    .and_then(|host| host.strip_suffix(suffix.as_str()))
                    .and_then(|prefix| prefix.strip_suffix('.'))
                    .filter(|label| valid_dns_label(label));
                Ok(label.map(str::to_owned))
            }
            Source::Principal => Ok(request
                .principal
                .map(|principal| principal.tenant().to_owned())),
            Source::Fallback(tenant) => Ok(Some(tenant.clone())),
            Source::Custom(detect) => detect(request).await,
        }
    }
}

fn one_header<'a>(
    parameters: &'a Parameters,
    name: &HeaderName,
) -> Result<Option<&'a str>, Problem> {
    let all = parameters.headers().get_all(name);
    let mut values = all.iter();
    let first = values
        .next()
        .map(|value| value.to_str())
        .transpose()
        .map_err(|_| Problem::invalid("tenant"))?;
    if values.next().is_some() {
        return Err(Problem::invalid("tenant"));
    }
    Ok(first)
}

fn valid_dns_label(value: &str) -> bool {
    (1..=63).contains(&value.len())
        && !value.starts_with('-')
        && !value.ends_with('-')
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
}

/// Frozen selection order and a separate, mandatory membership callback.
#[derive(Clone)]
pub struct TenantResolution {
    sources: Arc<[TenantSource]>,
    authorize: Arc<Authorize>,
}

impl fmt::Debug for TenantResolution {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenantResolution")
            .field("sources", &self.sources.len())
            .finish_non_exhaustive()
    }
}

impl TenantResolution {
    /// Evaluates the first present candidate, then checks membership exactly
    /// once. Neither absent credentials nor a denied/unknown candidate can
    /// fall through to a different tenant. Returns 404 for explicit `Unknown`.
    pub fn new(
        sources: impl IntoIterator<Item = TenantSource>,
        authorize: impl for<'a> Fn(&'a Principal, &'a str) -> BoxFuture<'a, TenantAccess>
        + Send
        + Sync
        + 'static,
    ) -> Result<Self, Problem> {
        let sources: Vec<_> = sources.into_iter().take(17).collect();
        if sources.is_empty() || sources.len() > 16 {
            return Err(Problem::invalid("tenant sources"));
        }
        Ok(Self {
            sources: sources.into(),
            authorize: Arc::new(authorize),
        })
    }

    async fn resolve(&self, request: TenantRequest<'_>) -> Result<Option<String>, Problem> {
        for source in self.sources.iter() {
            let Some(tenant) = source.candidate(request).await? else {
                continue;
            };
            if tenant.trim().is_empty()
                || tenant.len() > 128
                || tenant.chars().any(char::is_control)
            {
                return Err(Problem::invalid("tenant"));
            }
            let principal = request
                .principal
                .ok_or_else(|| Problem::new(StatusCode::UNAUTHORIZED))?;
            return match (self.authorize)(principal, &tenant).await {
                TenantAccess::Allowed => Ok(Some(tenant)),
                TenantAccess::Unknown => {
                    Err(Problem::new(StatusCode::NOT_FOUND).detail("Tenant is unknown"))
                }
                TenantAccess::Denied => Err(Problem::new(StatusCode::FORBIDDEN)),
                TenantAccess::Unavailable => Err(Problem::new(StatusCode::SERVICE_UNAVAILABLE)),
            };
        }
        Ok(None)
    }
}
