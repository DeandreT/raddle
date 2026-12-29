use axum::http::StatusCode;
use raddle_postgres::events::{Aggregate, EventStream};
use uuid::Uuid;

use super::{EndpointContext, Parameters, Problem};

/// A PostgreSQL aggregate identity bound exclusively from a UUID route capture.
/// Bind in `Endpoint::bind`, then resolve the stream in the authorized handler.
/// This does not open a transaction or authorize access to a particular object.
#[derive(Clone, Copy, Debug)]
pub struct AggregateRoute(Uuid);

impl AggregateRoute {
    /// Prefer `<typeName>Id` (for example, `cartId` for `"cart"`), then
    /// `id` only when the preferred capture is absent. The caller supplies
    /// the case-sensitive route stem, independent of the Rust type name.
    pub fn for_type(parameters: &Parameters, type_name: &str) -> Result<Self, Problem> {
        let preferred = format!("{type_name}Id");
        if parameters.path.contains_key(&preferred) {
            Self::bind(parameters, &preferred)
        } else {
            Self::bind(parameters, "id")
        }
    }

    /// Use the route's parse policy. Absent or nil IDs return 404; body and
    /// query values never supply a fallback.
    pub fn bind(parameters: &Parameters, capture: &str) -> Result<Self, Problem> {
        parameters
            .path::<Uuid>(capture)?
            .filter(|id| !id.is_nil())
            .map(Self)
            .ok_or_else(|| Problem::new(StatusCode::NOT_FOUND))
    }

    /// Bind the aggregate contract and epoch to the authenticated principal's
    /// tenant. Refuse unscoped or delegated requests instead of silently using
    /// the principal's home tenant when a different tenant was selected.
    pub fn stream<A: Aggregate>(self, context: &EndpointContext) -> Result<EventStream, Problem> {
        let principal = context
            .principal()
            .ok_or_else(|| Problem::new(StatusCode::UNAUTHORIZED))?;
        if context.tenant() != Some(principal.tenant()) {
            return Err(Problem::new(StatusCode::FORBIDDEN));
        }
        EventStream::for_aggregate::<A>(principal.tenant(), self.0).map_err(|_| Problem::internal())
    }
}
