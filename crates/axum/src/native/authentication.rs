use axum::http::{HeaderMap, StatusCode};
use futures_util::future::BoxFuture;

use super::Problem;
use crate::Principal;

/// Safe outcomes from an application-owned native HTTP verifier.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum AuthenticationFailure {
    /// Missing or unverified credentials. Protected routes return a challenge.
    InvalidCredentials,
    /// Verification could not run. No endpoint work is admitted.
    Unavailable,
}

impl AuthenticationFailure {
    pub(crate) fn problem(self) -> Problem {
        Problem::new(match self {
            Self::InvalidCredentials => StatusCode::UNAUTHORIZED,
            Self::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
        })
    }
}

pub(crate) type Verify = dyn for<'a> Fn(&'a HeaderMap) -> BoxFuture<'a, Result<Principal, AuthenticationFailure>>
    + Send
    + Sync;
