//! Publishes an offline inspection report to an explicitly selected monitor.

use std::time::Duration;

use reqwest::{Client, Url, redirect};

use super::runtime::SliceReport;

/// Why the monitor did not accept a native model report.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PublishError {
    /// The monitor URL must be absolute HTTP(S) without credentials or a fragment.
    #[error("invalid event model monitor URL")]
    InvalidUrl,
    /// A zero timeout cannot send a report.
    #[error("event model monitor timeout must be positive")]
    InvalidTimeout,
    /// No response arrived within the supplied time limit.
    #[error("event model monitor request timed out")]
    TimedOut,
    /// The HTTP client could not send the report.
    #[error("could not send the event model report")]
    Transport,
    /// The monitor returned a non-success status. The response body is ignored.
    #[error("event model monitor returned HTTP {0}")]
    Rejected(u16),
}

/// Sends the same native JSON that offline serialization of `report` produces.
/// Only the supplied HTTP(S) URL is used: redirects are treated as rejections.
/// This does not start the application or call any registered handler.
pub async fn publish(
    url: &str,
    report: &[SliceReport<'_>],
    timeout: Duration,
) -> Result<(), PublishError> {
    if timeout.is_zero() {
        return Err(PublishError::InvalidTimeout);
    }
    let url = Url::parse(url).map_err(|_| PublishError::InvalidUrl)?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(PublishError::InvalidUrl);
    }
    let client = Client::builder()
        .redirect(redirect::Policy::none())
        .timeout(timeout)
        .build()
        .map_err(|_| PublishError::Transport)?;
    let response = client.put(url).json(report).send().await.map_err(|error| {
        if error.is_timeout() {
            PublishError::TimedOut
        } else {
            PublishError::Transport
        }
    })?;
    let status = response.status();
    if status.is_success() {
        Ok(())
    } else {
        Err(PublishError::Rejected(status.as_u16()))
    }
}
