use std::time::Duration;

use chrono::{DateTime, Utc};

use super::{RateLimitError, RateLimitStore};

impl RateLimitStore {
    /// Samples the configured database clock for selecting an absolute UTC
    /// bucket. Pool acquisition and the SQL round trip share a two-second
    /// timeout. A failure supplies no clock reading or permit.
    pub async fn now(&self) -> Result<DateTime<Utc>, RateLimitError> {
        tokio::time::timeout(
            Duration::from_secs(2),
            sqlx::query_scalar("SELECT clock_timestamp()").fetch_one(&self.pool),
        )
        .await
        .map_err(|_| RateLimitError::Timeout)?
        .map_err(RateLimitError::from)
    }
}
