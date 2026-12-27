use chrono::Utc;
use sqlx::PgConnection;

use super::{
    EventError, EventStream, ProjectionFuture, ProjectionProgress, RecordedEvent, page_valid,
};
use crate::Store;

impl Store {
    /// Rebuilds one named stream's derived state through its existing checkpoint.
    ///
    /// The caller authorizes the tenant, projection and view reset. The two
    /// callbacks write derived state only and receive the transaction's database
    /// connection, not the messaging scope. The reset and replay commit
    /// together. Unprocessed events stay pending for ordinary projection.
    /// If the checkpoint is missing, empty, or exceeds `maximum` (1..=256),
    /// callbacks do not run. Ordinary projection pages for this name and stream
    /// serialize on the same checkpoint lock.
    pub async fn rebuild_stream_projection<R, F>(
        &self,
        projection: &str,
        stream: &EventStream,
        maximum: u32,
        reset: R,
        mut apply: F,
    ) -> Result<Option<ProjectionProgress>, EventError>
    where
        R: for<'a> FnOnce(&'a mut PgConnection) -> ProjectionFuture<'a> + Send,
        F: for<'a> FnMut(&'a RecordedEvent, &'a mut PgConnection) -> ProjectionFuture<'a> + Send,
    {
        raddle::SubscriptionName::try_new(projection)
            .map_err(|_| EventError::Invalid("invalid projection name"))?;
        page_valid(0, maximum)?;
        let mut scope = self.begin().await?;
        let result = async {
            let Some(previous) = scope.lock_projection(projection, stream).await? else {
                return Ok(None);
            };
            if previous == 0 {
                return Ok(None);
            }
            let head = scope
                .stream_revision(stream)
                .await?
                .ok_or(EventError::RevisionGap)?;
            if head < previous {
                return Err(EventError::RevisionGap);
            }
            if previous > u64::from(maximum) {
                return Err(EventError::Invalid(
                    "projection rebuild exceeds the event limit",
                ));
            }
            let events = scope.event_page(stream, 0, previous, maximum).await?;
            reset(scope.connection()).await?;
            for event in &events {
                apply(event, scope.connection()).await?;
            }
            Ok(Some(ProjectionProgress {
                previous_revision: previous,
                revision: previous,
                applied: events.len() as u32,
            }))
        }
        .await;
        match result {
            Ok(progress) => {
                scope.commit(Utc::now()).await?;
                Ok(progress)
            }
            Err(error) => {
                scope.rollback().await?;
                Err(error)
            }
        }
    }
}
