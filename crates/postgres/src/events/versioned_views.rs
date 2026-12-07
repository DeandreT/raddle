use std::num::NonZeroU32;

use chrono::Utc;
use raddle::SubscriptionName;
use sqlx::PgConnection;

use super::{
    EventError, EventStream, ProjectionFuture, ProjectionProgress, RecordedEvent, page_valid,
};
use crate::{Scope, Store};

/// Identity of one view model and its deployed version. Its checkpoint is
/// deliberately separate from checkpoints for messaging subscriptions.
#[derive(Clone, Debug)]
pub struct ProjectionVersion {
    name: SubscriptionName,
    version: NonZeroU32,
}

impl ProjectionVersion {
    /// Validates the stable projection name and binds its positive version.
    pub fn new(name: &str, version: NonZeroU32) -> Result<Self, EventError> {
        let name = SubscriptionName::try_new(name)
            .map_err(|_| EventError::Invalid("invalid projection name"))?;
        Ok(Self { name, version })
    }
}

impl Store {
    /// Advances one versioned view on one stream. The callback can write
    /// derived SQL state in the same transaction; it does not receive a
    /// messaging scope. A failed callback leaves the checkpoint pending.
    pub async fn project_view<F>(
        &self,
        view: &ProjectionVersion,
        stream: &EventStream,
        maximum: u32,
        mut apply: F,
    ) -> Result<Option<ProjectionProgress>, EventError>
    where
        F: for<'a> FnMut(&'a RecordedEvent, &'a mut PgConnection) -> ProjectionFuture<'a> + Send,
    {
        page_valid(0, maximum)?;
        let mut scope = self.begin().await?;
        let Some(previous) = scope.lock_view(view, stream).await? else {
            return Ok(None);
        };
        let head = scope
            .stream_revision(stream)
            .await?
            .ok_or(EventError::RevisionGap)?;
        if previous > head {
            return Err(EventError::RevisionGap);
        }
        let events = scope.event_page(stream, previous, head, maximum).await?;
        for event in &events {
            apply(event, scope.connection()).await?;
        }
        let revision = events.last().map_or(previous, |event| event.revision);
        scope.set_view_revision(view, stream, revision).await?;
        scope.commit(Utc::now()).await?;
        Ok(Some(ProjectionProgress {
            previous_revision: previous,
            revision,
            applied: events.len() as u32,
        }))
    }

    /// Rebuilds the view to an earlier revision, or all the way to empty at
    /// zero, in one transaction. Later events are processed on subsequent
    /// view polls. Message subscriptions and outbox state are unaffected by
    /// this rewind. The authorized callbacks must write only derived state.
    pub async fn rewind_view<R, F>(
        &self,
        view: &ProjectionVersion,
        stream: &EventStream,
        revision: u64,
        maximum: u32,
        reset: R,
        mut apply: F,
    ) -> Result<Option<ProjectionProgress>, EventError>
    where
        R: for<'a> FnOnce(&'a mut PgConnection) -> ProjectionFuture<'a> + Send,
        F: for<'a> FnMut(&'a RecordedEvent, &'a mut PgConnection) -> ProjectionFuture<'a> + Send,
    {
        page_valid(0, maximum)?;
        if revision > u64::from(maximum) {
            return Err(EventError::Invalid("view rebuild exceeds the event limit"));
        }
        let mut scope = self.begin().await?;
        let Some(previous) = scope.lock_view(view, stream).await? else {
            return Ok(None);
        };
        if revision > previous {
            return Err(EventError::Invalid(
                "cannot rewind a view past its checkpoint",
            ));
        }
        let events = scope.event_page(stream, 0, revision, maximum).await?;
        reset(scope.connection()).await?;
        for event in &events {
            apply(event, scope.connection()).await?;
        }
        scope.set_view_revision(view, stream, revision).await?;
        scope.commit(Utc::now()).await?;
        Ok(Some(ProjectionProgress {
            previous_revision: previous,
            revision,
            applied: events.len() as u32,
        }))
    }
}

impl Scope<'_> {
    async fn lock_view(
        &mut self,
        view: &ProjectionVersion,
        stream: &EventStream,
    ) -> Result<Option<u64>, EventError> {
        if self.stream_revision(stream).await?.is_none() {
            return Ok(None);
        }
        sqlx::query(
            "INSERT INTO raddle_event_view_checkpoints (projection, version, tenant, stream_id)
             VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING",
        )
        .bind(view.name.as_str())
        .bind(i64::from(view.version.get()))
        .bind(&stream.tenant)
        .bind(stream.id)
        .execute(self.connection())
        .await?;
        let previous: i64 = sqlx::query_scalar(
            "UPDATE raddle_event_view_checkpoints SET revision=revision
             WHERE projection=$1 AND version=$2 AND tenant=$3 AND stream_id=$4 RETURNING revision",
        )
        .bind(view.name.as_str())
        .bind(i64::from(view.version.get()))
        .bind(&stream.tenant)
        .bind(stream.id)
        .fetch_one(self.connection())
        .await?;
        Ok(Some(previous as u64))
    }

    async fn set_view_revision(
        &mut self,
        view: &ProjectionVersion,
        stream: &EventStream,
        revision: u64,
    ) -> Result<(), EventError> {
        let changed = sqlx::query(
            "UPDATE raddle_event_view_checkpoints SET revision=$5
             WHERE projection=$1 AND version=$2 AND tenant=$3 AND stream_id=$4",
        )
        .bind(view.name.as_str())
        .bind(i64::from(view.version.get()))
        .bind(&stream.tenant)
        .bind(stream.id)
        .bind(revision as i64)
        .execute(self.connection())
        .await?;
        if changed.rows_affected() != 1 {
            return Err(EventError::RevisionGap);
        }
        Ok(())
    }
}
