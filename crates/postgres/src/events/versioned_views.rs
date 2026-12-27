use std::num::NonZeroU32;

use chrono::Utc;
use raddle::SubscriptionName;
use sha2::{Digest, Sha256};
use sqlx::PgConnection;

use super::{
    EventError, EventStream, ProjectionFuture, ProjectionProgress, RecordedEvent, page_valid,
};
use crate::cluster::{Cluster, Lease};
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

    /// Stable capability for this view version in its PostgreSQL namespace.
    pub fn agent_capability(&self) -> String {
        let mut digest = Sha256::new();
        digest.update(self.version.get().to_be_bytes());
        digest.update(self.name.as_str().as_bytes());
        let hash = format!("{:x}", digest.finalize());
        format!("view.{}", &hash[..58])
    }
}

/// Advances one hosted SQL view version under its assigned lease.
pub struct AssignedProjectionView {
    store: Store,
    cluster: Cluster,
    lease: Lease,
    view: ProjectionVersion,
}

impl AssignedProjectionView {
    /// Renews this view's assignment. Node heartbeats are still owned by
    /// the application that registered the member.
    pub async fn renew(&self) -> Result<(), crate::cluster::ClusterError> {
        self.cluster.renew(&self.lease).await
    }

    /// Applies a page and commits derived state and progress under the
    /// assignment fence. The callback has no framework messaging scope.
    pub async fn project_stream<F>(
        &self,
        stream: &EventStream,
        maximum: u32,
        apply: F,
    ) -> Result<Option<ProjectionProgress>, EventError>
    where
        F: for<'a> FnMut(&'a RecordedEvent, &'a mut PgConnection) -> ProjectionFuture<'a> + Send,
    {
        page_valid(0, maximum)?;
        let mut scope = self.store.begin().await?;
        scope.enforce_agent(&self.cluster, &self.lease).await?;
        scope.project_view(&self.view, stream, maximum, apply).await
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
        apply: F,
    ) -> Result<Option<ProjectionProgress>, EventError>
    where
        F: for<'a> FnMut(&'a RecordedEvent, &'a mut PgConnection) -> ProjectionFuture<'a> + Send,
    {
        page_valid(0, maximum)?;
        self.begin()
            .await?
            .project_view(view, stream, maximum, apply)
            .await
    }

    /// Binds an issued projection assignment to its exact version.
    pub fn assigned_projection_view(
        self,
        cluster: Cluster,
        lease: Lease,
        view: ProjectionVersion,
    ) -> Result<AssignedProjectionView, EventError> {
        if lease.agent() != view.agent_capability() || !cluster.is_projection_view(lease.agent()) {
            return Err(EventError::Invalid("lease does not own this view version"));
        }
        Ok(AssignedProjectionView {
            store: self,
            cluster,
            lease,
            view,
        })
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
    async fn project_view<F>(
        mut self,
        view: &ProjectionVersion,
        stream: &EventStream,
        maximum: u32,
        mut apply: F,
    ) -> Result<Option<ProjectionProgress>, EventError>
    where
        F: for<'a> FnMut(&'a RecordedEvent, &'a mut PgConnection) -> ProjectionFuture<'a> + Send,
    {
        let Some(previous) = self.lock_view(view, stream).await? else {
            return Ok(None);
        };
        let head = self
            .stream_revision(stream)
            .await?
            .ok_or(EventError::RevisionGap)?;
        if previous > head {
            return Err(EventError::RevisionGap);
        }
        let events = self.event_page(stream, previous, head, maximum).await?;
        for event in &events {
            apply(event, self.connection()).await?;
        }
        let revision = events.last().map_or(previous, |event| event.revision);
        self.set_view_revision(view, stream, revision).await?;
        self.commit(Utc::now()).await?;
        Ok(Some(ProjectionProgress {
            previous_revision: previous,
            revision,
            applied: events.len() as u32,
        }))
    }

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
