use futures_util::io::{AsyncRead, AsyncWrite};
use tiberius::ToSql;
use uuid::Uuid;

use super::{Error, Event, Scope, Work};

/// The confirmed revision range of one native projection page.
pub struct ProjectionProgress {
    /// The previous committed checkpoint.
    pub before: u64,
    /// The new checkpoint, or the previous one when there was no work.
    pub through: u64,
    /// Number of events processed by the callback.
    pub applied: usize,
}

impl<'connection, S> Scope<'connection, S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    /// Projects a bounded page on one stream. The checkpoint, derived document
    /// writes and outgoing messages commit together. The per-stream checkpoint
    /// remains pending if the callback fails or the session is lost.
    pub async fn project_events<F>(
        &mut self,
        projection: &str,
        stream: Uuid,
        limit: u32,
        apply: F,
    ) -> Result<ProjectionProgress, Error>
    where
        F: for<'a> FnMut(Event, &'a mut Scope<'connection, S>) -> Work<'a, ()> + Send,
    {
        self.start_write();
        let result = self
            .project_events_inner(projection, stream, limit, apply)
            .await;
        self.finish_write(result)
    }

    async fn project_events_inner<F>(
        &mut self,
        projection: &str,
        stream: Uuid,
        limit: u32,
        mut apply: F,
    ) -> Result<ProjectionProgress, Error>
    where
        F: for<'a> FnMut(Event, &'a mut Scope<'connection, S>) -> Work<'a, ()> + Send,
    {
        super::destination(projection)?;
        if stream.is_nil() || !(1..=256).contains(&limit) {
            return Err(Error::Invalid("projection stream or page"));
        }
        let tenant = self.tenant.as_bytes();
        let stream_id = stream.as_bytes().as_slice();
        let checkpoints = self.table("raddle_event_checkpoints");
        let streams = self.table("raddle_event_streams");
        let params: &[&dyn ToSql] = &[&tenant, &projection.as_bytes(), &stream_id];
        self.client
            .execute(
                format!(
                    "INSERT INTO {checkpoints}(tenant,projection,stream_id,revision)
             SELECT @P1,@P2,@P3,0
             WHERE EXISTS (SELECT 1 FROM {streams} WHERE tenant=@P1 AND stream_id=@P3)
               AND NOT EXISTS (
                   SELECT 1 FROM {checkpoints} WITH (UPDLOCK,HOLDLOCK)
                   WHERE tenant=@P1 AND projection=@P2 AND stream_id=@P3);"
                ),
                params,
            )
            .await?;
        let row = self
            .one(
                format!(
                    "SELECT revision FROM {checkpoints} WITH (UPDLOCK,HOLDLOCK)
             WHERE tenant=@P1 AND projection=@P2 AND stream_id=@P3;"
                ),
                params,
            )
            .await?;
        let Some(row) = row else {
            return Ok(ProjectionProgress {
                before: 0,
                through: 0,
                applied: 0,
            });
        };
        let before = row.try_get::<i64, _>(0)?.ok_or(Error::Corrupt)?;
        let events = self.events(stream, before as u64, limit).await?;
        let through = events.last().map_or(before, |event| event.revision as i64);
        let applied = events.len();
        for event in events {
            apply(event, self).await?;
        }
        self.client.execute(format!(
            "UPDATE {checkpoints} SET revision=@P4 WHERE tenant=@P1 AND projection=@P2 AND stream_id=@P3;"
        ), &[&tenant, &projection.as_bytes(), &stream_id, &through]).await?;
        Ok(ProjectionProgress {
            before: before as u64,
            through: through as u64,
            applied,
        })
    }
}
