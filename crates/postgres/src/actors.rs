//! Durable single-slot actors. The slot owns placement, each identity owns its FIFO.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use futures_util::{StreamExt, stream::FuturesUnordered};
use raddle::grouping::{Dispatch, GroupId};
use raddle::wire::Envelope;
use serde::{Serialize, de::DeserializeOwned};
use sqlx::{Postgres, Row, pool::PoolConnection};
use tokio::sync::watch;
use uuid::Uuid;

use crate::{Error, HandlerFailure, HandlerFuture, Scope, Store};

/// An authenticated tenant and stable id within one registered alias.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct ActorId {
    tenant: String,
    id: Uuid,
}

impl ActorId {
    /// Use only a tenant established by the caller's authentication boundary.
    pub fn new(tenant: &str, id: Uuid) -> Result<Self, Error> {
        if id.is_nil() || tenant.is_empty() || tenant.len() > 128 {
            return Err(Error::Invalid("invalid actor identity"));
        }
        Ok(Self {
            tenant: tenant.to_owned(),
            id,
        })
    }
    /// Authenticated state and custody scope.
    pub fn tenant(&self) -> &str {
        &self.tenant
    }
    /// Stable identity, independent of delivery UUID.
    pub fn id(&self) -> Uuid {
        self.id
    }
}

/// Canonical native placement. Tenant data comes from the authenticated origin.
pub fn placement(alias: &str, id: &ActorId) -> GroupId {
    let tenant: String = url::form_urlencoded::byte_serialize(id.tenant().as_bytes()).collect();
    GroupId::new(format!("actor://{alias}/{tenant}/{}", id.id()))
}

type Identify = dyn Fn(&Envelope) -> Result<Uuid, Error> + Send + Sync;

/// Durable sender and registry for a single actor alias.
#[derive(Clone)]
pub struct Mailbox {
    store: Store,
    alias: String,
    identify: Arc<Identify>,
}

impl Mailbox {
    /// Bind an alias to the runner's exact contract and identity resolver.
    /// The resolver must reject unknown contracts and invalid payloads.
    pub fn new(
        store: Store,
        alias: raddle::SubscriptionName,
        identify: impl Fn(&Envelope) -> Result<Uuid, Error> + Send + Sync + 'static,
    ) -> Self {
        Self {
            store,
            alias: alias.as_str().to_owned(),
            identify: Arc::new(identify),
        }
    }

    /// Returns the last committed state, including while the actor is passivated.
    pub async fn find<S: DeserializeOwned>(&self, key: &ActorId) -> Result<Option<S>, Error> {
        let state: Option<serde_json::Value> = sqlx::query_scalar(
            "SELECT state FROM raddle_actor_states WHERE alias=$1 AND tenant=$2 AND actor_id=$3",
        )
        .bind(&self.alias)
        .bind(&key.tenant)
        .bind(key.id)
        .fetch_optional(&self.store.pool)
        .await?;
        state.map(decode).transpose()
    }

    /// Enqueues eviction behind previous work. Completion of this call means custody.
    pub async fn passivate(&self, key: &ActorId) -> Result<(), Error> {
        self.append(key, "passivate", Uuid::new_v4(), None).await
    }

    /// Accepts identical redelivery without changing order or reviving settled work.
    pub async fn send(
        &self,
        key: &ActorId,
        source: &str,
        envelope: &Envelope,
    ) -> Result<(), Error> {
        self.admit(key.tenant(), Some(key.id()), source, envelope)
            .await
    }

    /// Resolve the identity from a registered message and an authenticated tenant.
    pub async fn send_from(
        &self,
        tenant: &str,
        source: &str,
        envelope: &Envelope,
    ) -> Result<(), Error> {
        self.admit(tenant, None, source, envelope).await
    }

    async fn admit(
        &self,
        tenant: &str,
        expected: Option<Uuid>,
        source: &str,
        envelope: &Envelope,
    ) -> Result<(), Error> {
        envelope.validate(Default::default())?;
        envelope.require_plaintext()?;
        if source.is_empty() || source.len() > 128 {
            return Err(Error::Invalid("invalid actor source"));
        }
        let key = ActorId::new(tenant, (self.identify)(envelope)?)?;
        if expected.is_some_and(|id| id != key.id()) {
            return Err(Error::Invalid("actor identity conflict"));
        }
        let group = placement(&self.alias, &key);
        if let Some(dispatch) = envelope.dispatch()
            && (dispatch.partition_key().is_some()
                || dispatch.group().is_some_and(|explicit| explicit != &group))
        {
            return Err(Error::Invalid("actor placement conflict"));
        }
        let stamped = envelope
            .clone()
            .with_dispatch(Dispatch::resolved(Some(group), None))?;
        self.append(&key, source, stamped.id(), Some(stamped.to_vec()?))
            .await
    }

    async fn append(
        &self,
        key: &ActorId,
        source: &str,
        message: Uuid,
        bytes: Option<Vec<u8>>,
    ) -> Result<(), Error> {
        let mut tx = self.store.pool.begin().await?;
        // Allocate sequence only after earlier admissions for this identity have committed.
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended(jsonb_build_array('raddle.actor.admit', $1::text, $2::text, $3::uuid)::text,0))")
            .bind(&self.alias).bind(&key.tenant).bind(key.id).execute(&mut *tx).await?;
        let inserted = sqlx::query(
            "INSERT INTO raddle_actor_mailbox(alias,tenant,actor_id,source,message_id,envelope)
            VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (alias,tenant,message_id) DO NOTHING",
        )
        .bind(&self.alias)
        .bind(&key.tenant)
        .bind(key.id)
        .bind(source)
        .bind(message)
        .bind(&bytes)
        .execute(&mut *tx)
        .await?;
        if inserted.rows_affected() == 0 {
            let same: bool = sqlx::query_scalar(
                "SELECT actor_id=$3 AND source=$4 AND envelope IS NOT DISTINCT FROM $6
                FROM raddle_actor_mailbox WHERE alias=$1 AND tenant=$2 AND message_id=$5",
            )
            .bind(&self.alias)
            .bind(&key.tenant)
            .bind(key.id)
            .bind(source)
            .bind(message)
            .bind(&bytes)
            .fetch_one(&mut *tx)
            .await?;
            if !same {
                return Err(Error::IdentityConflict);
            }
        }
        tx.commit().await?;
        Ok(())
    }

    /// Acquires one session-affine slot. Budget a dedicated connection plus one
    /// per concurrent turn and room for senders. A competing runner gets `None`.
    pub async fn acquire(&self) -> Result<Option<ActorSlot>, Error> {
        let mut session = self.store.pool.acquire().await?;
        session.close_on_drop();
        let held: bool = sqlx::query_scalar(
            "SELECT pg_try_advisory_lock('raddle_actor_slots'::regclass::int,hashtext($1))",
        )
        .bind(&self.alias)
        .fetch_one(&mut *session)
        .await?;
        if !held {
            return Ok(None);
        }
        let generation = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO raddle_actor_slots(alias,generation,backend) VALUES ($1,$2,pg_backend_pid())
            ON CONFLICT (alias) DO UPDATE SET generation=EXCLUDED.generation, backend=EXCLUDED.backend",
        )
        .bind(&self.alias)
        .bind(generation)
        .execute(&mut *session)
        .await?;
        Ok(Some(ActorSlot {
            session,
            mailbox: self.clone(),
            generation,
        }))
    }
}

fn decode<S: DeserializeOwned>(value: serde_json::Value) -> Result<S, Error> {
    serde_json::from_value(value).map_err(|_| Error::Invalid("incompatible actor state"))
}

struct Resident<S> {
    revision: i64,
    state: Box<S>,
}

/// Sole runner capability. All handler futures are polled and joined by its owner.
pub struct ActorSlot {
    session: PoolConnection<Postgres>,
    mailbox: Mailbox,
    generation: Uuid,
}

type Transition<S> = dyn for<'a> Fn(&ActorId, &Envelope, &'a mut S, &'a mut Scope<'static>) -> HandlerFuture<'a>
    + Send
    + Sync;

impl ActorSlot {
    /// Runs at most `parallelism` mailbox heads at once. A stop prevents new
    /// turns and drains admitted work before closing the owner session.
    pub async fn run<S, F>(
        mut self,
        parallelism: usize,
        mut stop: watch::Receiver<bool>,
        handler: F,
    ) -> Result<(), Error>
    where
        S: Default + Serialize + DeserializeOwned + Send + 'static,
        F: for<'a> Fn(&ActorId, &Envelope, &'a mut S, &'a mut Scope<'static>) -> HandlerFuture<'a>
            + Send
            + Sync
            + 'static,
    {
        if !(1..=256).contains(&parallelism) {
            return Err(Error::Invalid("invalid actor concurrency"));
        }
        let mut cache = HashMap::new();
        let mut active = HashSet::new();
        let mut turns = FuturesUnordered::new();
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut outcome = Ok(());
        while !*stop.borrow() {
            tokio::select! {
                biased;
                changed = stop.changed() => if changed.is_err() { break; },
                Some(result) = turns.next(), if !turns.is_empty() => {
                    match result {
                        Ok((key, resident)) => {
                            active.remove(&key);
                            if let Some(value)=resident { cache.insert(key,value); }
                            tick.reset_immediately();
                        }
                        Err(error) => { outcome=Err(error); break; }
                    }
                }
                _ = tick.tick(), if active.len()<parallelism => {
                    let heads=sqlx::query_as::<_,(i64,String,Uuid)>("SELECT j.sequence,j.tenant,j.actor_id FROM raddle_actor_mailbox j
                        WHERE j.alias=$1 AND j.status='ready' AND NOT EXISTS (
                          SELECT 1 FROM raddle_actor_mailbox p WHERE p.alias=j.alias AND p.tenant=j.tenant
                          AND p.actor_id=j.actor_id AND p.status='ready' AND p.sequence<j.sequence)
                        ORDER BY j.sequence LIMIT $2")
                        .bind(&self.mailbox.alias).bind(parallelism as i64).fetch_all(&mut *self.session).await;
                    let heads=match heads {Ok(rows)=>rows,Err(e)=>{outcome=Err(e.into());break;}};
                    for (sequence,tenant,id) in heads {
                        if active.len()==parallelism || *stop.borrow() { break; }
                        let key=ActorId{tenant,id};
                        if active.insert(key.clone()) {
                            let resident=cache.remove(&key);
                            turns.push(self.mailbox.turn(self.generation,sequence,key,resident,&handler));
                        }
                    }
                }
            }
        }
        while let Some(result) = turns.next().await {
            if let Err(error) = result {
                outcome = Err(error);
            }
        }
        drop(turns);
        drop(cache);
        self.session.close().await?;
        outcome
    }
}

impl Mailbox {
    async fn turn<S: Default + Serialize + DeserializeOwned + Send + 'static>(
        &self,
        generation: Uuid,
        seq: i64,
        key: ActorId,
        mut cached: Option<Resident<S>>,
        handler: &Transition<S>,
    ) -> Result<(ActorId, Option<Resident<S>>), Error> {
        // A failed turn never hands back its dirty object. Only explicitly
        // retryable handlers and optimistic conflicts get one fresh attempt.
        for attempt in 0..=1 {
            let mut scope = self.store.begin().await?;
            let bytes:Option<Vec<u8>> = sqlx::query_scalar("SELECT envelope FROM raddle_actor_mailbox WHERE sequence=$1 AND status='ready' FOR UPDATE")
                .bind(seq).fetch_one(scope.connection()).await?;
            let Some(bytes) = bytes else {
                self.finish(scope, generation, seq, "completed").await?;
                return Ok((key, None));
            };
            let envelope = Envelope::from_slice(&bytes, Default::default())?;
            let mut resident = match cached.take() {
                Some(value) => value,
                None => {
                    let row=sqlx::query("SELECT revision,state FROM raddle_actor_states WHERE alias=$1 AND tenant=$2 AND actor_id=$3")
                        .bind(&self.alias).bind(&key.tenant).bind(key.id).fetch_optional(scope.connection()).await?;
                    match row {
                        Some(row) => Resident {
                            revision: row.try_get("revision")?,
                            state: Box::new(decode(row.try_get("state")?)?),
                        },
                        None => Resident {
                            revision: 0,
                            state: Box::default(),
                        },
                    }
                }
            };
            let retry = match handler(&key, &envelope, &mut resident.state, &mut scope).await {
                Ok(()) => {
                    let state = serde_json::to_value(&resident.state)
                        .map_err(|_| Error::Invalid("actor state serialization failed"))?;
                    let saved = if resident.revision == 0 {
                        sqlx::query("INSERT INTO raddle_actor_states(alias,tenant,actor_id,state,revision) VALUES ($1,$2,$3,$4,1) ON CONFLICT DO NOTHING")
                            .bind(&self.alias).bind(&key.tenant).bind(key.id).bind(state).execute(scope.connection()).await?
                    } else {
                        sqlx::query("UPDATE raddle_actor_states SET state=$4,revision=revision+1 WHERE alias=$1 AND tenant=$2 AND actor_id=$3 AND revision=$5")
                            .bind(&self.alias).bind(&key.tenant).bind(key.id).bind(state).bind(resident.revision).execute(scope.connection()).await?
                    };
                    if saved.rows_affected() == 1 {
                        self.finish(scope, generation, seq, "completed").await?;
                        resident.revision += 1;
                        return Ok((key, Some(resident)));
                    }
                    true
                }
                Err(failure) => failure == HandlerFailure::Retry,
            };
            scope.rollback().await?;
            if !retry || attempt == 1 {
                break;
            }
        }
        self.finish(self.store.begin().await?, generation, seq, "dead")
            .await?;
        Ok((key, None))
    }

    async fn finish(
        &self,
        mut scope: Scope<'static>,
        generation: Uuid,
        seq: i64,
        status: &str,
    ) -> Result<(), Error> {
        // Concurrent sibling commits share this fence; a new owner's generation
        // cannot replace ours between this check and the settlement commit.
        let current: Option<Uuid> = sqlx::query_scalar(
            "SELECT generation FROM raddle_actor_slots s WHERE alias=$1 AND EXISTS (
                SELECT 1 FROM pg_locks WHERE locktype='advisory' AND pid=s.backend AND granted
                AND classid='raddle_actor_slots'::regclass::oid AND objid=hashtext(s.alias)::oid
                AND objsubid=2 AND mode='ExclusiveLock') FOR SHARE OF s",
        )
        .bind(&self.alias)
        .fetch_optional(scope.connection())
        .await?;
        if current != Some(generation) {
            return Err(Error::StaleClaim);
        }
        let changed = sqlx::query(
            "UPDATE raddle_actor_mailbox SET status=$2 WHERE sequence=$1 AND status='ready'",
        )
        .bind(seq)
        .bind(status)
        .execute(scope.connection())
        .await?;
        if changed.rows_affected() != 1 {
            return Err(Error::StaleClaim);
        }
        scope.commit(Utc::now()).await
    }
}
