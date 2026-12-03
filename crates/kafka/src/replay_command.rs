use chrono::{DateTime, NaiveDateTime, Utc};
use raddle_messaging::ReceivingEndpoint;

use crate::{
    ClientSettings, ConsumerSettings, ReplayError, Topic, TopicReplayReport, TopicReplayRequest,
    replay_topic,
};

/// Usage for an application's `kafka-replay` subcommand.
pub const REPLAY_USAGE: &str = "kafka-replay TOPIC [--broker NAME] \
[--from-offset N | --from-timestamp ISO8601] [--to-offset N | --to-timestamp ISO8601] \
[--partitions N,N] [--group-id ID]";

/// One application's configured subscription and registered receiving endpoint.
pub struct ReplayTarget<'a> {
    /// The selected broker's settings, including its connection and auth.
    pub client: &'a ClientSettings,
    /// The selected topic's live subscription, which can cover multiple topics.
    pub subscription: &'a ConsumerSettings,
    /// The receiving endpoint bound by the application to that subscription.
    pub endpoint: &'a ReceivingEndpoint,
}

/// An application-hosted, bounded Kafka replay operation.
#[derive(Debug)]
pub struct ReplayCommand {
    broker: Option<String>,
    topic: Topic,
    request: TopicReplayRequest,
}

/// Failure before or during a hosted replay.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ReplayCommandError {
    /// Invalid command arguments. No broker work has started.
    #[error("invalid kafka-replay arguments: {0}")]
    Usage(&'static str),
    /// The application did not register the requested broker/topic pair.
    #[error("no replay endpoint configured for that broker and topic")]
    UnregisteredTarget,
    /// The normal bounded replay failed.
    #[error(transparent)]
    Replay(#[from] ReplayError),
}

impl ReplayCommand {
    /// Parses arguments after `kafka-replay`. The application handles help,
    /// operator authorization, host setup and exit status.
    pub fn parse<'a>(args: impl IntoIterator<Item = &'a str>) -> Result<Self, ReplayCommandError> {
        let mut args = args.into_iter();
        let topic = Topic::try_new(args.next().unwrap_or(""))
            .map_err(|_| ReplayCommandError::Usage("expected a Kafka topic"))?;
        let mut broker = None;
        let mut from_offset = None;
        let mut to_offset = None;
        let mut from_timestamp = None;
        let mut to_timestamp = None;
        let mut partitions = None;
        let mut group = None;
        while let Some(flag) = args.next() {
            let value = args
                .next()
                .filter(|value| !value.starts_with("--"))
                .ok_or(ReplayCommandError::Usage("expected a value after a flag"))?;
            match flag {
                "--broker" => put(&mut broker, value)?,
                "--from-offset" => put(&mut from_offset, value)?,
                "--to-offset" => put(&mut to_offset, value)?,
                "--from-timestamp" => put(&mut from_timestamp, value)?,
                "--to-timestamp" => put(&mut to_timestamp, value)?,
                "--partitions" => put(&mut partitions, value)?,
                "--group-id" => put(&mut group, value)?,
                _ => return Err(ReplayCommandError::Usage("unknown flag")),
            }
        }
        if broker.is_some_and(|value| value.trim().is_empty()) {
            return Err(ReplayCommandError::Usage("expected a broker name"));
        }
        let offset = |value: Option<&str>| {
            value
                .map(str::parse)
                .transpose()
                .map_err(|_| ReplayCommandError::Usage("expected an integer offset"))
        };
        let mut request = TopicReplayRequest::new(topic.clone())
            .with_offsets(offset(from_offset)?, offset(to_offset)?)
            .map_err(|_| ReplayCommandError::Usage("invalid offset range"))?
            .with_timestamps(timestamp(from_timestamp)?, timestamp(to_timestamp)?)
            .map_err(|_| {
                ReplayCommandError::Usage("an edge needs one valid offset or timestamp")
            })?;
        if let Some(values) = partitions {
            let values = values
                .split(',')
                .map(str::trim)
                .filter(|part| !part.is_empty())
                .map(str::parse)
                .collect::<Result<Vec<i32>, _>>()
                .map_err(|_| ReplayCommandError::Usage("invalid partition list"))?;
            request = request
                .with_partitions(&values)
                .map_err(|_| ReplayCommandError::Usage("invalid partition list"))?;
        }
        if let Some(group) = group.filter(|value| !value.trim().is_empty()) {
            request = request
                .with_group_id(group)
                .map_err(|_| ReplayCommandError::Usage("invalid replay group ID"))?;
        }
        Ok(Self {
            broker: broker.map(str::to_owned),
            topic,
            request,
        })
    }

    /// Resolves exactly one registered broker/topic binding and runs its replay.
    /// `None` is the application's default broker. `resolve` must select from
    /// application configuration; the operator does not supply a destination
    /// endpoint or connection string. A returned count is normal endpoint
    /// admission, with the same guarantees as [`replay_topic`].
    pub async fn run<'a>(
        &self,
        resolve: impl FnOnce(Option<&str>, &Topic) -> Option<ReplayTarget<'a>>,
    ) -> Result<TopicReplayReport, ReplayCommandError> {
        let target = resolve(self.broker.as_deref(), &self.topic)
            .ok_or(ReplayCommandError::UnregisteredTarget)?;
        Ok(replay_topic(
            target.client,
            target.subscription,
            &self.request,
            target.endpoint,
        )
        .await?)
    }
}

fn put<'a>(slot: &mut Option<&'a str>, value: &'a str) -> Result<(), ReplayCommandError> {
    if slot.replace(value).is_some() {
        return Err(ReplayCommandError::Usage("duplicate flag"));
    }
    Ok(())
}

fn timestamp(value: Option<&str>) -> Result<Option<DateTime<Utc>>, ReplayCommandError> {
    value
        .map(|value| {
            DateTime::parse_from_rfc3339(value)
                .map(|time| time.with_timezone(&Utc))
                .or_else(|_| {
                    NaiveDateTime::parse_from_str(value, "%Y-%m-%dT%H:%M:%S%.f")
                        .map(|time| time.and_utc())
                })
        })
        .transpose()
        .map_err(|_| ReplayCommandError::Usage("expected an ISO-8601 timestamp"))
}
