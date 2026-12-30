use super::*;
use raddle_redis::wolverine::{TemporaryReply, WolverineRedisPeer};
use raddle_redis::{Broker, Config, Error, Route};
use redis::aio::{ConnectionLike, MultiplexedConnection};
use redis::streams::StreamRangeReply;
use std::time::Duration;

type ResultOf<T> = Result<T, Box<dyn std::error::Error>>;

#[test]
fn temporary_reply_requires_a_bounded_prefix_database_and_expiry() -> ResultOf<()> {
    let ttl = Duration::from_secs(1800);
    for prefix in ["", ":", "bad/name", "bad key", "bad?key"] {
        assert!(TemporaryReply::new(prefix, 0, ttl).is_err());
    }
    assert!(TemporaryReply::new("app", -1, ttl).is_err());
    assert!(TemporaryReply::new("app", 0, Duration::ZERO).is_err());
    assert!(TemporaryReply::new("app", 0, ttl + Duration::from_millis(1)).is_err());
    let mut list = ReplyUriAllowlist::new();
    TemporaryReply::new("app:", 0, ttl)?.allow_exact(&mut list)?;
    assert!(!list.is_empty());
    assert!(!format!("{list:?}").contains("wolverine.response."));
    assert!(
        list.validate_str("redis://stream/0/app:wolverine.response.anything")
            .is_err()
    );
    list.allow_exact_str("redis://stream/0/application")?;
    assert!(list.allow_temporary_redis(0, "application").is_err());
    list.allow_temporary_redis(0, "temporary")?;
    assert!(list.allow_exact_str("redis://stream/0/temporary").is_err());
    assert!(!list.is_temporary_redis(1, "temporary"));
    Ok(())
}

fn reading(sequence: u32) -> ResultOf<Envelope> {
    Ok(Envelope::encode(&PutReading {
        sensor: "sensor".into(),
        sequence,
        note: None,
    })?)
}

fn request() -> WolverineMetadata {
    WolverineMetadata {
        reply_requested: Some("interop.put-reading".into()),
        correlation_id: Some("free-form-correlation".into()),
        ..Default::default()
    }
}

async fn ttl(admin: &mut MultiplexedConnection, key: &str) -> ResultOf<i64> {
    Ok(redis::cmd("PTTL").arg(key).query_async(admin).await?)
}

// Read the actual outbound frame rather than rebuilding the request sidecar.
async fn latest(
    admin: &mut MultiplexedConnection,
    stream: &str,
    peer: &WolverineRedisPeer,
) -> ResultOf<WolverineMetadata> {
    let mut page: StreamRangeReply = redis::cmd("XREVRANGE")
        .arg(stream)
        .arg("+")
        .arg("-")
        .arg("COUNT")
        .arg(1)
        .query_async(admin)
        .await?;
    let row = page.ids.pop().ok_or("missing request")?;
    let mut fields = Vec::new();
    for (k, v) in &row.map {
        let redis::Value::BulkString(bytes) = v else {
            return Err("invalid field".into());
        };
        fields.push((k.as_str(), bytes.as_slice()));
    }
    let WolverineDecoded::Message(message) = peer
        .codec()
        .decode_fields(stream, &row.id, &fields, None, None)?
    else {
        return Err("missing message".into());
    };
    Ok(message.metadata)
}

#[tokio::test]
#[ignore = "requires disposable real Redis 8.2+ fixture"]
async fn invocation_reply_expires_after_requester_loss_and_preserves_application_ttl()
-> ResultOf<()> {
    let url = std::env::var("RADDLE_REDIS_URL")?;
    let mut admin = redis::Client::open(url.as_str())?
        .get_multiplexed_async_connection()
        .await?;
    let db = i32::try_from(admin.get_db())?;
    let prefix = format!("test-{}", Uuid::new_v4().simple());
    let input = format!("{prefix}:requests");
    let app = format!("{prefix}:wolverine.response.application");
    let routes = || {
        vec![Route {
            alias: "input".into(),
            stream: input.clone(),
        }]
    };
    let responder = Broker::connect(&url, Config::default(), routes()).await?;
    let requester = Broker::connect(&url, Config::default(), routes()).await?;
    let plan = TemporaryReply::new(&format!("{prefix}:"), db, Duration::from_secs(30))?;
    let lost = TemporaryReply::new(&prefix, db, Duration::from_secs(2))?;
    let replaced = TemporaryReply::new(&prefix, db, Duration::from_secs(30))?;
    let refused = TemporaryReply::new(&prefix, db, Duration::from_secs(10))?;
    let mut list = ReplyUriAllowlist::new();
    plan.allow_exact(&mut list)?;
    lost.allow_exact(&mut list)?;
    replaced.allow_exact(&mut list)?;
    refused.allow_exact(&mut list)?;
    list.allow_exact(WolverineEndpointUri::RedisStream {
        db,
        stream_key: app.clone(),
    })?;
    let peer = WolverineRedisPeer::new(codec_with(list)?, None);
    let first = reading(1)?;
    let answer = reading(2)?;
    let unlisted = TemporaryReply::new(&prefix, db, Duration::from_secs(10))?;
    assert!(matches!(
        unlisted
            .start(&peer, &requester, "input", &first, request())
            .await,
        Err(Error::Invalid(_))
    ));
    let mut supplied = request();
    supplied.reply_uri = Some(format!("redis://stream/{db}/{app}"));
    assert!(matches!(
        refused
            .start(&peer, &requester, "input", &first, supplied.clone())
            .await,
        Err(Error::Invalid(_))
    ));
    assert_eq!(ttl(&mut admin, &input).await?, -2);

    let mut pending = plan
        .start(&peer, &requester, "input", &first, request())
        .await?;
    let meta = latest(&mut admin, &input, &peer).await?;
    let key = peer.codec().validate_reply_stream(&meta, db)?;
    assert!(key.starts_with(&format!("{prefix}:wolverine.response.")));
    let initial = ttl(&mut admin, &key).await?;
    assert!((1..=30_000).contains(&initial));
    assert!(pending.try_receive().await?.is_none());
    assert!(matches!(
        peer.send_allowlisted_reply(&responder, db, &meta, answer.id(), &answer)
            .await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        peer.send_allowlisted_reply(&responder, db + 1, &meta, first.id(), &answer)
            .await,
        Err(Error::Invalid(_))
    ));
    let mut denied = meta.clone();
    denied.reply_uri = Some(format!("redis://stream/{db}/{prefix}:forbidden"));
    assert!(matches!(
        peer.send_allowlisted_reply(&responder, db, &denied, first.id(), &answer)
            .await,
        Err(Error::Invalid(_))
    ));
    // A valid response with the same correlation but a different conversation
    // cannot complete this waiter, even if another writer places it on this key.
    let other =
        WolverineMetadata::for_response(&meta, Uuid::new_v4(), answer.id(), answer.created_at());
    let entry = peer.codec().encode(&answer, &other)?;
    let mut insert = redis::cmd("XADD");
    insert.arg(&key).arg("NOMKSTREAM").arg("*");
    for (name, bytes) in entry.as_slices() {
        insert.arg(name).arg(bytes);
    }
    let _: String = insert.query_async(&mut admin).await?;
    assert!(pending.try_receive().await?.is_none());
    let mut unrelated = meta.clone();
    unrelated.correlation_id = Some("different".into());
    peer.send_allowlisted_reply(&responder, db, &unrelated, first.id(), &answer)
        .await?;
    assert!(pending.try_receive().await?.is_none());
    let receipt = peer
        .send_allowlisted_reply(&responder, db, &meta, first.id(), &answer)
        .await?;
    assert!(!format!("{receipt:?}").contains(&key));
    assert!((1..=initial).contains(&ttl(&mut admin, &key).await?));
    let result = pending
        .try_receive()
        .await?
        .ok_or("missing correlated response")?;
    assert_eq!(result.id(), answer.id());
    assert_eq!(result.decode::<PutReading>()?.sequence, 2);
    assert_eq!(ttl(&mut admin, &key).await?, -2);
    drop(pending); // try_receive borrows the handle, which still owns a requester clone.

    // A different stream that took the same key must survive a stale close.
    let third = reading(4)?;
    let stale = replaced
        .start(&peer, &requester, "input", &third, request())
        .await?;
    let previous = latest(&mut admin, &input, &peer).await?;
    let replacement = peer.codec().validate_reply_stream(&previous, db)?;
    let _: i64 = redis::cmd("DEL")
        .arg(&replacement)
        .query_async(&mut admin)
        .await?;
    let _: String = redis::cmd("XADD")
        .arg(&replacement)
        .arg("1-0")
        .arg("owner")
        .arg("other")
        .query_async(&mut admin)
        .await?;
    let _: i64 = redis::cmd("PEXPIRE")
        .arg(&replacement)
        .arg(30_000)
        .query_async(&mut admin)
        .await?;
    assert!(matches!(stale.close().await, Err(Error::Lost)));
    assert!(matches!(
        peer.send_allowlisted_reply(&responder, db, &previous, third.id(), &answer)
            .await,
        Err(Error::Lost)
    ));
    assert!(ttl(&mut admin, &replacement).await? > 0);

    let second = reading(3)?;
    let abandoned = lost
        .start(&peer, &requester, "input", &second, request())
        .await?;
    let last = latest(&mut admin, &input, &peer).await?;
    let abandoned_key = peer.codec().validate_reply_stream(&last, db)?;
    assert!(key != abandoned_key);
    drop(abandoned);
    drop(requester);
    let remaining = ttl(&mut admin, &abandoned_key).await?;
    assert!((1..=2000).contains(&remaining));
    tokio::time::sleep(Duration::from_millis(remaining as u64 + 100)).await;
    assert_eq!(ttl(&mut admin, &abandoned_key).await?, -2);
    assert!(matches!(
        peer.send_allowlisted_reply(&responder, db, &last, second.id(), &answer)
            .await,
        Err(Error::Lost)
    ));
    let mut stripped = last.clone();
    stripped.foreign_headers.clear();
    assert!(matches!(
        peer.send_allowlisted_reply(&responder, db, &stripped, second.id(), &answer)
            .await,
        Err(Error::Invalid(_))
    ));
    assert_eq!(ttl(&mut admin, &abandoned_key).await?, -2);

    // Identical prefix, explicit application destination. Compare absolute deadlines.
    peer.send_allowlisted_reply(&responder, db, &supplied, first.id(), &answer)
        .await?;
    assert_eq!(ttl(&mut admin, &app).await?, -1);
    let _: i64 = redis::cmd("PEXPIRE")
        .arg(&app)
        .arg(60_000)
        .query_async(&mut admin)
        .await?;
    let deadline: i64 = redis::cmd("PEXPIRETIME")
        .arg(&app)
        .query_async(&mut admin)
        .await?;
    supplied.foreign_headers = last.foreign_headers;
    peer.send_allowlisted_reply(&responder, db, &supplied, second.id(), &answer)
        .await?;
    let after: i64 = redis::cmd("PEXPIRETIME")
        .arg(&app)
        .query_async(&mut admin)
        .await?;
    assert!(deadline > 0 && deadline == after);
    let _: i64 = redis::cmd("DEL")
        .arg(&input)
        .arg(&app)
        .arg(&replacement)
        .query_async(&mut admin)
        .await?;
    Ok(())
}
