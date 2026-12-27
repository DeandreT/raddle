//! Two independent applications, plus a session-required control.
use std::time::Duration;

use raddle_messaging::{Cancellation, LocalQueue, QueueMode, QueueSettings};
use raddle_serialization::wolverine::{WolverineDecoded, WolverineError};
use raddle_servicebus::Source;

use super::*;

pub(super) async fn refusals(
    publisher: &Arc<Publisher>,
    binding: &Arc<WolverineEndpointBinding>,
    adapter: &WolverinePublisher,
    original: &Envelope,
) -> Result<(), Box<dyn Error>> {
    for (alias, group) in [("unknown", "south"), (QUEUE, ""), (QUEUE, &"x".repeat(129))] {
        assert!(matches!(
            WolverinePublisher::for_ordinary_queue_group(
                publisher.clone(),
                binding.clone(),
                alias,
                GroupId::new(group),
            ),
            Err(TransportError::Rejected)
        ));
    }
    // "other" is a real sender pointing at the same inspected queue.
    assert_eq!(
        adapter.publish("other", original).await,
        Err(TransportError::Rejected)
    );
    for key in ["group-id", "session-id", "partition-key"] {
        let marked = original.clone().with_header(key.into(), "north".into())?;
        assert_eq!(
            adapter.publish(QUEUE, &marked).await,
            Err(TransportError::Rejected)
        );
    }
    Ok(())
}

pub(super) async fn receive(
    connection: &Connection,
    mode: &str,
    args: Vec<String>,
) -> Result<(), Box<dyn Error>> {
    let [original, trace] = args.as_slice() else {
        return Err("expected UUID and correlation".into());
    };
    let id = Uuid::parse_str(original)?;
    let correlation = Uuid::parse_str(trace)?;
    assert!(!id.is_nil() && !correlation.is_nil() && id != correlation);
    let session = mode == "session-control";
    let queue = if session { "sessions" } else { QUEUE };
    let grant = session.then_some("north");
    let mut receiver = connection
        .receiver(Source::Queue(queue.into()), grant, 0)
        .await?;
    let outcome = async {
        assert_eq!(receiver.session_id(), grant);
        let mut deliveries = receiver.receive(1, Duration::from_secs(20)).await?;
        let mut held = deliveries.pop().ok_or("missing CLR original")?;
        assert_eq!(held.native_message_id().as_deref(), Some(original.as_str()));
        let binding = binding()?;
        if session {
            assert!(matches!(
                held.decode_wolverine(&binding),
                Err(WolverineError::Unsupported)
            ));
            assert!(!held.is_settled());
            let native = held.decode_native_json::<PutReading>()?;
            assert_eq!(native.id(), id);
            let body = native.decode::<PutReading>()?;
            assert_eq!(
                (body.sensor.as_str(), body.sequence),
                ("wolverine-to-rust", 61)
            );
            receiver.renew_session().await?;
            println!(
                "{}",
                json!({"session_control": id, "grant": receiver.session_id(),
                                   "ordinary_refused": true, "renewed": true})
            );
        } else {
            let WolverineDecoded::Message(decoded) = held.decode_wolverine(&binding)? else {
                return Err("expected application JSON".into());
            };
            assert!(decoded.metadata.partition_key.is_none());
            assert!(decoded.envelope.dispatch().is_none());
            let metadata = Arc::new(decoded.metadata);
            let mut app = BusBuilder::new(RuntimeBuilder::default().build());
            let (inline, _) = LocalQueue::new(QueueSettings {
                mode: QueueMode::Inline,
                capacity: 1,
                parallelism: 1,
            })?;
            app.local("incoming", inline)?;
            let (tx, rx) = mpsc::channel();
            app.handle::<PutReading, _, _>("incoming", move |reading, context| {
                let metadata = metadata.clone();
                let tx = tx.clone();
                async move {
                    assert_eq!(context.origin().tenant(), "tenant-a");
                    assert_eq!(context.envelope().id(), id);
                    assert_eq!(metadata.id, Some(id));
                    assert_eq!(metadata.group_id.as_deref(), Some("north"));
                    assert_eq!(
                        metadata.correlation_id.as_deref(),
                        Some(correlation.to_string().as_str())
                    );
                    assert_eq!(
                        (reading.sensor.as_str(), reading.sequence),
                        ("wolverine-to-rust", 61)
                    );
                    let event = json!({
                        "effect": context.envelope().id(), "group": metadata.group_id,
                        "correlation": metadata.correlation_id, "parent": metadata.parent_id,
                        "tenant": context.origin().tenant(), "reading": reading
                    });
                    assert!(tx.send(event).is_ok());
                    Ok(())
                }
            })?;
            let origin = TrustedOrigin::authenticated("tenant-a", "servicebus-application", None)?;
            app.build()
                .bind_inline_ingress("incoming", origin)?
                .dispatch(decoded.envelope, &Cancellation::new())
                .await?;
            assert!(!held.is_settled());
            println!("{}", rx.try_recv()?);
            assert!(rx.try_recv().is_err());
        }
        io::stdout().flush()?;
        receiver.complete(&mut held).await?;
        assert!(held.is_settled());
        println!("{}", json!({"completed": id, "queue": queue}));
        Ok::<_, Box<dyn Error>>(())
    }
    .await;
    let closed = receiver.close().await;
    outcome?;
    closed?;
    Ok(())
}
