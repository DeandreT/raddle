//! Standard SQS SDK request/response handling against scripted JSON, not a broker.
#![allow(clippy::unwrap_used)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use aws_sdk_sqs::config::{Credentials, Region};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use raddle::wire::{Envelope, WireMessage};
use raddle_sqs::{
    DeliveryOptions, Error, Publisher, Queue, ReceiveSettings, Receiver, Route, Timing,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

#[path = "standard_partial_batches/attributes.rs"]
mod attributes;

#[cfg(feature = "assigned-native-ack")]
#[path = "standard_partial_batches/native.rs"]
mod native;
#[cfg(feature = "assigned-shards")]
#[path = "standard_partial_batches/shards.rs"]
mod shards;

#[derive(Serialize, Deserialize)]
struct Event(String);

impl WireMessage for Event {
    const NAME: &'static str = "test.standard.batch";
    const VERSION: u32 = 1;
}

struct Script {
    addr: SocketAddr,
    worker: Option<thread::JoinHandle<()>>,
    calls: mpsc::Receiver<(String, Value)>,
    queue: Queue,
    client: aws_sdk_sqs::Client,
}

impl Script {
    fn new(replies: Vec<Value>) -> Self {
        let mut replies = replies.into_iter();
        Self::respond(move |_, _, _| Some(replies.next().unwrap()))
    }

    fn respond(
        mut reply_to: impl FnMut(SocketAddr, &str, &Value) -> Option<Value> + Send + 'static,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let endpoint = format!("http://{addr}");
        let queue = Queue::from_url(format!("{endpoint}/000000000000/standard")).unwrap();
        let client = aws_sdk_sqs::Client::from_conf(
            aws_sdk_sqs::Config::builder()
                .behavior_version_latest()
                .region(Region::new("us-east-1"))
                .credentials_provider(Credentials::new("test", "fixture", None, None, "script"))
                .endpoint_url(endpoint)
                .build(),
        );
        let (tx, calls) = mpsc::channel();
        let worker = thread::spawn(move || {
            for socket in listener.incoming() {
                let mut socket = socket.unwrap();
                let timeout = Some(Duration::from_secs(5));
                socket.set_read_timeout(timeout).unwrap();
                socket.set_write_timeout(timeout).unwrap();
                let mut reader = BufReader::new(&socket);
                let mut line = String::new();
                if reader.read_line(&mut line).unwrap() == 0 {
                    break; // Drop wakes the listener with an empty connection.
                }
                assert!(line.starts_with("POST "));
                let mut length = None;
                let mut target = None;
                loop {
                    line.clear();
                    reader.read_line(&mut line).unwrap();
                    if line == "\r\n" {
                        break;
                    }
                    let (key, value) = line.split_once(':').unwrap();
                    if key.eq_ignore_ascii_case("content-length") {
                        length = Some(value.trim().parse::<usize>().unwrap());
                    } else if key.eq_ignore_ascii_case("x-amz-target") {
                        target = Some(value.trim().to_owned());
                    }
                }
                let mut body = vec![0; length.unwrap()];
                reader.read_exact(&mut body).unwrap();
                let target = target.unwrap();
                let body = serde_json::from_slice(&body).unwrap();
                let reply = reply_to(addr, &target, &body);
                tx.send((target, body)).unwrap();
                let Some(reply) = reply else { continue };
                let reply = reply.to_string();
                write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/x-amz-json-1.0\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}", reply.len()).unwrap();
            }
        });
        Self {
            addr,
            worker: Some(worker),
            calls,
            queue,
            client,
        }
    }

    fn request(&self, operation: &str) -> Value {
        let (target, body) = self.calls.try_recv().unwrap();
        assert_eq!(target, format!("AmazonSQS.{operation}"));
        assert_eq!(body["QueueUrl"], self.queue.url());
        body
    }

    fn no_calls(&self) {
        assert_eq!(self.calls.try_recv(), Err(mpsc::TryRecvError::Empty));
    }

    fn receiver(&self) -> Receiver {
        Receiver::new(
            self.client.clone(),
            self.queue.clone(),
            ReceiveSettings {
                wait_seconds: 0,
                reassemble_fragments: true,
                ..Default::default()
            },
        )
        .unwrap()
    }
}

impl Drop for Script {
    fn drop(&mut self) {
        let _ = TcpStream::connect(self.addr);
        let result = self.worker.take().unwrap().join();
        if !thread::panicking() {
            result.unwrap();
        }
    }
}

fn accepted(id: &str, message: &str) -> Value {
    json!({"Id":id, "MessageId":message, "MD5OfMessageBody":"00000000000000000000000000000000"})
}

fn throttled(id: &str) -> Value {
    json!({"Id":id,"Code":"RequestThrottled","SenderFault":false})
}

#[tokio::test]
async fn mixed_send_binds_ids_and_partial_fragment_acceptance_is_uncertain() {
    let script = Script::new(vec![
        json!({"Successful":[accepted("0","first-part")],"Failed":[]}),
        json!({"Successful":[accepted("3","last"),accepted("1","first"),
            accepted("4","dup"),accepted("4","again")],"Failed":[throttled("2"),throttled("0")]}),
    ]);
    let publisher = Publisher::new(
        script.client.clone(),
        [(
            "standard".into(),
            Route::new(script.queue.clone()).fragment_oversized(),
        )]
        .into(),
        Timing::default(),
    )
    .unwrap();
    let events = [
        "x".repeat(280_000),
        "first".into(),
        "busy".into(),
        "last".into(),
        "dup".into(),
        "missing".into(),
    ]
    .map(|s| Envelope::encode(&Event(s)).unwrap());
    let batch = events.each_ref().map(|e| (e, DeliveryOptions::default()));
    let results = publisher.publish_batch("standard", &batch).await;
    assert_eq!(results.len(), 6);
    assert_eq!(results[0], Err(Error::Uncertain));
    assert_eq!(results[1].as_ref().unwrap().message_ids, ["first"]);
    assert_eq!(results[2], Err(Error::Retryable));
    assert_eq!(results[3].as_ref().unwrap().message_ids, ["last"]);
    assert_eq!(results[4], Err(Error::Uncertain));
    assert_eq!(results[5], Err(Error::Uncertain));

    let first = script.request("SendMessageBatch");
    let second = script.request("SendMessageBatch");
    assert_eq!(first["Entries"].as_array().unwrap().len(), 1);
    assert_eq!(second["Entries"].as_array().unwrap().len(), 6);
    let mut body = String::new();
    for (index, request) in [&first, &second].into_iter().enumerate() {
        let part = &request["Entries"][0];
        assert_eq!(part["Id"], "0");
        let attrs = &part["MessageAttributes"];
        assert_eq!(
            attrs["raddle-fragment-id"]["StringValue"],
            events[0].id().to_string()
        );
        assert_eq!(
            attrs["raddle-fragment-index"]["StringValue"],
            index.to_string()
        );
        body.push_str(part["MessageBody"].as_str().unwrap());
    }
    assert_eq!(body.as_bytes(), events[0].to_vec().unwrap());
    for (index, event) in events.iter().enumerate().skip(1) {
        let entry = &second["Entries"][index];
        assert_eq!(entry["Id"], index.to_string());
        assert_eq!(
            entry["MessageBody"].as_str().unwrap().as_bytes(),
            event.to_vec().unwrap()
        );
    }
    script.no_calls();
}

// Independent receive fixture: completing the set does not assume a failed send arrived.
fn fragments(event: &Envelope) -> Value {
    let body = String::from_utf8(event.to_vec().unwrap()).unwrap();
    let hash = URL_SAFE_NO_PAD.encode(Sha256::digest(&body));
    let parts = [&body[..20], &body[20..40], &body[40..]];
    let messages = [2, 0, 1].map(|i| {
        json!({
            "MessageId":format!("m{i}"), "ReceiptHandle":format!("h{i}"), "Body":parts[i],
            "MessageAttributes":{
                "raddle-fragment-id":{"DataType":"String","StringValue":event.id().to_string()},
                "raddle-fragment-count":{"DataType":"Number","StringValue":"3"},
                "raddle-fragment-index":{"DataType":"Number","StringValue":i.to_string()},
                "raddle-fragment-sha256":{"DataType":"String","StringValue":hash}
            }
        })
    });
    json!({"Messages":messages})
}

fn mixed() -> Value {
    json!({"Successful":[{"Id":"2"},{"Id":"0"}],"Failed":[throttled("1")]})
}

async fn single(
    script: &Script,
    receiver: &mut Receiver,
    event: &Envelope,
) -> raddle_sqs::Delivery {
    let mut deliveries = receiver.receive().await.unwrap();
    script.request("ReceiveMessage");
    assert_eq!(deliveries.len(), 1);
    let delivery = deliveries.pop().unwrap();
    assert_eq!(delivery.envelope().unwrap().id(), event.id());
    delivery
}

fn entries(indices: &[usize], delay: Option<u32>) -> Value {
    Value::Array(
        indices
            .iter()
            .map(|i| {
                let mut entry = json!({"Id":i.to_string(),"ReceiptHandle":format!("h{i}")});
                if let Some(seconds) = delay {
                    entry["VisibilityTimeout"] = json!(seconds);
                }
                entry
            })
            .collect(),
    )
}

#[tokio::test]
async fn mixed_delete_retries_only_the_outstanding_fragment() {
    let event = Envelope::encode(&Event("delete".into())).unwrap();
    let mut receive = fragments(&event);
    let whole = Envelope::encode(&Event("whole".into())).unwrap();
    receive["Messages"].as_array_mut().unwrap().push(json!({
        "MessageId":"m3","ReceiptHandle":"h3","Body":String::from_utf8(whole.to_vec().unwrap()).unwrap()
    }));
    let mut response = mixed();
    response["Successful"]
        .as_array_mut()
        .unwrap()
        .insert(0, json!({"Id":"3"}));
    let script = Script::new(vec![receive, response, json!({})]);
    let mut receiver = script.receiver();
    let mut deliveries = receiver.receive().await.unwrap();
    script.request("ReceiveMessage");
    assert_eq!(deliveries[0].envelope().unwrap().id(), event.id());
    assert_eq!(deliveries[1].envelope().unwrap().id(), whole.id());
    assert_eq!(
        receiver.complete_batch(&mut deliveries).await,
        [Err(Error::Retryable), Ok(())]
    );
    assert_eq!(
        script.request("DeleteMessageBatch")["Entries"],
        entries(&[0, 1, 2, 3], None)
    );
    assert!(!deliveries[0].completed());
    assert!(deliveries[1].completed());
    assert_eq!(
        receiver.complete_batch(&mut deliveries).await,
        [Ok(()), Ok(())]
    );
    assert_eq!(script.request("DeleteMessage")["ReceiptHandle"], "h1");
    assert!(deliveries.iter().all(|d| d.completed()));
    script.no_calls();
}

#[tokio::test]
async fn partial_visibility_resumes_only_the_held_handle_at_the_same_delay() {
    let event = Envelope::encode(&Event("release".into())).unwrap();
    let script = Script::new(vec![
        fragments(&event),
        mixed(),
        json!({"Successful":[{"Id":"1"}],"Failed":[]}),
    ]);
    let mut receiver = script.receiver();
    let mut delivery = single(&script, &mut receiver, &event).await;
    assert_eq!(
        receiver.retry_after(&mut delivery, 7).await,
        Err(Error::Retryable)
    );
    assert_eq!(
        script.request("ChangeMessageVisibilityBatch")["Entries"],
        entries(&[0, 1, 2], Some(7))
    );
    assert_eq!(
        receiver.retry_after(&mut delivery, 8).await,
        Err(Error::Rejected)
    );
    script.no_calls();
    receiver.retry_after(&mut delivery, 7).await.unwrap();
    assert_eq!(
        script.request("ChangeMessageVisibilityBatch")["Entries"],
        entries(&[1], Some(7))
    );
    receiver.retry_after(&mut delivery, 7).await.unwrap();
    assert!(!delivery.completed());
    script.no_calls();
}

#[tokio::test]
async fn duplicate_and_missing_receipt_results_are_not_confirmations() {
    for release in [false, true] {
        for ids in [
            vec!["2", "0"],
            vec!["2", "1", "0", "1"],
            vec!["2", "0", "0"],
        ] {
            let event = Envelope::encode(&Event("ambiguous".into())).unwrap();
            let successes: Vec<_> = ids.into_iter().map(|id| json!({"Id":id})).collect();
            let script = Script::new(vec![
                fragments(&event),
                json!({"Successful":successes,"Failed":[]}),
            ]);
            let mut receiver = script.receiver();
            let mut delivery = single(&script, &mut receiver, &event).await;
            if release {
                assert_eq!(
                    receiver.retry_after(&mut delivery, 7).await,
                    Err(Error::Uncertain)
                );
                assert_eq!(
                    script.request("ChangeMessageVisibilityBatch")["Entries"],
                    entries(&[0, 1, 2], Some(7))
                );
                assert_eq!(
                    receiver.retry_after(&mut delivery, 7).await,
                    Err(Error::Uncertain)
                );
            } else {
                assert_eq!(
                    receiver.complete(&mut delivery).await,
                    Err(Error::Uncertain)
                );
                assert_eq!(
                    script.request("DeleteMessageBatch")["Entries"],
                    entries(&[0, 1, 2], None)
                );
            }
            assert!(!delivery.completed());
            script.no_calls();
        }
    }
}
