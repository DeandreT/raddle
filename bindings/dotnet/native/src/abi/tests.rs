#![allow(clippy::unwrap_used)]

use std::ptr;
use std::thread;
use std::time::{Duration, Instant};

use raddle::wire::Envelope;
use serde_json::{Value, json};

use super::{
    raddle_v1_cancel, raddle_v1_close, raddle_v1_complete, raddle_v1_create, raddle_v1_delivery,
    raddle_v1_release, raddle_v1_result, raddle_v1_stop, raddle_v1_submit, raddle_v1_take,
};
use crate::Error;
use crate::host::DEFAULT_CONCURRENCY;

const CONFIG: &[u8] = br#"{"tenant":"local","source":"worker","contracts":[{"name":"orders.create","version":1},{"name":"orders.create","version":2}]}"#;
const SEND: &[u8] = br#"{"name":"orders.create","version":1,"payload":{"id":5}}"#;

fn create(config: &[u8]) -> i64 {
    // SAFETY: input points to the live slice and contains exactly its byte count.
    unsafe { raddle_v1_create(config.as_ptr(), config.len() as u32) }
}

fn submit(host: i64, bytes: &[u8]) -> i64 {
    // SAFETY: input points to the live slice and contains exactly its byte count.
    unsafe { raddle_v1_submit(host, bytes.as_ptr(), bytes.len() as u32) }
}

fn complete(host: i64, id: i64, status: i32, bytes: &[u8]) -> i64 {
    // SAFETY: the slice remains valid until the call returns.
    unsafe { raddle_v1_complete(host, id, status, bytes.as_ptr(), bytes.len() as u32) }
}

type Read = unsafe extern "C" fn(i64, i64, *mut u8, u32) -> i64;

fn read(f: Read, host: i64, id: i64, bytes: &mut [u8]) -> i64 {
    // SAFETY: the output slice is exclusively borrowed and exactly sized.
    unsafe { f(host, id, bytes.as_mut_ptr(), bytes.len() as u32) }
}

fn wait(mut poll: impl FnMut() -> i64) -> i64 {
    let limit = Instant::now() + Duration::from_secs(5);
    loop {
        let status = poll();
        if status != Error::Pending as i64 {
            return status;
        }
        assert!(Instant::now() < limit, "native operation did not settle");
        thread::sleep(Duration::from_millis(1));
    }
}

fn body(f: Read, host: i64, id: i64) -> Vec<u8> {
    let size = wait(|| read(f, host, id, &mut []));
    assert!(size > 1);
    let mut short = [99];
    assert_eq!(read(f, host, id, &mut short), size);
    assert_eq!(short, [99]);
    let mut bytes = vec![0; size as usize];
    assert_eq!(read(f, host, id, &mut bytes), size);
    bytes
}

#[test]
fn publish_claims_are_independent_and_share_one_admission() {
    let host = create(br#"{"tenant":"local","source":"worker","concurrency":1,"deadline_ms":5000,
        "contracts":[{"name":"event","version":1,"endpoint":"first"},{"name":"event","version":1,"endpoint":"second"}]}"#);
    let id = submit(
        host,
        br#"{"name":"event","version":1,"payload":null,"publish":true}"#,
    );
    assert!(id > 0);
    assert_eq!(submit(host, SEND), Error::Full as i64);
    let mut previous = None;
    for endpoint in ["first", "second"] {
        let claim = wait(|| raddle_v1_take(host));
        let frame: Value = serde_json::from_slice(&body(raddle_v1_delivery, host, claim)).unwrap();
        assert_eq!(frame["operation"], id);
        assert_eq!(frame["endpoint"], endpoint);
        if let Some(old) = previous {
            assert_eq!(complete(host, old, 0, &[]), Error::Stale as i64);
        }
        assert_eq!(
            read(raddle_v1_result, host, id, &mut []),
            Error::Pending as i64
        );
        assert_eq!(complete(host, claim, 0, &[]), 0);
        previous = Some(claim);
    }
    assert_eq!(wait(|| read(raddle_v1_result, host, id, &mut [])), 0);
    assert_eq!(raddle_v1_release(host, id), 0);
    assert_eq!(raddle_v1_close(host), 0);
}

#[test]
fn fanout_distinguishes_expiry_from_cancellation_and_keeps_earlier_failure() {
    for (cancel, fail_first, expected) in [
        (false, false, Error::Timeout),
        (true, false, Error::Cancelled),
        (false, true, Error::Handler),
    ] {
        let host = create(
            br#"{"tenant":"local","source":"worker","deadline_ms":1000,
            "contracts":[{"name":"event","version":1,"endpoint":"first"},{"name":"event","version":1,"endpoint":"second"}]}"#,
        );
        let id = submit(
            host,
            br#"{"name":"event","version":1,"payload":null,"publish":true}"#,
        );
        let first = wait(|| raddle_v1_take(host));
        assert!(first > 0);
        let blocked = if fail_first {
            assert_eq!(complete(host, first, Error::Handler as i32, &[]), 0);
            wait(|| raddle_v1_take(host))
        } else {
            first
        };
        assert!(blocked > 0);
        if cancel {
            assert_eq!(raddle_v1_cancel(host, id), 0);
        }
        assert_eq!(
            wait(|| read(raddle_v1_result, host, id, &mut [])),
            expected as i64
        );
        assert_eq!(raddle_v1_take(host), Error::Pending as i64);
        assert_eq!(raddle_v1_release(host, id), 0);
        assert_eq!(raddle_v1_close(host), Error::Busy as i64);
        assert_eq!(complete(host, blocked, 0, &[]), Error::Cancelled as i64);
        assert_eq!(raddle_v1_close(host), 0);
    }
}

#[test]
fn registration_and_admission_are_bounded_and_exact() {
    for (name, version, error) in [
        ("Bad", 2, Error::Invalid),
        ("ok", 0, Error::Invalid),
        ("orders.create", 1, Error::Duplicate),
    ] {
        let mut config: Value = serde_json::from_slice(CONFIG).unwrap();
        config["contracts"][1] = json!({"name":name,"version":version});
        assert_eq!(create(&serde_json::to_vec(&config).unwrap()), error as i64);
    }
    // SAFETY: null with zero bytes is explicitly supported.
    let empty = unsafe { raddle_v1_create(ptr::null(), 0) };
    assert_eq!(empty, Error::Invalid as i64);
    let host = create(CONFIG);
    assert!(host > 0);
    assert_eq!(submit(host, b"{"), Error::Invalid as i64);
    assert_eq!(
        submit(host, br#"{"name":"orders.create","version":0,"payload":1}"#),
        Error::Invalid as i64
    );
    let missing = submit(host, br#"{"name":"orders.create","version":3,"payload":1}"#);
    assert_eq!(
        wait(|| read(raddle_v1_result, host, missing, &mut [])),
        Error::NoRoute as i64
    );
    assert_eq!(raddle_v1_release(host, missing), 0);
    let ids: Vec<_> = (0..DEFAULT_CONCURRENCY)
        .map(|_| submit(host, SEND))
        .collect();
    assert!(ids.iter().all(|&id| id > 0));
    assert_eq!(submit(host, SEND), Error::Full as i64);
    for id in ids {
        assert_eq!(raddle_v1_release(host, id), 0);
    }
    assert_eq!(raddle_v1_close(host), 0);
}

#[test]
fn inline_send_waits_for_completion_and_reports_failures() {
    let host = create(CONFIG);
    for status in [0, Error::Handler as i32, Error::Cancelled as i32] {
        let mut input = SEND.to_vec();
        let id = submit(host, &input);
        input.fill(0);
        assert_eq!(wait(|| raddle_v1_take(host)), id);
        let value: Value = serde_json::from_slice(&body(raddle_v1_delivery, host, id)).unwrap();
        assert_eq!(value["envelope"]["payload"]["id"], 5);
        assert_eq!(
            read(raddle_v1_result, host, id, &mut []),
            Error::Pending as i64
        );
        assert_eq!(complete(host, id, 0, b"{"), Error::Invalid as i64);
        assert_eq!(complete(host, id, status, &[]), 0);
        assert_eq!(complete(host, id, status, &[]), Error::Stale as i64);
        assert_eq!(
            wait(|| read(raddle_v1_result, host, id, &mut [])),
            i64::from(status)
        );
        assert_eq!(raddle_v1_release(host, id), 0);
        assert_eq!(raddle_v1_release(host, id), Error::Stale as i64);
    }
    assert_eq!(raddle_v1_close(host), 0);
}

#[test]
fn concurrent_replies_follow_their_request_and_exact_expected_version() {
    let host = create(CONFIG);
    let request = br#"{"name":"orders.create","version":2,"payload":"a\u0000b","reply":{"name":"orders.created","version":2}}"#;
    let ids = [
        submit(host, request),
        submit(host, request),
        submit(host, request),
    ];
    let mut claims = Vec::new();
    for _ in ids {
        let id = wait(|| raddle_v1_take(host));
        assert!(ids.contains(&id));
        let frame: Value = serde_json::from_slice(&body(raddle_v1_delivery, host, id)).unwrap();
        assert_eq!(frame["reply"]["version"], 2);
        assert_eq!(frame["envelope"]["payload"], "a\0b");
        claims.push((id, frame["envelope"]["id"].clone()));
    }
    for (id, _) in claims.iter().rev() {
        let reply =
            json!({"name":"orders.created","version":if *id == ids[0] {1} else {2},"payload":id});
        assert_eq!(
            complete(host, *id, 0, &serde_json::to_vec(&reply).unwrap()),
            0
        );
    }
    for (id, request_id) in claims {
        if id == ids[0] {
            assert_eq!(
                wait(|| read(raddle_v1_result, host, id, &mut [])),
                Error::Reply as i64
            );
        } else {
            let reply = Envelope::from_slice(&body(raddle_v1_result, host, id), Default::default())
                .unwrap();
            assert_eq!(reply.correlation_id(), reply.causation_id());
            assert_eq!(reply.correlation_id().unwrap().to_string(), request_id);
            assert_eq!(reply.plaintext_payload().unwrap(), &json!(id));
        }
        assert_eq!(raddle_v1_release(host, id), 0);
    }
    assert_eq!(raddle_v1_close(host), 0);
}

#[test]
fn cancellation_and_abandonment_hold_claims_until_handler_exit() {
    let host = create(CONFIG);
    let other = create(CONFIG);
    let id = submit(host, SEND);
    assert_eq!(wait(|| raddle_v1_take(host)), id);
    assert_eq!(complete(other, id, 0, &[]), Error::Stale as i64);
    assert_eq!(raddle_v1_cancel(host, id), 0);
    assert_eq!(
        wait(|| read(raddle_v1_result, host, id, &mut [])),
        Error::Cancelled as i64
    );
    assert_eq!(raddle_v1_release(host, id), 0);
    let abandoned = submit(host, SEND);
    assert_eq!(wait(|| raddle_v1_take(host)), abandoned);
    assert_eq!(raddle_v1_release(host, abandoned), 0);
    let stopped = submit(host, SEND);
    assert_eq!(wait(|| raddle_v1_take(host)), stopped);
    assert_eq!(raddle_v1_stop(host), 0);
    assert_eq!(raddle_v1_close(host), Error::Busy as i64);
    assert_eq!(submit(host, SEND), Error::Closed as i64);
    assert_eq!(raddle_v1_take(host), Error::Closed as i64);
    assert_eq!(
        read(raddle_v1_result, host, stopped, &mut []),
        Error::Cancelled as i64
    );
    assert_eq!(raddle_v1_release(host, stopped), 0);
    for claim in [id, abandoned, stopped] {
        assert_eq!(
            read(raddle_v1_delivery, host, claim, &mut []),
            Error::Cancelled as i64
        );
        assert_eq!(complete(host, claim, -8, &[]), Error::Cancelled as i64);
    }
    assert_eq!(raddle_v1_close(host), 0);
    assert_eq!(raddle_v1_take(host), Error::Stale as i64);
    assert_eq!(raddle_v1_close(other), 0);
}
