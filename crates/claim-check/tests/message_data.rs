//! Native MessageData mapping and bounded local repository materialization.
#![cfg(feature = "message-data")]
#![allow(clippy::unwrap_used)]

use std::{fs, io::Write};

use flate2::{Compression, write::GzEncoder};
use raddle_claim_check::{
    Error,
    message_data::{MessageData, Plain, Repository, SharedFilesystem, decode},
};
use serde_json::json;

#[test]
fn inline_forms_preempt_unavailable_references() {
    let value = json!({"DATA-REF": "urn:msgdata:remote-only", "data": "bGF0ZXI=", "TEXT": "café"});
    let MessageData::Inline(text) = decode(&value, Plain::Text, Repository::FileKey, 16).unwrap()
    else {
        panic!("expected inline text");
    };
    assert_eq!(text, "café".as_bytes());
    let value = json!({"data-ref": "urn:msgdata:remote-only", "data": "AAEC/w=="});
    let MessageData::Inline(bytes) = decode(&value, Plain::Text, Repository::FileKey, 4).unwrap()
    else {
        panic!("expected inline bytes");
    };
    assert_eq!(bytes, [0, 1, 2, 255]);
    assert!(matches!(
        decode(&value, Plain::Text, Repository::FileKey, 3),
        Err(Error::Rejected)
    ));
    assert!(matches!(
        decode(&json!(null), Plain::Text, Repository::FileKey, 8),
        Ok(MessageData::Empty)
    ));
    let MessageData::Inline(plain) =
        decode(&json!("AAEC/w=="), Plain::Binary, Repository::FileKey, 4).unwrap()
    else {
        panic!("expected plain base64");
    };
    assert_eq!(plain, bytes);
    assert!(matches!(
        decode(
            &json!({"data-ref":"urn:msgdata:remote-only"}),
            Plain::Text,
            Repository::FileKey,
            8
        ),
        Err(Error::Rejected)
    ));
}

#[test]
fn actual_shared_file_and_bound_azure_key_do_not_use_sender_authority() {
    let directory = tempfile::tempdir().unwrap();
    let share = directory.path().join("one");
    fs::create_dir_all(share.join("2026-08-22")).unwrap();
    let binary = b"\0original\xff";
    fs::write(share.join("2026-08-22/Payload"), binary).unwrap();
    let filesystem = SharedFilesystem::open(&share).unwrap();
    let value = json!({"data-ref":"urn:file:2026-08-22:Payload"});
    let MessageData::External(reference) =
        decode(&value, Plain::Binary, Repository::FileKey, 64).unwrap()
    else {
        panic!("expected a reference");
    };
    assert_eq!(reference.key(), "2026-08-22/Payload");
    assert_eq!(filesystem.load(&reference, 64).unwrap(), binary);
    assert_eq!(filesystem.load(&reference, 1), Err(Error::Rejected));
    assert!(matches!(
        decode(
            &json!({"data-ref":"urn:file:%2e%2e:outside"}),
            Plain::Binary,
            Repository::FileKey,
            64
        ),
        Err(Error::Rejected)
    ));
    #[cfg(unix)]
    {
        let outside = directory.path().join("other");
        fs::create_dir(&outside).unwrap();
        fs::write(outside.join("payload"), binary).unwrap();
        std::os::unix::fs::symlink(outside, share.join("alias")).unwrap();
        let MessageData::External(link) = decode(
            &json!({"data-ref":"urn:file:alias:payload"}),
            Plain::Binary,
            Repository::FileKey,
            64,
        )
        .unwrap() else {
            panic!("expected a reference");
        };
        assert!(filesystem.load(&link, 64).is_err());
    }
    let blob = || Repository::Blob {
        host: "tenant.blob.core.windows.net",
        container: "data",
    };
    let MessageData::External(reference) = decode(
        &json!({"data-ref":"https://tenant.blob.core.windows.net/data/order%20doc.GZ?ignored=value"}),
        Plain::Binary, blob(), 128,
    ).unwrap() else { panic!("expected a blob reference"); };
    assert_eq!(reference.key(), "order doc.GZ");
    assert_eq!(filesystem.load(&reference, 64), Err(Error::Rejected));
    let expected = b"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(expected).unwrap();
    let bytes = encoder.finish().unwrap();
    assert_eq!(reference.read(bytes.as_slice(), 128).unwrap(), expected);
    assert_eq!(reference.read(bytes.as_slice(), 32), Err(Error::Rejected));
    assert_eq!(reference.read(binary.as_slice(), 128), Err(Error::Corrupt));
    for address in [
        "https://other.blob.core.windows.net/data/item",
        "https://tenant.blob.core.windows.net/other/item",
        "https://tenant.blob.core.windows.net/data",
    ] {
        assert!(matches!(
            decode(&json!({"data-ref":address}), Plain::Binary, blob(), 128),
            Err(Error::Rejected)
        ));
    }
}
