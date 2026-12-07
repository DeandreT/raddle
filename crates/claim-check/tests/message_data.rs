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

#[cfg(feature = "s3")]
#[tokio::test]
#[ignore = "requires a task-owned loopback S3 fixture"]
async fn shared_s3_materializes_only_the_configured_repository() {
    use std::{net::SocketAddr, time::Duration};

    use aws_sdk_s3::{
        Client,
        config::{BehaviorVersion, Credentials, Region},
        primitives::ByteStream,
    };
    use raddle_claim_check::message_data::SharedS3;

    let address: SocketAddr = std::env::var("RADDLE_S3_PERSISTENCE_FIXTURE")
        .unwrap()
        .parse()
        .unwrap();
    assert!(address.ip().is_loopback());
    let client = Client::from_conf(
        aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .credentials_provider(Credentials::new(
                "fixture", "fixture", None, None, "fixture",
            ))
            .region(Region::new("us-east-1"))
            .force_path_style(true)
            .endpoint_url(format!("http://{address}"))
            .build(),
    );
    let bucket = format!("foreign-data-{}", uuid::Uuid::new_v4().simple());
    client.create_bucket().bucket(&bucket).send().await.unwrap();
    let expected = b"north payload\0\xff";
    let other = b"south payload";
    let expanded = [b'a'; 128];
    let mut gzip = GzEncoder::new(Vec::new(), Compression::default());
    gzip.write_all(&expanded).unwrap();
    let compressed = gzip.finish().unwrap();
    for (key, content) in [
        ("north/dated/MyFile", expected.to_vec()),
        ("south/dated/MyFile", other.to_vec()),
        ("north/dated/compressed.gz", compressed.clone()),
    ] {
        client
            .put_object()
            .bucket(&bucket)
            .key(key)
            .body(ByteStream::from(content))
            .send()
            .await
            .unwrap();
    }
    let north = SharedS3::new(client.clone(), &bucket, "north/", Duration::from_secs(5)).unwrap();
    let south = SharedS3::new(client.clone(), &bucket, "south/", Duration::from_secs(5)).unwrap();
    let read = |address: &str| {
        let MessageData::External(reference) = decode(
            &json!({"data-ref":address}),
            Plain::Binary,
            Repository::FileKey,
            1024,
        )
        .unwrap() else {
            panic!("expected external reference");
        };
        reference
    };
    let file = read("urn:file:dated:MyFile");
    assert_eq!(north.load(&file, 1024).await.unwrap(), expected);
    assert_eq!(south.load(&file, 1024).await.unwrap(), other);
    assert_eq!(north.load(&file, 1).await, Err(Error::Rejected));
    assert_eq!(
        north.load(&read("urn:file:dated:unavailable"), 1024).await,
        Err(Error::Missing)
    );
    let zipped = read("urn:file:dated:compressed.gz");
    assert_eq!(north.load(&zipped, 128).await.unwrap(), expanded);
    assert_eq!(
        north.load(&zipped, compressed.len()).await,
        Err(Error::Rejected)
    );

    let MessageData::External(blob) = decode(
        &json!({"data-ref":"https://app.example/container/dated/MyFile"}),
        Plain::Binary,
        Repository::Blob {
            host: "app.example",
            container: "container",
        },
        1024,
    )
    .unwrap() else {
        panic!("expected blob reference");
    };
    assert_eq!(north.load(&blob, 1024).await, Err(Error::Rejected));
    for key in [
        "north/dated/MyFile",
        "south/dated/MyFile",
        "north/dated/compressed.gz",
    ] {
        client
            .delete_object()
            .bucket(&bucket)
            .key(key)
            .send()
            .await
            .unwrap();
    }
    client.delete_bucket().bucket(&bucket).send().await.unwrap();
}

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
