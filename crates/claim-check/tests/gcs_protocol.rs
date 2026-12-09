//! Google Storage JSON API request and error behavior on an owned loopback fixture.
#![cfg(feature = "gcs")]
#![allow(clippy::unwrap_used)]

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Router,
    body::Bytes,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode, header::CONTENT_TYPE},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use chrono::{TimeDelta, Utc};
use raddle_claim_check::{Authority, Error, Gcs, Put, Store, Tenant};
use uuid::Uuid;

#[derive(Default)]
struct Fixture {
    objects: HashMap<String, (Bytes, String)>,
    refuse_next_upload: bool,
}

type Shared = Arc<Mutex<Fixture>>;

async fn upload(
    State(state): State<Shared>,
    Path(bucket): Path<String>,
    Query(query): Query<HashMap<String, String>>,
    headers: HeaderMap,
    bytes: Bytes,
) -> StatusCode {
    assert_eq!(bucket, "claims");
    assert_eq!(
        query.get("uploadType").map(String::as_str),
        Some("multipart")
    );
    assert_eq!(
        query.get("ifGenerationMatch").map(String::as_str),
        Some("0")
    );
    let object = query["name"].clone();
    assert!(object.contains('/') && object.ends_with(".claim"));
    let mut state = state.lock().unwrap();
    if state.refuse_next_upload {
        state.refuse_next_upload = false;
        return StatusCode::SERVICE_UNAVAILABLE;
    }
    if state.objects.contains_key(&object) {
        return StatusCode::PRECONDITION_FAILED;
    }
    let boundary = headers[CONTENT_TYPE]
        .to_str()
        .unwrap()
        .strip_prefix("multipart/related; boundary=")
        .unwrap();
    let parts: Vec<_> = bytes.as_ref().split(|byte| *byte == b'\n').collect();
    assert_eq!(parts[0], format!("--{boundary}\r").as_bytes());
    let metadata: serde_json::Value = serde_json::from_slice(parts[3]).unwrap();
    let mime = metadata["contentType"].as_str().unwrap();
    assert_eq!(parts[5], format!("Content-Type: {mime}\r").as_bytes());
    assert_eq!(parts[8], format!("--{boundary}--\r").as_bytes());
    let payload = parts[7].strip_suffix(b"\r").unwrap();
    state
        .objects
        .insert(object, (Bytes::copy_from_slice(payload), mime.into()));
    StatusCode::OK
}

async fn download(
    State(state): State<Shared>,
    Path((bucket, name)): Path<(String, String)>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    assert_eq!(bucket, "claims");
    assert_eq!(query.get("alt").map(String::as_str), Some("media"));
    match state.lock().unwrap().objects.get(&name) {
        Some((bytes, mime)) => ([(CONTENT_TYPE, mime.clone())], bytes.clone()).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn remove(
    State(state): State<Shared>,
    Path((bucket, name)): Path<(String, String)>,
) -> StatusCode {
    assert_eq!(bucket, "claims");
    if state.lock().unwrap().objects.remove(&name).is_some() {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::NOT_FOUND
    }
}

#[tokio::test]
async fn two_clients_share_immutable_claims_and_handle_service_loss() {
    let state = Arc::new(Mutex::new(Fixture {
        refuse_next_upload: true,
        ..Fixture::default()
    }));
    let app = Router::new()
        .route("/upload/storage/v1/b/{bucket}/o", post(upload))
        .route(
            "/storage/v1/b/{bucket}/o/{name}",
            get(download).delete(remove),
        )
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let (shutdown, stop) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = stop.await;
            })
            .await
            .unwrap();
    });
    let authority = Authority::new(Uuid::new_v4(), [9; 32], 4096).unwrap();
    let new = || {
        Gcs::new(
            &endpoint,
            "claims",
            None,
            authority.clone(),
            Duration::from_secs(3),
        )
        .unwrap()
    };
    let first = new();
    let second = new();
    assert!(matches!(
        Gcs::new(
            "https://storage.googleapis.com",
            "claims",
            None,
            authority,
            Duration::from_secs(3)
        ),
        Err(Error::Invalid)
    ));
    let north = Tenant::new("north").unwrap();
    let south = Tenant::new("south").unwrap();
    let put = Put {
        id: Uuid::new_v4(),
        bytes: &[0, 255, 120, 13],
        content_type: "application/pdf",
        retain_until: Utc::now() + TimeDelta::hours(1),
    };
    assert_eq!(first.put(&north, put).await, Err(Error::Uncertain));
    let token = first.put(&north, put).await.unwrap();
    assert_eq!(second.put(&north, put).await.unwrap(), token);
    assert_eq!(state.lock().unwrap().objects.len(), 1);
    let actual = second.load(&north, &token).await.unwrap();
    assert_eq!(actual.bytes, put.bytes);
    assert_eq!(actual.content_type, put.content_type);
    assert!(matches!(
        second.load(&south, &token).await,
        Err(Error::Token)
    ));
    second.delete(&north, &token).await.unwrap();
    second.delete(&north, &token).await.unwrap();
    assert!(matches!(
        first.load(&north, &token).await,
        Err(Error::Missing)
    ));
    shutdown.send(()).unwrap();
    task.await.unwrap();
    assert_eq!(first.put(&north, put).await, Err(Error::Uncertain));
}
