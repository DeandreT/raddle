use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use sha2::{Digest, Sha256};

use crate::{ApiError, ErrorCode};

pub(crate) async fn conditional(response: Response, condition: Option<HeaderValue>) -> Response {
    match revalidate_json(response, condition.as_ref()).await {
        Ok(response) => response,
        Err(()) => ApiError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            ErrorCode::Internal,
            "conditional response exceeds configured bounds",
        )
        .into_response(),
    }
}

pub(crate) async fn revalidate_json<'a>(
    response: Response,
    conditions: impl IntoIterator<Item = &'a HeaderValue>,
) -> Result<Response, ()> {
    if response.status() != StatusCode::OK
        || response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            != Some("application/json")
    {
        return Ok(response);
    }
    let (mut parts, body) = response.into_parts();
    let bytes = tokio::time::timeout(
        Duration::from_secs(2),
        axum::body::to_bytes(body, 1_048_576),
    )
    .await
    .map_err(|_| ())?
    .map_err(|_| ())?;
    let digest = Sha256::digest(&bytes);
    let tag = format!("\"{digest:x}\"");
    let value = HeaderValue::from_str(&tag).map_err(|_| ())?;
    parts.headers.insert(header::ETAG, value);
    // Every reuse must revalidate through authentication and the application handler.
    parts.headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, no-cache"),
    );
    parts
        .headers
        .append(header::VARY, HeaderValue::from_static("Authorization"));
    let unchanged = conditions
        .into_iter()
        .filter_map(|header| header.to_str().ok())
        .any(|condition| {
            condition.trim() == "*"
                || condition.split(',').any(|candidate| {
                    let candidate = candidate.trim();
                    candidate.strip_prefix("W/").unwrap_or(candidate) == tag
                })
        });
    if unchanged {
        parts.status = StatusCode::NOT_MODIFIED;
        parts.headers.remove(header::CONTENT_TYPE);
        parts.headers.remove(header::CONTENT_LENGTH);
        parts.headers.remove(header::TRANSFER_ENCODING);
        Ok(Response::from_parts(parts, Body::empty()))
    } else {
        Ok(Response::from_parts(parts, Body::from(bytes)))
    }
}
