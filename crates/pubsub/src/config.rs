use tonic::metadata::AsciiMetadataValue;

pub(crate) const NATIVE_CONTENT_TYPE: &str = "application/vnd.raddle.envelope+json";

pub(crate) fn bounded_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 128 && id.bytes().all(|byte| byte.is_ascii_graphic())
}

pub(crate) fn valid_resource(resource: &str, collection: &str) -> bool {
    let mut segments = resource.split('/');
    match (
        segments.next(),
        segments.next(),
        segments.next(),
        segments.next(),
        segments.next(),
    ) {
        (Some("projects"), Some(project), Some(kind), Some(name), None) => {
            kind == collection
                && !project.is_empty()
                && project.len() <= 128
                && project
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b':'))
                && (3..=255).contains(&name.len())
                && name.as_bytes()[0].is_ascii_alphabetic()
                && !name.starts_with("goog")
                && name.bytes().all(|byte| {
                    byte.is_ascii_alphanumeric()
                        || matches!(byte, b'-' | b'_' | b'.' | b'~' | b'+' | b'%')
                })
        }
        _ => false,
    }
}

pub(crate) fn routing_metadata(field: &str, value: &str) -> Option<AsciiMetadataValue> {
    url::form_urlencoded::Serializer::new(String::new())
        .append_pair(field, value)
        .finish()
        .parse()
        .ok()
}
