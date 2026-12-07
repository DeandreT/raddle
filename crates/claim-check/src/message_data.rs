//! Native read-side mapping of MassTransit MessageData representations.

use std::{
    io::{self, Read},
    path::Path,
};

use base64::{Engine, engine::general_purpose::STANDARD};
use cap_fs_ext::{DirExt, FollowSymlinks, OpenOptionsFollowExt};
use cap_std::{
    ambient_authority,
    fs::{Dir, OpenOptions},
};
use flate2::read::MultiGzDecoder;
use percent_encoding::percent_decode_str;
use serde_json::Value;
use url::Url;

use crate::Error;

#[cfg(feature = "s3")]
pub use crate::s3::SharedS3;

/// An application-selected inbound repository, independent of message metadata.
pub enum Repository<'a> {
    /// Interprets `urn:file` keys within a configured filesystem root or S3 bucket.
    FileKey,
    /// Recognizes only the configured HTTPS blob host and container.
    Blob {
        /// Exact trusted blob storage hostname.
        host: &'a str,
        /// Exact trusted container.
        container: &'a str,
    },
}

/// How to interpret an ordinary JSON string without a MessageData wrapper.
pub enum Plain {
    /// Interpret the string as UTF-8 text.
    Text,
    /// Interpret the string as standard base64.
    Binary,
}

/// A decoded inbound field. External keys are never treated as URLs to fetch.
pub enum MessageData {
    /// Null or an empty reference object.
    Empty,
    /// Materialized inline bytes within the configured bound.
    Inline(Vec<u8>),
    /// A key for the already configured repository.
    External(Reference),
}

/// A relative repository key, with no authority to access multiple stores.
pub struct Reference {
    key: String,
    file_key: bool,
}

impl Reference {
    /// Path within the configured repository. Does not include credentials,
    /// scheme, bucket, container or query string.
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Materializes bytes from an already authorized lookup. Both the stored
    /// representation and gzip expansion must fit `max_bytes`.
    pub fn read(&self, source: impl Read, max_bytes: usize) -> Result<Vec<u8>, Error> {
        validate_limit(max_bytes)?;
        let stored = read_bounded(source, max_bytes, Error::Uncertain)?;
        self.materialize(stored, max_bytes)
    }

    pub(crate) fn file_key(&self) -> Option<&str> {
        self.file_key.then_some(self.key())
    }

    pub(crate) fn materialize(&self, stored: Vec<u8>, max_bytes: usize) -> Result<Vec<u8>, Error> {
        if stored.len() > max_bytes {
            return Err(Error::Rejected);
        }
        if self
            .key
            .get(self.key.len().saturating_sub(3)..)
            .is_some_and(|suffix| suffix.eq_ignore_ascii_case(".gz"))
        {
            read_bounded(
                MultiGzDecoder::new(stored.as_slice()),
                max_bytes,
                Error::Corrupt,
            )
        } else {
            Ok(stored)
        }
    }
}

/// A read-only capability on a configured tenant's shared local repository.
pub struct SharedFilesystem(Dir);

impl SharedFilesystem {
    /// Opens the tenant's existing root directory. Provision and permission
    /// the repository independently before receiving foreign references.
    pub fn open(root: impl AsRef<Path>) -> Result<Self, Error> {
        Ok(Self(
            Dir::open_ambient_dir(root, ambient_authority()).map_err(io_error)?,
        ))
    }

    /// Resolves a `urn:file` key without following symlinks at any level.
    /// Call on a blocking executor when used by an async receiver.
    pub fn load(&self, reference: &Reference, max_bytes: usize) -> Result<Vec<u8>, Error> {
        validate_limit(max_bytes)?;
        let mut path = reference
            .file_key()
            .ok_or(Error::Rejected)?
            .split('/')
            .peekable();
        let mut directory = self.0.try_clone().map_err(io_error)?;
        while let Some(segment) = path.next() {
            if path.peek().is_none() {
                let mut options = OpenOptions::new();
                options.read(true).follow(FollowSymlinks::No);
                if !directory
                    .symlink_metadata(segment)
                    .map_err(io_error)?
                    .is_file()
                {
                    return Err(Error::Rejected);
                }
                let file = directory.open_with(segment, &options).map_err(io_error)?;
                return reference.read(file, max_bytes);
            }
            directory = directory.open_dir_nofollow(segment).map_err(io_error)?;
        }
        Err(Error::Invalid)
    }
}

/// Decodes a selected inbound property. Inline text wins over inline base64,
/// and either wins over a reference. Reference resolution never uses a
/// hostname, container or native Raddle claim token supplied by the sender.
pub fn decode(
    value: &Value,
    plain: Plain,
    repository: Repository<'_>,
    max_bytes: usize,
) -> Result<MessageData, Error> {
    validate_limit(max_bytes)?;
    let inline = match value {
        Value::Null => return Ok(MessageData::Empty),
        Value::String(value) => match plain {
            Plain::Text => text(value, max_bytes)?,
            Plain::Binary => base64(value, max_bytes)?,
        },
        Value::Object(object) => {
            let mut text_field = None;
            let mut bytes_field = None;
            let mut address = None;
            for (name, value) in object {
                let field = if name.eq_ignore_ascii_case("text") {
                    &mut text_field
                } else if name.eq_ignore_ascii_case("data") {
                    &mut bytes_field
                } else if name.eq_ignore_ascii_case("data-ref") {
                    &mut address
                } else {
                    continue;
                };
                if field.replace(value).is_some() {
                    return Err(Error::Invalid);
                }
            }
            if let Some(value) = field_string(text_field)? {
                text(value, max_bytes)?
            } else if let Some(value) = field_string(bytes_field)? {
                base64(value, max_bytes)?
            } else if let Some(address) = field_string(address)? {
                return map_address(address, repository).map(MessageData::External);
            } else {
                return Ok(MessageData::Empty);
            }
        }
        _ => return Err(Error::Invalid),
    };
    Ok(MessageData::Inline(inline))
}

fn field_string(field: Option<&Value>) -> Result<Option<&str>, Error> {
    match field {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value)),
        _ => Err(Error::Invalid),
    }
}

fn map_address(address: &str, repository: Repository<'_>) -> Result<Reference, Error> {
    if address.is_empty() || address.len() > 4096 || address.chars().any(char::is_control) {
        return Err(Error::Invalid);
    }
    let url = Url::parse(address).map_err(|_| Error::Invalid)?;
    let (path, file_key) = match repository {
        Repository::FileKey
            if url.scheme() == "urn" && url.query().is_none() && url.fragment().is_none() =>
        {
            let (label, body) = url.path().split_once(':').ok_or(Error::Rejected)?;
            if !label.eq_ignore_ascii_case("file") {
                return Err(Error::Rejected);
            }
            (body.replace(':', "/"), true)
        }
        Repository::Blob { host, container }
            if url.scheme() == "https"
                && url.host_str() == Some(host)
                && url.username().is_empty()
                && url.password().is_none()
                && url.port().is_none()
                && url.fragment().is_none() =>
        {
            let (scope, blob) = url
                .path()
                .trim_start_matches('/')
                .split_once('/')
                .ok_or(Error::Rejected)?;
            if scope != container {
                return Err(Error::Rejected);
            }
            (blob.to_owned(), false)
        }
        _ => return Err(Error::Rejected),
    };
    let key = percent_decode_str(&path)
        .decode_utf8()
        .map_err(|_| Error::Invalid)?
        .into_owned();
    if key
        .split('/')
        .any(|segment| segment.is_empty() || segment == "." || segment == "..")
        || key.contains('\\')
        || (file_key && key.contains(':'))
        || key.chars().any(char::is_control)
    {
        return Err(Error::Rejected);
    }
    Ok(Reference { key, file_key })
}

pub(crate) fn validate_limit(max_bytes: usize) -> Result<(), Error> {
    if !(1..=64 * 1024 * 1024).contains(&max_bytes) {
        return Err(Error::Invalid);
    }
    Ok(())
}

fn text(value: &str, max_bytes: usize) -> Result<Vec<u8>, Error> {
    if value.len() > max_bytes {
        return Err(Error::Rejected);
    }
    Ok(value.as_bytes().to_vec())
}

fn base64(value: &str, max_bytes: usize) -> Result<Vec<u8>, Error> {
    if value.len() > max_bytes.div_ceil(3) * 4 {
        return Err(Error::Rejected);
    }
    let bytes = STANDARD.decode(value).map_err(|_| Error::Invalid)?;
    if bytes.len() > max_bytes {
        return Err(Error::Rejected);
    }
    Ok(bytes)
}

fn read_bounded(source: impl Read, limit: usize, read_failure: Error) -> Result<Vec<u8>, Error> {
    let mut bytes = Vec::new();
    source
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| read_failure)?;
    if bytes.len() > limit {
        return Err(Error::Rejected);
    }
    Ok(bytes)
}

fn io_error(error: io::Error) -> Error {
    match error.kind() {
        io::ErrorKind::NotFound => Error::Missing,
        io::ErrorKind::PermissionDenied | io::ErrorKind::InvalidInput => Error::Rejected,
        _ => Error::Uncertain,
    }
}
