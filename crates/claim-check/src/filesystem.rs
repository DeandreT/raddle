use std::io::{self, Read, Write};
use std::path::Path;
use std::sync::Arc;

use cap_fs_ext::{DirExt, FollowSymlinks, OpenOptionsFollowExt};
use cap_std::ambient_authority;
use cap_std::fs::{Dir, OpenOptions, ReadDir};
use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::token::{Record, expires};
use crate::{Authority, Error, Payload, Put, Store, Tenant, Token};

mod mime_sidecar;

/// A capability-relative local store. Use an application-owned directory on a
/// local filesystem with atomic hard links; configure filesystem permissions
/// to keep untrusted local processes out of the store.
#[derive(Clone)]
pub struct Filesystem {
    root: Arc<Dir>,
    authority: Authority,
    mime_sidecar: bool,
}

impl Filesystem {
    /// Opens an existing root. The capability stays tied to the opened directory.
    /// Reopen with the same authority to load previously issued tokens.
    pub fn open(root: impl AsRef<Path>, authority: Authority) -> Result<Self, Error> {
        let root = Dir::open_ambient_dir(root, ambient_authority()).map_err(io_error)?;
        Ok(Self {
            root: Arc::new(root),
            authority,
            mime_sidecar: false,
        })
    }

    /// Writes the payload and MIME sidecar as two files in an atomically
    /// published object directory. Both filesystem layouts remain readable
    /// and share the same tenant and token identity.
    pub fn open_with_mime_sidecar(
        root: impl AsRef<Path>,
        authority: Authority,
    ) -> Result<Self, Error> {
        let mut store = Self::open(root, authority)?;
        store.mime_sidecar = true;
        Ok(store)
    }

    /// Starts an explicit cleanup scan for one trusted tenant. Grace policy
    /// belongs to the application. A scan never deletes a live object.
    ///
    /// Opening and advancing a scan are synchronous filesystem operations.
    pub fn sweep(&self, tenant: &Tenant, cutoff: DateTime<Utc>) -> Result<Sweep, Error> {
        if cutoff > Utc::now() {
            return Err(Error::Invalid);
        }
        let namespace = self.authority.namespace(tenant)?;
        let scan = match self.root.open_dir_nofollow(namespace) {
            Ok(dir) => {
                let entries = dir.entries().map_err(io_error)?;
                Some((dir, entries))
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(io_error(error)),
        };
        Ok(Sweep {
            scan,
            cutoff: cutoff.timestamp_millis(),
        })
    }
}

impl Store for Filesystem {
    async fn put(&self, tenant: &Tenant, put: Put<'_>) -> Result<Token, Error> {
        let (token, record) = self.authority.issue(tenant, put)?;
        let namespace = self.authority.namespace(tenant)?;
        let name = token.name(&record);
        let root = Arc::clone(&self.root);
        let bytes = put.bytes.to_vec();
        let mime_sidecar = self.mime_sidecar;
        tokio::task::spawn_blocking(move || {
            match root.create_dir(&namespace) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(io_error(error)),
            }
            let dir = root.open_dir_nofollow(&namespace).map_err(io_error)?;
            sync_directory(&root)?;
            let temp = format!(".part-{}", Uuid::new_v4().simple());
            if mime_sidecar {
                mime_sidecar::write(&dir, &temp, &name, &record, &bytes)?;
            } else {
                write_object(&dir, &temp, &name, &record, &bytes)?;
            }
            Ok(token)
        })
        .await
        .map_err(|_| Error::Uncertain)?
    }

    async fn load(&self, tenant: &Tenant, token: &Token) -> Result<Payload, Error> {
        let record = self.authority.verify(tenant, token)?;
        let namespace = self.authority.namespace(tenant)?;
        let name = token.name(&record);
        let root = Arc::clone(&self.root);
        tokio::task::spawn_blocking(move || {
            let dir = root
                .open_dir_nofollow(namespace)
                .map_err(|error| match io_error(error) {
                    Error::Missing => record.missing(),
                    error => error,
                })?;
            read_object(&dir, &name, record)
        })
        .await
        .map_err(|_| Error::Uncertain)?
    }

    async fn delete(&self, tenant: &Tenant, token: &Token) -> Result<(), Error> {
        let record = self.authority.verify(tenant, token)?;
        let namespace = self.authority.namespace(tenant)?;
        let name = token.name(&record);
        let root = Arc::clone(&self.root);
        tokio::task::spawn_blocking(move || {
            let dir = match root.open_dir_nofollow(namespace) {
                Ok(dir) => dir,
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
                Err(error) => return Err(io_error(error)),
            };
            remove_object_if_present(&dir, &name)?;
            sync_directory(&dir)
        })
        .await
        .map_err(|_| Error::Uncertain)?
    }
}

fn write_object(
    dir: &Dir,
    temp: &str,
    name: &str,
    record: &Record,
    bytes: &[u8],
) -> Result<(), Error> {
    // Take a shared namespace lock before creating the staging file. A
    // sweeper takes that same lock exclusively before unlinking part files.
    let gate = staging_gate(dir)?;
    gate.lock_shared().map_err(io_error)?;
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    let mut file = dir.open_with(temp, &options).map_err(io_error)?;
    let result = (|| {
        let mime = record.content_type.as_bytes();
        let length = u16::try_from(mime.len()).map_err(|_| Error::Invalid)?;
        file.write_all(&length.to_be_bytes()).map_err(io_error)?;
        file.write_all(mime).map_err(io_error)?;
        file.write_all(bytes).map_err(io_error)?;
        file.sync_all().map_err(io_error)?;
        drop(file);
        match dir.hard_link(temp, dir, name) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                let copy = read_stored(dir, name, record)?;
                if copy == bytes {
                    Ok(())
                } else {
                    Err(Error::Corrupt)
                }
            }
            Err(error) => Err(io_error(error)),
        }?;
        sync_directory(dir)
    })();
    // Only this operation owns the temporary name. The final file is
    // immutable and is never removed as compensation for a failed write.
    let cleanup = remove_if_present(dir, temp);
    result.and(cleanup.map(|_| ()))
}

fn read_object(dir: &Dir, name: &str, record: Record) -> Result<Payload, Error> {
    let bytes = read_stored(dir, name, &record).map_err(|error| {
        if error == Error::Missing {
            record.missing()
        } else {
            error
        }
    })?;
    record.payload(bytes)
}

fn read_stored(dir: &Dir, name: &str, record: &Record) -> Result<Vec<u8>, Error> {
    if dir.symlink_metadata(name).map_err(io_error)?.is_dir() {
        mime_sidecar::read(dir, name, record)
    } else {
        read_frame(dir, name, record)
    }
}

fn remove_object_if_present(dir: &Dir, name: &str) -> Result<bool, Error> {
    match dir.symlink_metadata(name) {
        Ok(metadata) if metadata.is_dir() => mime_sidecar::remove_object(dir, name),
        Ok(_) => remove_if_present(dir, name),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(io_error(error)),
    }
}

fn staging_gate(dir: &Dir) -> Result<std::fs::File, Error> {
    let mut options = OpenOptions::new();
    options
        .read(true)
        .write(true)
        .create(true)
        .follow(FollowSymlinks::No);
    let file = dir.open_with(".staging-lock", &options).map_err(io_error)?;
    if !file.metadata().map_err(io_error)?.is_file() {
        return Err(Error::Rejected);
    }
    Ok(file.into_std())
}

fn read_frame(dir: &Dir, name: &str, record: &Record) -> Result<Vec<u8>, Error> {
    let mut options = OpenOptions::new();
    options.read(true).follow(FollowSymlinks::No);
    let mut file = dir.open_with(name, &options).map_err(io_error)?;
    let metadata = file.metadata().map_err(io_error)?;
    if !metadata.is_file()
        || metadata.len() != (2 + record.content_type.len() + record.length) as u64
    {
        return Err(Error::Corrupt);
    }
    let mut size = [0; 2];
    file.read_exact(&mut size).map_err(frame_error)?;
    if usize::from(u16::from_be_bytes(size)) != record.content_type.len() {
        return Err(Error::Corrupt);
    }
    let mut mime = vec![0; record.content_type.len()];
    file.read_exact(&mut mime).map_err(frame_error)?;
    if mime != record.content_type.as_bytes() {
        return Err(Error::Corrupt);
    }
    let mut body = Vec::with_capacity(record.length);
    file.take((record.length + 1) as u64)
        .read_to_end(&mut body)
        .map_err(frame_error)?;
    if body.len() != record.length {
        return Err(Error::Corrupt);
    }
    Ok(body)
}

fn frame_error(error: io::Error) -> Error {
    if error.kind() == io::ErrorKind::UnexpectedEof {
        Error::Corrupt
    } else {
        io_error(error)
    }
}

fn remove_if_present(dir: &Dir, name: &str) -> Result<bool, Error> {
    match dir.remove_file(name) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(io_error(error)),
    }
}

#[cfg(unix)]
fn sync_directory(dir: &Dir) -> Result<(), Error> {
    dir.open(".")
        .and_then(|file| file.sync_all())
        .map_err(io_error)
}

#[cfg(not(unix))]
fn sync_directory(_: &Dir) -> Result<(), Error> {
    Ok(())
}

fn io_error(error: io::Error) -> Error {
    match error.kind() {
        io::ErrorKind::NotFound => Error::Missing,
        io::ErrorKind::PermissionDenied | io::ErrorKind::InvalidInput => Error::Rejected,
        _ => Error::Uncertain,
    }
}

/// Capability-relative expiration scan, retaining its directory cursor between batches.
pub struct Sweep {
    scan: Option<(Dir, ReadDir)>,
    cutoff: i64,
}

/// Observed results of a bounded cleanup step.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SweepProgress {
    /// Count of directory entries inspected, including skips.
    pub scanned: usize,
    /// Number of expired finalized objects or abandoned staging files removed.
    pub removed: usize,
    /// Reached the end of this scan.
    pub complete: bool,
}

impl Sweep {
    /// Inspects at most `max_entries` names (1–4096), even with no expired objects.
    pub fn step(&mut self, max_entries: usize) -> Result<SweepProgress, Error> {
        if !(1..=4096).contains(&max_entries) {
            return Err(Error::Invalid);
        }
        let mut progress = SweepProgress {
            scanned: 0,
            removed: 0,
            complete: self.scan.is_none(),
        };
        let Some((dir, entries)) = &mut self.scan else {
            return Ok(progress);
        };
        for _ in 0..max_entries {
            let Some(entry) = entries.next() else {
                progress.complete = true;
                break;
            };
            let entry = entry.map_err(io_error)?;
            progress.scanned += 1;
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            if expires(name).is_some_and(|expires| expires < self.cutoff) {
                progress.removed += usize::from(remove_object_if_present(dir, name)?);
            } else if part_name(name) {
                let gate = staging_gate(dir)?;
                match gate.try_lock() {
                    Ok(()) => {
                        progress.removed += usize::from(mime_sidecar::remove_staged(dir, name)?);
                    }
                    Err(std::fs::TryLockError::WouldBlock) => {}
                    Err(std::fs::TryLockError::Error(error)) => return Err(io_error(error)),
                }
            }
        }
        if progress.removed > 0 {
            sync_directory(dir)?;
        }
        if progress.complete {
            self.scan = None;
        }
        Ok(progress)
    }
}

fn part_name(name: &str) -> bool {
    name.strip_prefix(".part-")
        .is_some_and(|id| id.len() == 32 && id.bytes().all(|byte| byte.is_ascii_hexdigit()))
}
