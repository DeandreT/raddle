use std::io::{self, Read, Write};

use cap_fs_ext::{DirExt, FollowSymlinks, OpenOptionsFollowExt};
use cap_std::fs::{Dir, OpenOptions};
use uuid::Uuid;

use super::{Record, io_error, read_stored, remove_if_present, staging_gate, sync_directory};
use crate::Error;

const PAYLOAD: &str = "payload";
const MIME: &str = "content-type";

pub(super) fn write(
    parent: &Dir,
    staging: &str,
    name: &str,
    record: &Record,
    bytes: &[u8],
) -> Result<(), Error> {
    let gate = staging_gate(parent)?;
    gate.lock_shared().map_err(io_error)?;
    parent.create_dir(staging).map_err(io_error)?;
    let result = (|| {
        let staged = parent.open_dir_nofollow(staging).map_err(io_error)?;
        write_part(&staged, MIME, record.content_type.as_bytes())?;
        write_part(&staged, PAYLOAD, bytes)?;
        sync_directory(&staged)?;
        drop(staged);
        // The final name appears only after both files are synced. A
        // successfully published object directory is never empty.
        match parent.rename(staging, parent, name) {
            Ok(()) => {}
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::AlreadyExists
                        | io::ErrorKind::DirectoryNotEmpty
                        | io::ErrorKind::NotADirectory
                        | io::ErrorKind::IsADirectory
                ) =>
            {
                if read_stored(parent, name, record)? != bytes {
                    return Err(Error::Corrupt);
                }
            }
            Err(error) => return Err(io_error(error)),
        }
        sync_directory(parent)
    })();
    let cleaned = remove_staged(parent, staging);
    result.and(cleaned.map(|_| ()))
}

pub(super) fn read(parent: &Dir, name: &str, record: &Record) -> Result<Vec<u8>, Error> {
    let object = parent.open_dir_nofollow(name).map_err(io_error)?;
    let mime = read_part(&object, MIME, record.content_type.len())?;
    if mime != record.content_type.as_bytes() {
        return Err(Error::Corrupt);
    }
    read_part(&object, PAYLOAD, record.length)
}

pub(super) fn remove_object(parent: &Dir, name: &str) -> Result<bool, Error> {
    let gate = staging_gate(parent)?;
    gate.lock_shared().map_err(io_error)?;
    let hidden = format!(".part-{}", Uuid::new_v4().simple());
    match parent.rename(name, parent, &hidden) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(io_error(error)),
    }
    // Hide the complete directory before removing either member so a retry
    // cannot mistake a partly erased object for a live one.
    sync_directory(parent)?;
    remove_staged(parent, &hidden)
}

pub(super) fn remove_staged(parent: &Dir, name: &str) -> Result<bool, Error> {
    match parent.symlink_metadata(name) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(io_error(error)),
        Ok(metadata) if !metadata.is_dir() => return remove_if_present(parent, name),
        Ok(_) => {}
    }
    let staged = parent.open_dir_nofollow(name).map_err(io_error)?;
    remove_if_present(&staged, MIME)?;
    remove_if_present(&staged, PAYLOAD)?;
    drop(staged);
    parent.remove_dir(name).map_err(io_error)?;
    Ok(true)
}

fn write_part(dir: &Dir, name: &str, bytes: &[u8]) -> Result<(), Error> {
    let mut options = OpenOptions::new();
    options
        .write(true)
        .create_new(true)
        .follow(FollowSymlinks::No);
    let mut file = dir.open_with(name, &options).map_err(io_error)?;
    file.write_all(bytes).map_err(io_error)?;
    file.sync_all().map_err(io_error)
}

fn read_part(dir: &Dir, name: &str, length: usize) -> Result<Vec<u8>, Error> {
    let mut options = OpenOptions::new();
    options.read(true).follow(FollowSymlinks::No);
    let file = dir.open_with(name, &options).map_err(io_error)?;
    let metadata = file.metadata().map_err(io_error)?;
    if !metadata.is_file() || metadata.len() != length as u64 {
        return Err(Error::Corrupt);
    }
    let mut bytes = Vec::with_capacity(length);
    file.take(length as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(io_error)?;
    if bytes.len() == length {
        Ok(bytes)
    } else {
        Err(Error::Corrupt)
    }
}
