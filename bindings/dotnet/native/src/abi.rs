//! Versioned C exports. No foreign memory survives a call or crosses an await.
//! The `raddle_v1_` namespace is reserved by the accompanying public header.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::{ptr, slice};

use crate::host::{self, Bytes};
use crate::wire::Message;
use crate::{Error, Result};

#[cfg(test)]
mod tests;

fn boundary(call: impl FnOnce() -> Result<i64>) -> i64 {
    match catch_unwind(AssertUnwindSafe(call)) {
        Ok(Ok(value)) => value,
        Ok(Err(error)) => error as i64,
        Err(_) => Error::Internal as i64,
    }
}

// SAFETY contract: a nonempty input must point to `len` contiguous readable
// bytes that remain immutable throughout the call. Null is valid only for zero.
unsafe fn input(data: *const u8, len: u32) -> Result<Vec<u8>> {
    if len == 0 {
        return Ok(Vec::new());
    }
    if data.is_null() || len > 1_048_576 {
        return Err(Error::Invalid);
    }
    // SAFETY: the caller supplies the live range above. The bounded length
    // fits isize, and the owned copy is made before returning.
    Ok(unsafe { slice::from_raw_parts(data, len as usize) }.to_vec())
}

unsafe fn output(bytes: Bytes, data: *mut u8, capacity: u32) -> Result<i64> {
    if capacity != 0 && data.is_null() {
        return Err(Error::Invalid);
    }
    if !bytes.is_empty() && bytes.len() <= capacity as usize {
        // SAFETY: caller owns exclusive writable capacity for this call.
        // The source is private native storage never exposed to the caller.
        unsafe { ptr::copy_nonoverlapping(bytes.as_ptr(), data, bytes.len()) };
    }
    Ok(bytes.len() as i64)
}

/// # Safety
/// `data` must satisfy the input contract in raddle.h.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn raddle_v1_create(data: *const u8, len: u32) -> i64 {
    boundary(|| {
        // SAFETY: create borrows exactly the caller's input bytes.
        host::create(&unsafe { input(data, len) }?)
    })
}

/// # Safety
/// `data` must satisfy the input contract in raddle.h.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn raddle_v1_submit(host: i64, data: *const u8, len: u32) -> i64 {
    boundary(|| {
        // SAFETY: submit borrows exactly the caller's input bytes.
        host::get(host)?.submit(&unsafe { input(data, len) }?)
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn raddle_v1_take(host: i64) -> i64 {
    boundary(|| host::get(host)?.take())
}

/// # Safety
/// `data` must satisfy the output contract in raddle.h.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn raddle_v1_delivery(
    host: i64,
    id: i64,
    data: *mut u8,
    capacity: u32,
) -> i64 {
    boundary(|| {
        let bytes = host::get(host)?.delivery(id)?;
        // SAFETY: the caller exclusively supplies the output range.
        unsafe { output(bytes, data, capacity) }
    })
}

/// # Safety
/// `data` must satisfy the input contract in raddle.h.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn raddle_v1_complete(
    host: i64,
    id: i64,
    status: i32,
    data: *const u8,
    len: u32,
) -> i64 {
    boundary(|| {
        let host = host::get(host)?;
        // SAFETY: completion borrows exactly the caller's reply bytes.
        let bytes = unsafe { input(data, len) }?;
        let completion = match (status, bytes.is_empty()) {
            (0, true) => Ok(None),
            (0, false) => {
                let (reply, nested, publish) = Message::parse(&bytes)?;
                if nested.is_some() || publish {
                    return Err(Error::Invalid);
                }
                Ok(Some(reply))
            }
            (-7, true) => Err(Error::Handler),
            (-8, true) => Err(Error::Cancelled),
            _ => return Err(Error::Invalid),
        };
        host.complete(id, completion)?;
        Ok(0)
    })
}

/// # Safety
/// `data` must satisfy the output contract in raddle.h.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn raddle_v1_result(host: i64, id: i64, data: *mut u8, capacity: u32) -> i64 {
    boundary(|| {
        let bytes = host::get(host)?.result(id)?;
        // SAFETY: the caller exclusively supplies the output range.
        unsafe { output(bytes, data, capacity) }
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn raddle_v1_cancel(host: i64, id: i64) -> i64 {
    boundary(|| host::get(host)?.cancel(id, false).map(|()| 0))
}

#[unsafe(no_mangle)]
pub extern "C" fn raddle_v1_release(host: i64, id: i64) -> i64 {
    boundary(|| host::get(host)?.cancel(id, true).map(|()| 0))
}

#[unsafe(no_mangle)]
pub extern "C" fn raddle_v1_stop(host: i64) -> i64 {
    boundary(|| host::get(host)?.stop().map(|()| 0))
}

#[unsafe(no_mangle)]
pub extern "C" fn raddle_v1_close(host: i64) -> i64 {
    boundary(|| host::close(host).map(|()| 0))
}
