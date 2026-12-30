//! In-process local Raddle dispatch. Only `abi` touches foreign memory.

#[allow(unsafe_code)]
mod abi;
mod dispatch;
mod host;
mod wire;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i64)]
enum Error {
    Invalid = -1,
    Stale = -2,
    Full = -3,
    Pending = -4,
    Closed = -5,
    NoRoute = -6,
    Handler = -7,
    Cancelled = -8,
    Busy = -9,
    Internal = -10,
    Duplicate = -11,
    Reply = -12,
    Timeout = -13,
}

type Result<T> = std::result::Result<T, Error>;
