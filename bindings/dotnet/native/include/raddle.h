#ifndef RADDLE_NATIVE_V1_H
#define RADDLE_NATIVE_V1_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* C calling convention. Handles are opaque, positive, process-local integers.
 * A negative result is a status. All lengths are byte counts, never characters.
 * Input: UTF-8 JSON, at most 1 MiB, no terminator. The caller supplies a live,
 * contiguous immutable input or exclusively writable output for the entire call.
 * NULL is valid only with zero length/capacity. No pointers are retained.
 * Read calls return required length, copying everything only if it fits. A zero
 * capacity query never consumes data. Never unload while any host is live. */
enum raddle_v1_status {
    RADDLE_OK = 0,
    RADDLE_INVALID = -1,
    RADDLE_STALE = -2,
    RADDLE_FULL = -3,
    RADDLE_PENDING = -4,
    RADDLE_CLOSED = -5,
    RADDLE_NO_ROUTE = -6,
    RADDLE_HANDLER = -7,
    RADDLE_CANCELLED = -8,
    RADDLE_BUSY = -9,
    RADDLE_INTERNAL = -10,
    RADDLE_DUPLICATE = -11,
    RADDLE_REPLY = -12,
    RADDLE_TIMEOUT = -13
};

/* Config: {tenant,source,contracts:[{name,version,endpoint?},...],
 * concurrency?,deadline_ms?}. Host asserts origin. Default endpoint: managed.
 * Submit: {name,version,payload,reply?:{name,version},publish?:bool}.
 * Publish permits zero destinations and excludes reply. Returns an operation
 * handle on admission. The caller must release it exactly once. */
int64_t raddle_v1_create(const uint8_t *data, uint32_t len);
int64_t raddle_v1_submit(int64_t host, const uint8_t *data, uint32_t len);

/* Nonblocking take returns a claim ID, PENDING or CLOSED. Claiming gives
 * the pump a separate obligation to complete that delivery exactly once.
 * Use this claim only for delivery/complete. Delivery reads
 * {operation,endpoint,envelope,reply}; CANCELLED means signal the handler token. */
int64_t raddle_v1_take(int64_t host);
int64_t raddle_v1_delivery(int64_t host, int64_t id, uint8_t *data, uint32_t capacity);
/* OK with no bytes for send, OK with {name,version,payload} for a request,
 * or HANDLER/CANCELLED with no bytes. INVALID leaves the claim open: report
 * HANDLER if encoding failed. CANCELLED consumes a late claim. */
int64_t raddle_v1_complete(int64_t host, int64_t id, int32_t status,
                           const uint8_t *data, uint32_t len);

/* PENDING until dispatch finishes, then zero for a successful send, a positive
 * canonical reply envelope length, or terminal failure. Reads are repeatable.
 * Cancel signals unfinished work. Release also cancels and forgets the result. */
int64_t raddle_v1_result(int64_t host, int64_t id, uint8_t *data, uint32_t capacity);
int64_t raddle_v1_cancel(int64_t host, int64_t id);
int64_t raddle_v1_release(int64_t host, int64_t id);

/* Stop rejects submissions and signals cancellation. Close stops and joins
 * native work. BUSY retains the host until all callers release and all claimed
 * handlers finish and complete. Retry close then. Zero invalidates the host. */
int64_t raddle_v1_stop(int64_t host);
int64_t raddle_v1_close(int64_t host);

#ifdef __cplusplus
}
#endif
#endif
