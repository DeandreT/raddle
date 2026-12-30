#ifndef RADDLE_DURABLE_H
#define RADDLE_DURABLE_H
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif

/* Blocking, one PostgreSQL transaction. Immutable readable UTF-8 ranges
 * valid until return: trusted connection URL (1..8192), prepared JSON
 * (1..1048576). No pointers retained. No claims, publication or callbacks.
 * 0 committed (includes identical replay), -1 invalid, -2 identity conflict,
 * -3 capacity, -4 unavailable before commit, -5 uncertain; reconcile by
 * the SAME prepared identity. Never interpret 0 as handled. */
int32_t raddle_durable_v1_admit(const uint8_t *url, uint32_t url_len,
                               const uint8_t *frame, uint32_t frame_len);

/* Blocking. URL as above; route is UTF-8 JSON {source,tenant,destination,lease_ms}
 * (1..4096 bytes, lease 1000..3600000 ms). Supply a separate writable buffer
 * of at least 1052672 bytes. Positive byte count: 16 opaque process-local
 * token bytes followed by UTF-8 JSON {job_id,source,tenant,destination,envelope}.
 * 0 no claim, -1 invalid, -3 handle capacity, -4 unavailable before claim,
 * -5 uncertain, -6 stale, -7 invalid envelope committed dead. */
int32_t raddle_durable_v1_claim(const uint8_t *url, uint32_t url_len,
                               const uint8_t *route, uint32_t route_len,
                               uint8_t *out, uint32_t capacity);

/* Exactly 16 readable token bytes. Action 0 forget locally (no DB change),
 * 1 handled, 2 retry, 3 reject. Consumes the token once for valid actions.
 * Result 0 forgotten, 1 completed, 2 retry scheduled, 3 rejected dead,
 * 4 exhausted dead, -1 invalid arguments, -4 unavailable (unsettled),
 * -5 uncertain, -6 stale/unknown. Never retry settlement by job/message ID.
 * All buffers live only through the call; no callbacks. */
int32_t raddle_durable_v1_settle(const uint8_t *token, int32_t action);

/* Blocking. Immutable PG and AMQP URLs (1..8192 each), independent trusted
 * JSON {source,tenant,destination} (1..4096), original prepared remote frame
 * (1..1048576). Disjoint writable output >=18 bytes. No pointers retained.
 * 0 no eligible match, -1 invalid, -4 unavailable, -5 claim uncertain.
 * Only 1 means claimed: bytes 0..15 job UUID (network order);
 * [16] 0 not sent, 1 confirmed, 2 returned, 3 failed, 4 uncertain;
 * [17] 1 completed, 2 retry scheduled, 3 dead, 4 stale, 5 uncertain.
 * A confirmed publish with stale/uncertain settlement may be redelivered. */
int32_t raddle_durable_v1_publish(const uint8_t *pg, uint32_t pg_len,
    const uint8_t *amqp, uint32_t amqp_len, const uint8_t *binding,
    uint32_t binding_len, const uint8_t *frame, uint32_t frame_len,
    uint8_t *out, uint32_t capacity);

/* Blocking one-delivery ingress. PG and AMQP URLs 1..8192 each; trusted
 * JSON {source,tenant,destination,contract,version} 1..4096. Inputs readable
 * and immutable, disjoint writable output >=33 bytes, only during call.
 * 0 empty, 1 committed new, 2 committed duplicate, -1 invalid, -2 conflict,
 * -3 capacity, -4 unavailable before commit, -5 custody uncertain.
 * Output: message and committed local job UUIDs (network order, zero absent),
 * [32] 0 no settlement, 1 ACK submitted, 2 reject without requeue submitted,
 * 3 settlement uncertain. Only committed custody permits ACK. */
int32_t raddle_durable_v1_receive(const uint8_t *pg, uint32_t pg_len,
    const uint8_t *amqp, uint32_t amqp_len, const uint8_t *binding,
    uint32_t binding_len, uint8_t *out, uint32_t capacity);

#ifdef __cplusplus
}
#endif
#endif
