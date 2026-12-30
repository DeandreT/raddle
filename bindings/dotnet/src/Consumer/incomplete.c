// Deliberately omit only raddle_v1_close. No operation should ever run.
#include "raddle.h"
#include <stdlib.h>

int64_t raddle_v1_create(const uint8_t *data, uint32_t len) { _Exit(87); }
int64_t raddle_v1_submit(int64_t host, const uint8_t *data, uint32_t len) { _Exit(87); }
int64_t raddle_v1_take(int64_t host) { _Exit(87); }
int64_t raddle_v1_delivery(int64_t host, int64_t id, uint8_t *data, uint32_t capacity) { _Exit(87); }
int64_t raddle_v1_complete(int64_t host, int64_t id, int32_t status,
                           const uint8_t *data, uint32_t len) { _Exit(87); }
int64_t raddle_v1_result(int64_t host, int64_t id, uint8_t *data, uint32_t capacity) { _Exit(87); }
int64_t raddle_v1_cancel(int64_t host, int64_t id) { _Exit(87); }
int64_t raddle_v1_release(int64_t host, int64_t id) { _Exit(87); }
int64_t raddle_v1_stop(int64_t host) { _Exit(87); }
