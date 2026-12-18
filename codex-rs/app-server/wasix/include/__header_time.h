// WASI SDK 35 represents clock IDs as pointers. The WASIX libc linked by
// wasm32-wasmer-wasi expects the numeric WASI IDs instead. Passing an SDK
// address here makes QuickJS abort in clock_gettime during initialization.
#pragma once
#include_next <__header_time.h>
#include <wasi/api.h>
#undef CLOCK_REALTIME
#undef CLOCK_MONOTONIC
#define CLOCK_REALTIME ((clockid_t)__WASI_CLOCKID_REALTIME)
#define CLOCK_MONOTONIC ((clockid_t)__WASI_CLOCKID_MONOTONIC)
