// WASI SDK 35 uses pointers for clock IDs. WASIX libc (Rust 1.97)
// expects numeric WASI clock IDs at the same wasm32 ABI boundary.
// QuickJS aborts on a failed clock_gettime(CLOCK_MONOTONIC, ...).
// Freestanding libraries such as ring compile without libc headers.
#if __has_include(<time.h>)
#include <time.h>
#include <wasi/api.h>

#undef CLOCK_MONOTONIC
#undef CLOCK_REALTIME
#define CLOCK_MONOTONIC ((clockid_t)__WASI_CLOCKID_MONOTONIC)
#define CLOCK_REALTIME ((clockid_t)__WASI_CLOCKID_REALTIME)
#endif
