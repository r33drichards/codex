# Source before cargo wasix. QuickJS ships bindings for wasm32-wasip1
# but generates them from the SDK headers for wasm32-wasmer-wasi.
: "${WASI_SDK:?Set WASI_SDK to the extracted WASI SDK directory}"
export PATH="$WASI_SDK/bin:$PATH"
export BINDGEN_EXTRA_CLANG_ARGS_wasm32_wasmer_wasi="--target=wasm32-wasi --sysroot=$WASI_SDK/share/wasi-sysroot -I$WASI_SDK/share/wasi-sysroot/include/wasm32-wasip1-threads"
export CFLAGS_wasm32_wasmer_wasi="--target=wasm32-wasip1-threads -matomics -mbulk-memory -mmutable-globals -msign-ext -include $PWD/wasix-clock.h"
