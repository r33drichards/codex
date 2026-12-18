# Source this file before cargo wasix build/test. Bindgen runs on the host.
# Its target must use the same thread-aware WASI headers as the C compiler.
export WASI_SDK="${WASI_SDK:?Set WASI_SDK to the path of WASI SDK 35}"
export PATH="$WASI_SDK/bin:$PATH"
wasix_headers=$(cd "$(dirname "${BASH_SOURCE[0]}")/include" && pwd)
export CFLAGS_wasm32_wasmer_wasi="--target=wasm32-wasip1-threads -matomics -mbulk-memory -I$wasix_headers"
export BINDGEN_EXTRA_CLANG_ARGS_wasm32_wasmer_wasi="--target=wasm32-wasi --sysroot=$WASI_SDK/share/wasi-sysroot -isystem$WASI_SDK/share/wasi-sysroot/include/wasm32-wasip1-threads -matomics -mbulk-memory -I$wasix_headers"
