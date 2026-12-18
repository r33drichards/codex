#!/usr/bin/env bash
# Linux x86_64 GitHub runners. The deploy job needs only the Wasmer CLI.
set -euo pipefail

root="${RUNNER_TEMP:?}/wasix"
mkdir -p "$root/bin"
cd "$root"

fetch() {
  local url=$1 checksum=$2 archive=${1##*/}
  curl --fail --silent --show-error --location --retry 4 --proto '=https' "$url" -o "$archive"
  echo "$checksum  $archive" | sha256sum --check -
}

fetch https://github.com/wasmerio/wasmer/releases/download/v7.6.0/wasmer-linux-amd64.tar.gz \
  82f7efcd2af16a79498d2edde4ea1b6588440c88e7ec82560feea92f6fd5c417
tar -xzf wasmer-linux-amd64.tar.gz bin/wasmer
echo "$root/bin" >> "$GITHUB_PATH"
"$root/bin/wasmer" --version

if [[ ${1:-} == deploy ]]; then
  exit 0
fi

fetch https://github.com/wasix-org/cargo-wasix/releases/download/v0.1.28/cargo-wasix-x86_64-unknown-linux-gnu.tar.xz \
  da93357014f70bd8b57dd5235393f33ebee134a1aaf2036ca3f8d502d546b2ac
tar -xJf cargo-wasix-x86_64-unknown-linux-gnu.tar.xz -C bin --strip-components=1 \
  cargo-wasix-x86_64-unknown-linux-gnu/cargo-wasix

fetch https://github.com/wasix-org/rust/releases/download/v2026-09-18.1%2Brust-1.97/rust-toolchain-x86_64-unknown-linux-gnu.tar.gz \
  b57356d9592fdf6aa7c3b65f83ad7b6c9879a99263b6337f04ee652c704cacd9
mkdir -p rust
tar -xzf rust-toolchain-x86_64-unknown-linux-gnu.tar.gz -C rust
chmod +x rust/bin/* rust/lib/rustlib/x86_64-unknown-linux-gnu/bin/*
rustup toolchain link wasix "$root/rust"
rustc +wasix --version

fetch https://github.com/WebAssembly/wasi-sdk/releases/download/wasi-sdk-35/wasi-sdk-35.0-x86_64-linux.tar.gz \
  92848e3c1e3ba924d88489232ab916af7e7ff143ae9dd5f0e437ee0ba4e88d72
tar -xzf wasi-sdk-35.0-x86_64-linux.tar.gz
export WASI_SDK="$root/wasi-sdk-35.0-x86_64-linux"
# shellcheck source=../../codex-rs/app-server/wasix/wasix-env.sh
source "$GITHUB_WORKSPACE/codex-rs/app-server/wasix/wasix-env.sh"
echo "$WASI_SDK/bin" >> "$GITHUB_PATH"
{
  echo "WASI_SDK=$WASI_SDK"
  echo "CFLAGS_wasm32_wasmer_wasi=$CFLAGS_wasm32_wasmer_wasi"
  echo "BINDGEN_EXTRA_CLANG_ARGS_wasm32_wasmer_wasi=$BINDGEN_EXTRA_CLANG_ARGS_wasm32_wasmer_wasi"
} >> "$GITHUB_ENV"

fetch https://github.com/WebAssembly/binaryen/releases/download/version_123/binaryen-version_123-x86_64-linux.tar.gz \
  e959f2170af4c20c552e9de3a0253704d6a9d2766e8fdb88e4d6ac4bae9388fe
tar -xzf binaryen-version_123-x86_64-linux.tar.gz -C bin --strip-components=2 \
  binaryen-version_123/bin/wasm-opt
echo "WASM_OPT=$root/bin/wasm-opt" >> "$GITHUB_ENV"
