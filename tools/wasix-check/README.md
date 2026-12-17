# Codex app server on WASIX

Tested against r33drichards/codex main at 09f5a3ca211d8d2b3e2efebb60da0bf8b5bc609e.
This standalone test starts a two-worker Tokio runtime and calls the real Git
symlink helper with a temporary file. It substitutes an I/O error type for the
Git crate's error wrapper. It does not run JSON-RPC or launch commands.

## Run locally

Use rustup, cargo-wasix 0.1.28, Wasmer 7.6.0 and a host linker with ld.lld.
Run from this directory so Cargo loads the WASIX overlay in .cargo/config.toml.
The separate lockfile keeps the overlay out of the native workspace.

```sh
cargo wasix build --locked
wasmer run target/wasm32-wasmer-wasi/debug/codex-wasix-check.wasm
```

The check imports the real codex-utils-pty crate. It verifies that Command,
both pipe launch methods, and the PTY method all report Unsupported. The
WASIX tree should omit portable-pty and serial2. The native build keeps them.

```sh
cargo +wasix tree --locked --target wasm32-wasmer-wasi
cargo check --locked
```

The full native workspace and this isolated test use different lockfiles.
The original workspace pins Tokio 1.52.3, which rejects the process feature
set on Wasm. The WASIX registry provides Tokio 1.47.0+wasix.1. A separate
resolution of the full app server against the WASIX registry also failed
because codex-code-mode requests tonic ^0.14.3 and the registry offered
0.14.2+wasix.1. For the runnable MCP-focused target, see
[app-server/wasix](../../codex-rs/app-server/wasix/README.md).
