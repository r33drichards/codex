# Codex on Wasmer with remote MCP or embedded QuickJS

The WASIX app server runs text turns inside WebAssembly. Connect a client over
WebSocket. The server sends inference requests to the OpenAI Responses API,
runs allowed calls in order and passes the results back to the model.
The default provider discovers tools from one remote MCP server over
Streamable HTTP. [Embedded QuickJS](QUICKJS.md) lets Codex run JavaScript
and TypeScript inside the WASIX app and call configured downstream tools.
The WebC links the AGPL-3.0-only mcp-js runtime with either provider.
Review the [license and source requirements](QUICKJS.md#licensing) before deployment.

## What the port shares with native Codex

- [The turn driver](../../core/src/session/turn_loop.rs) controls sampling,
  follow-up, final answer selection and stopping for both builds. The native
  session and [WASIX runtime](../../core/src/wasix.rs) supply different I/O.
- Both builds use Codex protocol types, Responses API request and event
  handling, streamed assistant text parsing, MCP tool naming and tool output
  conversion. WASIX-specific manifests select the needed modules from
  `codex-core`, `codex-api` and `codex-protocol`. The WASIX app has its own lockfile.
- The WebSocket adapter implements the methods below. There is no terminal,
  local command execution, local file tool, stdio MCP, OAuth flow,
  multi-agent service or automatic compaction. The host can run
  [in-process Codex hooks](#in-process-hooks) and optionally
  [persist threads on a Wasmer volume](DURABILITY.md) and
  [schedule native heartbeats](HEARTBEATS.md).
  The full desktop and CLI protocol is outside this target.

## Build and verify

Run from codex-rs/app-server/wasix so Cargo reads the WASIX registry overlay.
Tested with cargo-wasix 0.1.28, the WASIX Rust 1.97 toolchain, Wasmer 7.6.0,
and WASI SDK 35. Set `WASI_SDK` to the extracted directory and add
`$WASI_SDK/bin` to `PATH` for clang and llvm-ar. The host also needs
ld.lld and libclang to generate QuickJS bindings for `wasm32-wasmer-wasi`.
The SDK is available from the
[WASI SDK releases](https://github.com/WebAssembly/wasi-sdk/releases).

```sh
. ./quickjs-env.sh
cargo wasix test --release --locked
cargo wasix build --release --locked
wasmer package build -o target/codex-mcp.webc
python3 -m pip install 'websockets>=14' jsonschema
WASM=target/codex-mcp.webc python3 test.py
WASM=target/codex-mcp.webc python3 test_quickjs.py
WASM=target/codex-mcp.webc python3 test_resume.py
WASM=target/codex-mcp.webc python3 test_heartbeat.py
```

The build writes `target/wasm32-wasmer-wasi/release/codex-mcp-wasix.wasm`.
Use a new output filename if Wasmer has already written the WebC package.
With cargo-wasix 0.1.28, a missing upstream advisory list can produce
`error: not checking known incompatible crates`. This disables that preliminary
check. Verify the build exit status and run the tests above.

The unit tests exercise the shared driver and tool-name collisions. The
Python test runs the packaged server under Wasmer with loopback fixtures
and checks replies against this checkout's app-server JSON schemas. It
covers authorization, disabled methods, tool filtering, JSON and SSE turns,
ordered MCP calls, hidden citations, stream failure, duplicate calls,
interruption, hook order and recovery. The resume test launches separate
Wasmer processes over a shared temporary volume and verifies the public turns
and full model context after restart. The heartbeat test races two Wasmer
processes and checks that a scheduled turn survives reconnects. The QuickJS
test checks direct calls, model turns, scheduled turns, per-session storage,
managed MCP calls and forwarding. These tests use local fixtures.

To inspect the linked dependencies and Tokio features, run
`cargo +wasix tree --locked --target wasm32-wasmer-wasi -e features`.

## Configuration

Use a private environment file for local testing. Never commit credentials.
The process reads the following variables at runtime.

| Variable | Purpose |
| --- | --- |
| CODEX_STATE_DIR | Optional absolute path to an existing, private, writable volume mount. Leave unset for ephemeral sessions |
| CODEX_HEARTBEAT_TOKEN | Optional separate bearer for [scheduled turns](HEARTBEATS.md). Requires durable storage |
| CODEX_HOOK_TRACE | Set to `1` to print hook event names only. Disabled by default |
| APP_TOKEN | Required high-entropy bearer token of at least 24 characters for incoming WebSockets |
| OIDC_ISSUER | Optional OIDC issuer URL (e.g. a Keycloak realm). When set, incoming WebSockets may instead present a JWT from that issuer; signature, issuer and expiry are validated against the issuer's JWKS. Any valid token from the realm is accepted |
| CODEX_MCP_PROVIDER | `remote` (default) or [`quickjs`](QUICKJS.md). The operator selects one provider for the app |
| MCP_URL | Required for `remote`. HTTPS MCP endpoint, including its path. Loopback HTTP is accepted for tests |
| MCP_TOKEN | Optional outbound bearer token for `remote` |
| MCP_TOOLS | Comma-separated exact tool names. Empty allows no tools |
| OPENAI_API_KEY | Required for model turns only |
| OPENAI_MODEL | Responses API model for text turns |
| RESPONSES_URL | Optional full endpoint override for a trusted provider. Receives the model API key |
| HTTPS_PROXY | Optional HTTPS egress proxy for the app's HTTP client |
| EXTRA_CA_CERT_PEM | Optional trusted PEM certificate for the app's HTTP client |
| PORT | Defaults to 9000 locally. app.yaml sets 8080 for Edge |

Prefer OIDC_ISSUER where clients can obtain tokens: identity, expiry and
revocation live in the identity provider instead of a shared secret.
APP_TOKEN remains as a fallback. Use a distinct APP_TOKEN for a single trusted client. Anyone with it can
spend model credits and call allowed tools directly. Tools run automatically
without interactive approval. Start with read-only tools. The read-only
sandbox field describes local execution only. Remote tools retain their own
permissions. The model provider receives prompts, tool schemas and results.
The MCP server receives tool arguments. Only configure trusted endpoints.

```sh
wasmer run --net --env-file .env target/codex-mcp.webc
```

For a read-only smoke test of the default provider, set `MCP_URL=https://developers.openai.com/mcp`
and `MCP_TOOLS=list_openai_docs` with no MCP token. Use `list_openai_docs` with
`{"limit":1}` for the direct call below. Discovery and direct calls work without
a configured model. Use your own endpoint and allowlist for deployment.

## Client flow

Connect to the WebSocket root with an Authorization bearer header. Use
wss over TLS outside localhost. GET /health is public and checks liveness.
Send one JSON object per text frame, waiting for each response in sequence.

```jsonl
{"id":1,"method":"initialize","params":{"clientInfo":{"name":"demo","version":"1"}}}
{"method":"initialized"}
{"id":2,"method":"mcpServerStatus/list","params":{}}
{"id":3,"method":"thread/start","params":{}}
```

Use result.thread.id from request 3 in the following calls. Use the server
name and a tool from request 2. This example uses the remote provider.

```jsonl
{"id":4,"method":"mcpServer/tool/call","params":{"threadId":"THREAD_ID","server":"remote","tool":"echo","arguments":{"text":"hello"}}}
{"id":5,"method":"turn/start","params":{"threadId":"THREAD_ID","input":[{"type":"text","text":"Use echo to repeat hello."}]}}
```

Each socket owns one thread at a time. A text turn emits `turn/started`,
`item/started`, optional `item/agentMessage/delta`, `item/completed` and
`turn/completed`. The same MCP allowlist applies to direct and model calls.
To interrupt a turn, use the ID returned by `turn/start` on the same socket.

```jsonl
{"id":6,"method":"turn/interrupt","params":{"threadId":"THREAD_ID","turnId":"TURN_ID"}}
```

The runtime waits for a successful model completion before dispatching
calls. Repeated call IDs fail the turn. Only successful turns enter model
history. An interrupt discards work in progress. Losing the socket before
the final notification can leave a committed turn on the volume. Check the
resumed thread and any remote tool effects before repeating a request.

The default remote provider limits each HTTP request to 90 seconds, discovery
to 16 pages and each MCP response to 2 MiB. Both providers allow up to
4 MiB per model request, 8 MiB per model response,
32 model steps per turn and 32 tool calls per step. Once the context is
full, start a new thread on a new socket.

## Resuming a thread

By default threads live only on the WebSocket. To keep them across restarts,
mount a [private Wasmer volume](DURABILITY.md) at `CODEX_STATE_DIR`.
With this option, `thread/start` creates a durable thread unless you send
`{"ephemeral":true}`. The response reports `thread.ephemeral`. Save
`thread.id`. Treat thread and turn IDs as opaque strings. On a fresh
authenticated connection, initialize as above and use this request in place
of `thread/start`.

```jsonl
{"id":3,"method":"thread/resume","params":{"threadId":"THREAD_ID"}}
```

Resume returns the public completed turns, including the user's text. Add
`"excludeTurns":true` to omit their display data from the response. The
model still sees the complete stored context in either case. The server
accepts only these two parameters. The server owns the storage path and
model settings. Each app token represents one trusted tenant.

The volume holds one immutable record per accepted turn, including the raw
model items, encrypted reasoning when provided, tool arguments, outputs
and the public turn. Transport credentials are excluded. Prompts and tool
content may themselves contain secrets. There is no automatic pruning.
Each thread is limited to 1,024 committed turns, 32,768 model items and
16 MiB of turn records in addition to the model request limit above.
A storage error or a conflicting revision fails the turn before local
history advances. Reconnect and resume to read the latest committed state.

## In-process hooks

The WASIX host shares native Codex [hook types and AfterAgent dispatch](../../hooks/src/types.rs)
and [event input schemas](../../hooks/src/schema.rs). Register trusted
Rust callbacks in [configured_hooks](src/thread.rs) at build time. For
example, a handler can veto a tool call before it leaves the server.

```rust
hooks.lifecycle.register(HookEventName::PreToolUse, Arc::new(|event| {
    Box::pin(async move {
        if event["tool_name"] == "mcp__remote__delete" {
            return HookResult::FailedAbort("disabled".into());
        }
        HookResult::Success
    })
}));
```

- `SessionStart` receives `startup` or `resume`. `SessionEnd` runs on
  connection teardown and is never required to save a turn.
- `UserPromptSubmit` runs once per text turn. `PreToolUse` precedes each
  validated model tool call. `PostToolUse` receives the parsed tool response.
  Direct `mcpServer/tool/call` requests are outside the agent turn and do
  not enter model history. Use `MCP_TOOLS` to restrict both paths.
- `Interrupt` runs on an accepted interruption. A final answer runs `Stop`
  and then native `AfterAgent` handlers. Register a
  [`HistoryHook`](../../hooks/wasix/lib.rs) in `hooks.history` to borrow
  the full staged `[ResponseItem]` separately from the serializable hook
  payload. With storage enabled the volume callback runs last and writes
  just the new turn.
- Callbacks run in registration order. `FailedContinue` lets the next
  handler run. `FailedAbort` vetoes the current operation. External effects
  such as completed remote writes cannot be undone.

This port supports the in-process subset. It does not load CLI hook files,
spawn commands, dispatch hooks through MCP or accept handlers over the socket.

## Wasmer Edge

| Manifest | Use |
| --- | --- |
| [app.yaml](app.yaml) | New stateless app. Choose a unique name before deploying. |
| [app.durable.yaml](app.durable.yaml) | [New single-tenant app with persistent threads](DURABILITY.md#deploy-a-separate-app). |
| [app.edge.yaml](app.edge.yaml) | [Existing read-only demo](https://codex-wasix-test-21bdc670.wasmer.app/health). Manual releases only, with `list_openai_docs` and no inference or thread storage. |
| [app.durable.edge.yaml](app.durable.edge.yaml) | [Automated persistence test](DURABILITY.md#automated-persistence-test) with synthetic turns. |

Each manifest uses the local build. For your own app, keep credentials in
[Wasmer app secrets](https://docs.wasmer.io/edge/learn/secrets) and verify
WebSocket upgrades and outbound HTTPS on the deployed version.

## Automatic deployment

The [Wasmer Edge workflow](../../../.github/workflows/wasmer-edge.yml) in
`r33drichards/codex` deploys to
[r33drichards/codex-store-f8330fbf7c](https://codex-store-f8330fbf7c.wasmer.app/health).
Pull requests touching the port run the build, rollout tests and local
integration tests without deployment secrets.

Restrict the [`wasmer-edge` GitHub environment](https://github.com/r33drichards/codex/settings/environments)
to `main`. Its only required secret is `WASMER_TOKEN`, with permission to
read the active app configuration, deploy versions and activate them.
The workflow preserves the app's existing test bearer token in Wasmer and
rotates a separate credential for the [one-minute heartbeat job](HEARTBEATS.md).

Push to `main` or choose **Actions → Wasmer Edge → Run workflow** on `main`.
The deploy job rebuilds the WebC from the tested WASM and requires a
byte-for-byte match with the tested package. It then checks that a
conversation survives a version change. See the
[release checks and rollback steps](DURABILITY.md#automated-persistence-test).
