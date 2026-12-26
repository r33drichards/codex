# Embedded QuickJS

The WASIX binary embeds [a pinned mcp-js-runtime revision](https://github.com/r33drichards/mcp-js/tree/d46adebf6dcc7ce00ffa25fc5f810f1964bbc014/mcp-js-runtime)
with support for live cells. The model still runs at the configured provider.
No JavaScript service, native V8 binary or gRPC host is required.

| | `run_js` | `exec` and `wait` |
|---|---|---|
| Input | Function with a JSON `code` string | Raw JavaScript or TypeScript in a custom tool, followed by a JSON function if needed |
| Output | One JSON report with console output | Ordered text, inline image and audio output, plus progress via `notify()` |
| Allowed MCP tools | `mcp.listTools('host')` and `mcp.callTool` | `ALL_TOOLS` and `tools.<name>(args)` through the same MCP bridge |
| Values between calls | None | Explicit JSON values in the thread store |
| Guest execution limit | none | none by default, optional per-cell deadline |

## Code Mode

By default, cells run without an execution deadline. Set
`CODEX_CODE_MODE_TIMEOUT_SECS` to 1–300 to limit each cell's total runtime
in seconds, including time between observations. Invalid values prevent
startup. Waiting again does not renew the deadline. The setting leaves
observation timing, `run_js` and skill scripts unchanged.

Parent turns use the native [session traits](../../code-mode-protocol/src/session.rs)
through the [QuickJS adapter](src/code_mode/session.rs). Both paths use
the [shared Rust Runtime API](https://github.com/r33drichards/mcp-js/blob/v0.25.0/site-docs/reference/uniffi-bindings.md#rust-execution-api).
Code Mode opens a runtime on demand and retains it on the open thread
while any cell has pending output or work. Each `exec` submits an
`ExecutionRequest` with its own `ExecutionHost` and fresh globals. The
execution ID is the cell ID. The model sends raw source, for example

```js
// @exec: {"yield_time_ms": 1000, "max_output_tokens": 500}
text("starting");
await yield_control();
const result = await tools.mcp__remote__echo({text: "ready"});
store("last", result.content[0].text);
text(load("last"));
```

This example requires an allowed `echo` tool on `remote`. The first reply
contains `starting` and `Script running with cell ID ...`. Pass that ID to
the `wait` function to collect the next output.

```json
{"cell_id":"<id from exec>","yield_time_ms":10000,"max_tokens":500}
```

A time slice or `yield_control()` ends the current observation. The cell
and any pending MCP call keep running. Each wait returns only new output.
A completed result closes the cell. Use `{"cell_id":"...","terminate":true}`
to stop running work. Both observation intervals default to 10 seconds.
`notify(value)` queues progress for the model's next request under the
original exec call ID. `exit()` ends the cell successfully and preserves
preceding output.

### Media output

Pass an inline base64 data URL to `image(value, detail?)` or `audio(value)`.
Each also accepts an object with `image_url` or `audio_url`, respectively,
or an MCP image or audio block. `generatedImage({image_url, output_hint})`
also emits the optional text hint. For example, to forward a tool result

```js
const result = await tools.mcp__remote__chart({});
image(result.content[0], "high");
text("Chart ready");
```

PNG, JPEG, WebP, MP3 and WAV use the same signature checks as turn input.
External URLs are rejected. The cell's 256 KiB output budget includes
encoded media. Text-only observations stay strings on the Responses API.
Mixed observations use ordered Responses content items. Both populate
`dynamicToolCall.contentItems` in the client transcript. The configured
model must support the emitted media types.

### Cells across turns

A later turn on the same open thread can use `wait` with an earlier cell
ID. Background computation keeps running and finished output stays
buffered until collected. Up to eight cells per thread can have pending
observations. After 64 submissions without draining all pending cells,
collect them with `wait` before starting another cell. This protects
unread output from the runtime's history eviction. A configured cell
deadline still applies.
MCP calls use the launching turn's permissions and hooks.
Complete them before that turn ends. Later notifications fall back to the
cell's buffered output. Interrupting a turn discards its runtime, as does
closing or replacing the open thread. Reconnecting restores committed
JSON only. Recovery checkpoints remain disabled with pending cells.

A later cell can read `text(load("last"))` in the same thread. Missing keys return
`undefined`. Only values saved with `store` persist. Each cell sees the
values at launch plus its own writes. A running cell keeps its initial view
of other cells' values. `load` returns a fresh copy.

The adapter stages each write synchronously in the parent turn's JSON map.
If A stores 42 and blocks on MCP, B can read 42. Cancelling A stops future
writes. C can still read 42. A failed or interrupted **turn** discards every
staged write. A successful turn saves changes with its thread revision.
A worker writing after that snapshot contributes to the next successful
turn on the open thread.
This also works for cancelled executions that never publish an engine heap.

[Durable threads](DURABILITY.md) restore this JSON after restart without
replaying scripts or tool calls. Ephemeral threads retain it in memory.
Keep credentials out of stored values and script source.

## One-shot scripts

Follow [build and verify](README.md#build-and-verify). Set
`MCP_SERVERS={}` for computation alone. For example, ask the model to
use `run_js` to compute a product. The function takes a single string.

```json
{"code":"const numbers: number[] = [2, 3, 7]; console.log(numbers.reduce((a, b) => a * b))"}
```

The model receives a function result containing `{"output":"42"}`.
Use `console.log` for output. Top-level await is available. Each call
opens an isolated `Runtime::with_tools` and awaits `call_tool_async`.
TypeScript types are stripped without type checking.
Use `exec` for a resumable cell.

With [remote MCP tools](MULTI_MCP.md) enabled, use the normalized names
returned by `mcp.listTools('host')`. The following guest script requires
a server named `remote` with an allowed tool named `echo`.

```js
const tools = mcp.listTools('host');
const echo = tools.find(tool => tool.name === 'mcp__remote__echo');
if (echo) {
  const result = await mcp.callTool('host', echo.name, {text: 'hello'});
  console.log(result.content[0].text);
}
```

The interpreter sees the allowed MCP descriptions and schemas. Codex
resolves names again at dispatch and reuses the current MCP connections,
credentials, tool limits, hooks and event stream. It emits a
`dynamicToolCall` for the script and a nested `mcpToolCall` for each
dispatched action. The model receives the script output and any progress
notifications. Nested arguments and results can still appear in
the client transcript, including on the durable volume. A hook veto
stops the turn even if JavaScript catches an exception.

## Self-pipe

Set `CODEX_QUICKJS_PIPE=1` to give guest code a dumb text-frame pipe to
this app server itself, in both `run_js` and `exec` cells:

```js
const ws = await codex.open();
await ws.send(JSON.stringify({id: 1, method: "initialize", params: {}}));
const frame = await ws.recv(5000);
await ws.close();
```

The pipe is not a socket. Opening one spawns the same request handler that
serves authenticated WebSocket clients, connected by bounded in-process
channels. Rust owns the connection; the guest never sees a credential, a
URL, or a header. That also means a pipe is exactly as trusted as an
authenticated client: guest code can call every app-server method,
including `thread/start`, `turn/start`, thread management, account
methods and `mcpServer/tool/call` for any configured MCP tool, not only
the model-visible catalog. It is off by default for that reason. Only
parent turns get it; child agents do not.

Semantics are deliberately naive:

- `send(text)` queues one text frame unchanged. Frames over 256 KiB are
  rejected, matching the server's request limit; media turn inputs cannot
  cross a pipe.
- `recv(timeoutMs)` returns the next whole frame unchanged, in order, or
  `null` once the server has closed and queued frames are drained. It
  throws on timeout. Without a timeout it waits until the execution
  deadline, if configured. `ws.closed`
  holds `{code, reason}` after a server close; code 1006 means the server
  task ended without a close frame.
- The host does not parse JSON-RPC, assign IDs, initialize, retry, or
  replay. A failed send was not queued. JavaScript handles initialization,
  IDs, notifications, and any replication protocol.
- A pipe multiplexes threads like a WebSocket. Match replies by ID and
  handle lifecycle notices or opt out during initialization. A `turn/start` on a pipe runs a
  real turn whose own guest code can open further pipes; the shared
  two-worker QuickJS limit bounds recursion.
- Each execution can hold four pipes. Pipes close when the execution ends.
  Abandoning a pipe mid-turn is a disconnect: that turn is not committed.
  Finish and close pipes before ending a cell.
- Queues are bounded (32 frames each way), so a server task producing
  notifications blocks until the guest recvs, like socket backpressure.
  A single server frame over 4 MiB closes the pipe with an error instead
  of being delivered.

Host tool results are capped at 1 MiB. The host splits larger frames and
the wrapper reassembles them so JS sees whole frames. One host receive
drains the frames already queued up to the result size limit.

Pipe operations are host-local. They do not appear in `ALL_TOOLS`, emit
`mcpToolCall` items or run tool hooks. The frames themselves, including anything
the guest sends or receives, can still appear in the parent transcript
through the script source and its output.

## Deployment and limits

- Set `CODEX_CODE_MODE=0` to keep only `run_js` when a provider cannot
  accept custom tools or Lark grammars.
- Set `CODEX_QUICKJS_PIPE=1` to enable the [self-pipe](#self-pipe). It
  is off by default and requires QuickJS.
- Set `CODEX_SKILL_SCRIPTS=0` to disable [mounted skill scripts](SCRIPTS.md).
  These run in QuickJS by default when installed and available.
- Set `CODEX_QUICKJS=0` to disable skill scripts and all three model tools. They are
  enabled by default for parent turns, including scheduled and event
  turns, and unavailable through `mcpServer/tool/call`.
  Child agents do not have QuickJS tools.
- The guest receives no app credentials, environment variables, host
  filesystem, subprocess API, arbitrary network fetch or remote imports.
  The optional [fetch grants](#authenticated-fetch) permit specific origins and methods. The opt-in self-pipe
  reaches only this app server, with full client trust.
  The local Rego policy grants the host catalog and calls to its tools.
  The catalog excludes `run_js` itself, other host functions and subagents.
  Choose narrow MCP allowlists. Allowed remote actions can have side effects.
- Both paths share two worker slots per process. Each call allows 32 KiB
  of source, a 16 MiB QuickJS heap and 256 KiB of output. By default, the app
  waits until the script finishes. A Code Mode cell allows 4096 events.
  Output, notifications and private writes
  share this event and byte budget. Each explicit yield costs two events
  including its private boundary marker. A thread can store up to 1024 keys
  in 256 KiB of JSON. Each observation defaults to 10,000 tokens.
- QuickJS accepts a catalog of up to 256 tools and 1 MiB in total.
  Each tool result is limited to 1 MiB. There is no per-step tool-call
  limit. A timeout or invalid result can follow a successful remote
  action. Check its state before retrying.
- When quoted JSON and source together exceed the runtime's 256 KiB request
  limit, the adapter supplies the map through a local, read-only callback.
  This uses one catalog slot and a local call. It sends no state to any
  remote server. If the combined catalog exceeds the runtime limits, that
  cell can still read its state but cannot discover or call remote tools.
- Interrupting the turn closes the dispatch channel. An already-started
  remote action may complete. A running guest can occupy its slot until
  it finishes or reaches a configured deadline. The engine, TypeScript compiler and app share
  a process. The JS heap limit does not cap total process memory.
  A fatal interpreter error can stop the app server.
- This dependency is [AGPL-3.0-only](licenses/mcp-js-runtime-AGPL-3.0-only.txt).
  Review the license and [third-party notices](licenses/mcp-js-runtime-notices.txt)
  when distributing the binary or serving it over a network. Disabling
  execution at runtime leaves the dependency linked.

## Session store query (`codex.db.query`)

The durable store is not a database: immutable record directories under
`<CODEX_STATE_DIR>/codex-threads-v1/` — one directory per thread (header
`record` is bare JSON; each `<revision>/record` is a 20-byte SHA1 prefix
plus a JSON tuple of thread id, revision, metadata, model items, output
flags, public turn, optional Code Mode snapshot), plus `webhook-claims-v1/`,
`webhook-jobs-v1/`, `heartbeats-v1/`, `recovery-v1/` and `children/`.

Both an authenticated WebSocket client and guest code (via the pipe) can
query it raw, with no redaction or filtering beyond connection auth:

```jsonl
{"id":2,"method":"db/query","params":{"op":"list"}}
{"id":3,"method":"db/query","params":{"op":"read","path":"THREAD_ID/1"}}
{"id":4,"method":"db/query","params":{"op":"search","query":"minecraft"}}
```

```js
const root = await codex.db.query({op: "list"});
const turn = await codex.db.query({op: "read", path: `${threadId}/1`});
const hits = await codex.db.query({op: "search", query: "minecraft", limit: 20});
```

`list` takes an optional `path`; `read` decodes header JSON and
SHA1+JSON turn records (other records parse as JSON or return base64)
and accepts `offset`/`maxBytes` (4 MiB cap per call); `search` is a
case-insensitive substring scan over every `record` file, returning
paths and snippets. Paths cannot escape the store root. Read-only by
design: records are immutable and checksum-sealed, so raw writes could
only corrupt history — mutation goes through `thread/*` methods.

## Authenticated fetch

Leave `CODEX_QUICKJS_FETCH` unset to keep fetch unavailable. To enable it,
set that variable to this JSON and provide `CODEX_FETCH_SECRET_ISSUES`
separately in the private deployment environment.

```json
[{
  "origin": "https://issues.example.org",
  "methods": ["GET"],
  "headers": [{
    "type": "static",
    "name": "Authorization",
    "prefix": "Bearer ",
    "valueEnv": "CODEX_FETCH_SECRET_ISSUES"
  }]
}]
```

Use `await fetch("https://issues.example.org/issues")` from a cell or
one-shot script. The host overwrites any caller Authorization value. For
an API key, set `name` to `X-Api-Key` and omit `prefix`. Omit `headers` for
unauthenticated access. Secret variable names must start with
`CODEX_FETCH_SECRET_` and contain only uppercase ASCII letters, digits
and underscores. Missing secrets and invalid rules prevent startup.

For OAuth, replace the header object with the following and supply
`CODEX_FETCH_SECRET_CLIENT` privately.

```json
{
  "type": "oauth",
  "tokenUrl": "https://auth.example.org/token",
  "clientId": "issues-reader",
  "clientSecretEnv": "CODEX_FETCH_SECRET_CLIENT",
  "scope": "issues.read"
}
```

The host uses the client credentials grant with `client_secret_post`.
An existing Authorization header suppresses OAuth. The token endpoint needs
no guest grant. Each grant covers **every path** on one canonical HTTPS
origin (HTTP is available on loopback). List each origin once, omit default
ports and use uppercase methods. Redirects are never followed. The runtime
uses its own direct HTTP transport and does not use the MCP proxy settings.

These grants apply deployment-wide wherever the same QuickJS tools run,
including scheduled and webhook turns and scripts using the one-shot runner.
They are independent of MCP allowlists and approvals. Use narrowly scoped
credentials and trusted APIs. A service can reflect request headers in a
response, and guest code can read and return response data.
