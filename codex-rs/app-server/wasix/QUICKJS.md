# Embedded QuickJS

The WASIX binary embeds [mcp-js-runtime at 8e7c4d6](https://github.com/r33drichards/mcp-js/tree/8e7c4d6f22921a5ba0a62062d25ed25000d29eab/mcp-js-runtime).
The lockfile pins this revision because the published 0.1.0 predates live
cells. The model still runs at the configured provider. No JavaScript
service, native V8 binary or gRPC host is required.

| | `run_js` | `exec` and `wait` |
|---|---|---|
| Input | Function with a JSON `code` string | Raw JavaScript or TypeScript in a custom tool, followed by a JSON function if needed |
| Output | One JSON report with console output | Incremental text from `text()` and console output, plus progress via `notify()` |
| Allowed MCP tools | `mcp.listTools('host')` and `mcp.callTool` | `ALL_TOOLS` and `tools.<name>(args)` through the same MCP bridge |
| Values between calls | None | Explicit JSON values in the thread store |
| Guest execution limit | 5 seconds | 30 seconds per cell including time between observations |

## Code Mode

Parent turns use the native [session traits](../../code-mode-protocol/src/session.rs)
through the [QuickJS adapter](src/code_mode/session.rs). Both paths use
the [shared Rust Runtime API](https://github.com/r33drichards/mcp-js/blob/8e7c4d6f22921a5ba0a62062d25ed25000d29eab/site-docs/reference/uniffi-bindings.md#rust-execution-api).
Code Mode opens one runtime per parent turn. Each `exec` submits an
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
original exec call ID. WASIX supports text output. The native image and
audio helpers are unavailable.

Finish cells before ending a turn. Live workers stop at turn end. A later
cell can read `text(load("last"))` in the same thread. Missing keys return
`undefined`. Only values saved with `store` persist. Each cell sees the
values at launch plus its own writes. A running cell keeps its initial view
of other cells' values. `load` returns a fresh copy.

The adapter stages each write synchronously in the parent turn's JSON map.
If A stores 42 and blocks on MCP, B can read 42. Cancelling A stops future
writes. C can still read 42. A failed or interrupted **turn** discards every
staged write. A successful turn saves changes with its thread revision.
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

## Deployment and limits

- Set `CODEX_CODE_MODE=0` to keep only `run_js` when a provider cannot
  accept custom tools or Lark grammars.
- Set `CODEX_QUICKJS=0` to disable all three model tools. They are
  enabled by default for parent turns, including scheduled and event
  turns, and unavailable through `mcpServer/tool/call`.
  Child agents only have their MCP tools.
- The guest receives no app credentials, environment variables, host
  filesystem, subprocess API, arbitrary network fetch or remote imports.
  The local Rego policy grants the host catalog and calls to its tools.
  The catalog excludes `run_js` itself, other host functions and subagents.
  Choose narrow MCP allowlists. Allowed remote actions can have side effects.
- Both paths share two worker slots per process. Each call allows 32 KiB
  of source, a 16 MiB QuickJS heap and 256 KiB of output. The app waits up
  to seven seconds for `run_js` including TypeScript preparation. A Code
  Mode cell allows 4096 events. Output, notifications and private writes
  share this event and byte budget. A thread can store up to 1024 keys
  in 256 KiB of JSON. Each observation defaults to 10,000 tokens.
- QuickJS accepts a catalog of up to 256 tools and 1 MiB in total.
  Each tool result is limited to 1 MiB. Discovery and calls share a budget
  of 16 operations. Nested calls also count toward the parent model step's
  limit of 32 tool calls. A timeout or invalid result can follow a successful
  remote action. Check its state before retrying.
- When quoted JSON and source together exceed the runtime's 256 KiB request
  limit, the adapter supplies the map through a local, read-only callback.
  This uses one catalog slot and a local call. It sends no state to any
  remote server. If the combined catalog exceeds the runtime limits, that
  cell can still read its state but cannot discover or call remote tools.
- Interrupting the turn closes the dispatch channel. An already-started
  remote action may complete. A running guest can occupy its slot until
  the interpreter deadline. The engine, TypeScript compiler and app share
  a process. The JS heap limit does not cap total process memory.
  A fatal interpreter error can stop the app server.
- This dependency is [AGPL-3.0-only](licenses/mcp-js-runtime-AGPL-3.0-only.txt).
  Review the license and [third-party notices](licenses/mcp-js-runtime-notices.txt)
  when distributing the binary or serving it over a network. Disabling
  execution at runtime leaves the dependency linked.
