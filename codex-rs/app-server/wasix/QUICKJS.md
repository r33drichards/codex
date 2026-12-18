# Embedded QuickJS

The normal app server binary includes
[mcp-js-runtime 0.1.0](https://crates.io/crates/mcp-js-runtime/0.1.0).
A parent turn can call `run_js` to evaluate JavaScript or TypeScript
inside the WASIX process. The model still runs at the configured provider.
There is no extra listener or JS service to deploy.

## Use it

Follow [build and verify](README.md#build-and-verify). Set
`MCP_SERVERS={}` for computation alone. For example, ask the model to
use `run_js` to compute a product. The function takes a single string.

```json
{"code":"const numbers: number[] = [2, 3, 7]; console.log(numbers.reduce((a, b) => a * b))"}
```

The model receives a function result containing `{"output":"42"}`.
Use `console.log` for output. Top-level await is available. Each call
has a fresh context. TypeScript types are stripped without type checking.
There are no resumable cells or native Code Mode `exec` and `wait` tools.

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
dispatched action. Only the script's return value is added to the model
input as a tool result. Nested arguments and results can still appear in
the client transcript, including on the durable volume. A hook veto
stops the turn even if JavaScript catches an exception.

## Deployment and limits

- Set `CODEX_QUICKJS=0` to remove the function at runtime. It is enabled
  by default. It is a model tool, unavailable through `mcpServer/tool/call`.
  It is available to parent turns, including scheduled and event turns.
  Child agents only have their MCP tools.
- The guest receives no app credentials, environment variables, host
  filesystem, subprocess API, arbitrary network fetch or remote imports.
  The local Rego policy grants the host catalog and calls to its tools.
  The catalog excludes `run_js` itself, other host functions and subagents.
  Choose narrow MCP allowlists. Allowed remote actions can have side effects.
- Limits per call include 32 KiB of source, a 16 MiB QuickJS heap and
  five seconds of guest execution. The app waits up to seven seconds
  including TypeScript preparation and allows two concurrent interpreter
  workers per process. Console output is limited to 256 KiB.
- QuickJS accepts a catalog of up to 256 tools and 1 MiB in total.
  Each tool result is limited to 1 MiB. Discovery and calls share a budget
  of 16 operations. Nested calls also count toward the parent model step's
  limit of 32 tool calls. A timeout or invalid result can follow a successful
  remote action. Check its state before retrying.
- Interrupting the turn closes the dispatch channel. An already-started
  remote action may complete. A running guest can occupy its slot until
  the interpreter deadline. The engine, TypeScript compiler and app share
  a process. The JS heap limit does not cap total process memory.
  A fatal interpreter error can stop the app server.
- This dependency is [AGPL-3.0-only](licenses/mcp-js-runtime-AGPL-3.0-only.txt).
  Review the license and [third-party notices](licenses/mcp-js-runtime-notices.txt)
  when distributing the binary or serving it over a network. Disabling
  execution at runtime leaves the dependency linked.
