# WASIX App Server feature coverage

This table compares the [native App Server protocol](../../app-server-protocol/src/protocol/common.rs)
with the [WASIX request handlers](src/main.rs) in this checkout.
**New** marks support added since `7f7c9c1`. **WASIX extension** marks
features specific to the Wasmer host.

| Feature | WASIX status | Scope and limits |
| --- | --- | --- |
| [Turn loop](../../core/src/session/turn_loop.rs) | Ported | Both builds share sampling, tool follow-ups, final answer selection and stopping. The [WASIX runtime](../../core/src/wasix.rs) supplies model and tool I/O. |
| [Client protocol](README.md#client-flow) | Partial | Send one JSON object per WebSocket text frame to `/`. `initialize` opens the remote MCP connection. Native stdio and Unix sockets are unavailable. |
| [Text turns](src/turn.rs) | Ported | `turn/start` streams turn and item events, including `item/agentMessage/delta`. Use `turn/interrupt` on the same socket. Only successful turns enter history. |
| [Model backend](README.md#configuration) | Partial | Set `OPENAI_MODEL` and choose an API key or ChatGPT. Only API-key turns allow a `RESPONSES_URL` override. The runtime accepts JSON and server-sent events (SSE). |
| [WebSocket authentication](src/oidc.rs) (#10) | WASIX extension | Configure `APP_TOKEN` for every deployment. Outside ChatGPT mode, `OIDC_ISSUER` also allows RS256 JWTs from that issuer without audience or role filtering. |
| [ChatGPT device-code login](CHATGPT.md) | Ported · **New** | `CODEX_CHATGPT_LOGIN=1` enables one shared account for a private, single-tenant deployment. Supports `account/read`, `account/login/start` with `chatgptDeviceCode`, `account/login/cancel`, `account/logout` and token refresh. |
| [Threads and storage](DURABILITY.md) | Partial | `thread/start` opens one thread per socket. Threads are ephemeral by default. Mount a private volume at `CODEX_STATE_DIR` to enable `thread/resume` by ID with the full model history. |
| [Remote MCP tools](src/mcp.rs) | Partial | One Streamable HTTP server named `remote`. `mcpServerStatus/list` shows allowed tools. `MCP_TOOLS` controls both `mcpServer/tool/call` and ordered model calls. `MCP_TOKEN` is optional. |
| [In-process hooks](README.md#in-process-hooks) (#7) | Partial | Rust callbacks cover session, prompt, model tool calls, interrupt, stop, `AfterAgent` and history. Direct tool calls bypass turn hooks. CLI hook files, subprocesses and MCP hook handlers are unavailable. |
| [Scheduled heartbeats](HEARTBEATS.md) (#12) | WASIX extension | `heartbeat/set`, `heartbeat/get` and `heartbeat/delete` manage one schedule per durable thread. A separately authenticated POST to `/internal/heartbeat` runs due turns with the native heartbeat format. |
| [Client-controlled MCP events](../README.md#client-controlled-subscriptions) (#2) | Not ported | Native clients use `mcpServer/event/stream/start` and `mcpServer/event/stream/stop` for subscriptions with optional wakeups. The WASIX MCP client reads SSE only for matching replies. |
| [Automatic MCP subscriptions](../README.md#automatic-subscriptions) (#4) | Not ported | Native interactive threads can open configured streams, reconnect and wake on events. A WASIX heartbeat runs on a timer. |
| Other MCP features | Not ported | Multiple servers, stdio MCP, resource reads, MCP OAuth and configuration reload. |
| Thread management and compaction | Not ported | Listing, searching, forking, archiving, reverting and compacting threads. Start a new thread when the [context limit](README.md#client-flow) is reached. |
| Other turn modes | Not ported | `turn/steer`, image input, realtime audio, review sessions and subagents. |
| Local tools and approvals | Not ported | Shell, terminal, file editing, local sandbox execution and interactive approvals. Allowed remote tools run automatically with the remote server's permissions. |
| Native settings and extensions | Not ported | Provider catalogs, saved account switching, plugin and skill management, and native configuration APIs. |

For local verification, see the [build instructions](README.md#build-and-verify)
and the tests for [turns and tools](test.py), [restart and resume](test_resume.py),
[scheduled turns](test_heartbeat.py) and [ChatGPT login](test_chatgpt.py).
