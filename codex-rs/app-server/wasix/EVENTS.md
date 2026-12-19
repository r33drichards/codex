# Live MCP events on WASIX

A connected WebSocket can subscribe to events from a Streamable HTTP MCP
server. The server must implement `events/stream` and stream JSON-RPC
notifications in the POST response as server-sent events (SSE). The WASIX
client uses the same bearer, MCP session and protocol version as tool calls.
Only deployment configuration grants event access.

## Configure subscriptions

Set [`MCP_SERVERS`](MULTI_MCP.md) to a JSON object. Omit the legacy
`MCP_URL`, `MCP_TOKEN` and `MCP_TOOLS` variables. For example, this listens
to events without exposing any tools.

```json
{
  "issues": {
    "url": "https://issues.example.com/mcp",
    "tokenEnv": "MCP_TOKEN_ISSUES",
    "tools": [],
    "events": true,
    "wake_on_event": true,
    "subscriptions": [
      {"name": "issue.updated", "arguments": {"project": "codex"}}
    ]
  }
}
```

- `events` allows explicit subscriptions. Defaults to false.
- `wake_on_event` requires `events`. Enabling it lets this source spend
  model credits and trigger calls to the thread's allowed tools. Defaults
  to false. Only enable it for trusted sources.
- `subscriptions` opens automatic streams on each interactive thread start
  or resume when both flags are true. Each entry has a nonempty `name`,
  optional object `arguments` and optional `enabled` (defaults to true).
  Set `enabled` to false to pause an entry. Omit the list for explicit
  subscriptions only. After changing a mounted server configuration, use
  [`config/mcpServer/reload`](MULTI_MCP.md#reloading-the-catalog) to restart
  automatic listeners. Recreate explicit subscriptions after a reload.

Each loaded thread owns its streams. The same event can trigger turns on
multiple threads, including threads on a single connection. Scope the
subscription filters accordingly. Automatic streams have no client
subscription IDs or raw lifecycle notifications. They work without
experimental client methods.

## Control a stream from a client

Negotiate `capabilities.experimentalApi: true` in `initialize`, then start
or resume a thread. Send each request in its own WebSocket text frame.

```json
{"id":3,"method":"mcpServer/event/stream/start","params":{"threadId":"THREAD_ID","server":"issues","subscriptionId":"updates","name":"issue.updated","arguments":{"project":"codex"}}}
```

The client chooses a unique `subscriptionId` on this connection. The
upstream POST uses its own JSON-RPC request ID. Each upstream notification
must include that ID in
`params._meta["io.modelcontextprotocol/subscriptionId"]`. Untagged or
mismatched messages are ignored. The socket receives
`mcpServer/event/stream/notification` with `params.subscriptionId`
and `params.notification` containing the original method and params.
The matching `notifications/events/active` notification precedes the
successful start response. Handle notifications while waiting for replies.

```json
{"id":4,"method":"mcpServer/event/stream/stop","params":{"subscriptionId":"updates"}}
```

Stopping even a pending request cancels its reader, drops queued notices
and attempts `notifications/cancelled` on the MCP connection. Closing the
socket stops all readers. A server's explicit
`notifications/events/terminated` ends its stream. This does not delete
upstream watches.

## Turn behavior and limits

Only a matching `notifications/events/event` with `name` and `data` after
activation can wake the agent. The [native projection](../../core/src/mcp_event_input.rs)
builds a standalone `mcp.event` tool result containing the server, name,
data and optional string `eventId` and `timestamp`. Filter arguments and
transport metadata stay out of model input. Treat all event data as
untrusted. A wake sends normal turn and item notifications without a
client `turn/start` request.

- Each loaded thread processes queued events after its active turn finishes.
  Other threads can process events independently. Each thread supports 64
  streams and a queue of 16 notices that applies backpressure to readers.
  Explicit subscription IDs must be unique across the socket.
  Filter size is limited to 16 KiB and each SSE notification to 64 KiB.
- Each loaded thread admits at most eight event wakes per rolling minute.
  All streams on that thread share the last 128 admitted event identities.
  The cache stores only a digest of the configured server, event name and
  nonempty string `eventId`. An overlapping automatic and explicit subscription
  can therefore wake the agent only once for that event, even across retries.
  Explicit subscribers still receive each raw notification. Events without
  an ID, evicted entries and separately opened threads have no deduplication guarantee.
- If a new event finds the durable thread stale or busy, for example after
  another writer or a scheduled heartbeat advanced the thread, the server
  closes the WebSocket with code `1013` and reason
  `Thread changed or busy. Reconnect and resume.` before invoking the model.
  Reconnect, resume the thread and recreate any explicit subscriptions.
- Startup allows 90 seconds for activation. After activation, five minutes
  without a chunk or a one-hour request lifetime can trigger reconnect.
  Explicit subscriptions retry interrupted active streams up to three
  times with backoff. Automatic listeners also retry transient activation
  failures with backoff up to 60 seconds. Every retry requires fresh activation.
- These listeners last only while an interactive socket and its Wasmer
  process are alive. Resume the thread to restart configured listeners.
  Missed-event replay depends on the upstream MCP server. For work that
  must run with no connected client, see [scheduled heartbeats](HEARTBEATS.md).

Run `WASM=target/codex-mcp.webc python3 test_events.py` after the
[release build](README.md#build-and-verify) to exercise these paths with
loopback fixtures.
