# Subagents on WASIX

Set `CODEX_SUBAGENTS=1` to expose four collaboration tools to the parent
model. The default is off. Ask the parent to delegate two independent
checks, wait for both results and compare them. Clients send an ordinary
[`turn/start`](README.md#client-flow) and receive `collabAgentToolCall`
items through `item/started` and `item/completed`.

Each child uses a fresh Codex thread, the configured model and account,
the same in-process hooks, and its own connection to each configured MCP
server. Extra model requests count against the same provider limits.
Children can run allowed MCP tools concurrently. Prefer read-only tools
if independent writes could conflict.

## Model tools

| Tool | Arguments | Result |
| --- | --- | --- |
| `spawn_agent` | `message` | Returns `agent_id` immediately. The child receives the task text and starts with empty history. |
| `wait_agent` | `targets` array of child IDs, optional `timeout_ms` | Returns `status` keyed by child ID once any target finishes, or `timed_out: true`. A timeout leaves the child running. |
| `send_input` | `target`, `message`, optional `interrupt` | Returns `submission_id`. Messages run in order with shared child history. Interrupt cancels unfinished work and discards earlier queued messages. |
| `close_agent` | `target` | Stops the child and returns `previous_status`. |

Wait for remaining children by passing only their IDs. After a follow-up,
wait reports the latest submission. A completed status carries the child's
final answer. Intermediate responses and MCP calls stay in the child history.
Delegated messages and results can appear in the parent's saved model
history, and a completed wait item can include the final answer.

## Durable children

Set `CODEX_PERSISTENT_SUBAGENTS=1` alongside `CODEX_SUBAGENTS=1` and
`CODEX_STATE_DIR`. A durable parent keeps live workers between successful
turns on the same connection. Each submission can run for up to 15 minutes.
Use `close_agent` to release slots. The child history remains on the private
volume under its parent's ID.

After reconnecting, resume the parent. Its model can call `list_agents`
with an empty object for up to 256 child IDs, then `resume_agent` with
`{"target":"CHILD_ID"}` and `send_input` for follow-up work. Only committed
submissions survive process loss. In-flight operations and queued messages
are never replayed automatically. Check external effects before retrying.
Forking the parent does not give the copy access to its children.

## Default limits and lifetime

- A parent turn can own four children at once and submit eight messages
  including initial tasks. Each WASIX process allows eight live children.
- Child messages and final answers are limited to 16 KiB each. A child
  submission times out after 120 seconds. A wait accepts 1 to 60,000
  milliseconds and defaults to 30,000.
- Children receive only the remote MCP catalog. Context forking, child
  model selection and nested delegation are unsupported.
- Child sessions end with the parent turn, including on disconnect or
  interruption. Closing or interrupting a child cannot undo an external
  tool request that already reached the server.

## Verify locally

After the [release build](README.md#build-and-verify), run the packaged
test with simulated model and MCP endpoints.

```sh
WASM=target/codex-mcp.webc python3 test_agents.py
```
