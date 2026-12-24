# Subagents on WASIX

The parent model and its direct children have four collaboration tools by
default. Set `CODEX_SUBAGENTS=0` to disable delegation. Ask the parent to
delegate two independent checks, wait for both results and compare them.
Clients send an ordinary
[`turn/start`](README.md#client-flow) and receive `collabAgentToolCall`
items through `item/started` and `item/completed`.

Each child uses a fresh Codex thread, its parent's account and in-process
hooks, and its own MCP connections when the parent has remote tools. The
parent's current model is the default. Set `model` to select another model
from `OPENAI_MODEL` and `CODEX_AVAILABLE_MODELS`. The server checks the
allowlist again when resuming a worker. A webhook with remote tools disabled also disables them for
its descendants. Extra model requests count against the same provider limits.
Children can run allowed MCP tools concurrently. Prefer read-only tools
if independent writes could conflict.

The default delegation depth is two. Set `CODEX_SUBAGENT_MAX_DEPTH` from
0 (disable delegation) to 8 (allow a chain up to the worker budget). The
root thread is depth 0. At the depth limit agents receive only the remote
MCP catalog. Each agent can message,
wait for and close only its own direct children. A child collects and reports
its own delegated results to the parent. Descendants do not inherit the
parent's JavaScript runtime, server pipe, skills or plugin tools.

## Model tools

| Tool | Arguments | Result |
| --- | --- | --- |
| `spawn_agent` | `message`, optional `model`, `fork_context` and `timeout_ms` | Returns `agent_id` immediately. The child starts with empty history by default. |
| `wait_agent` | `targets` array of child IDs, optional `timeout_ms` | Returns `status` keyed by child ID once any target finishes, or `timed_out: true`. A timeout leaves the child running. |
| `send_input` | `target`, `message`, optional `interrupt` and `timeout_ms` | Returns `submission_id`. Messages run in order with shared child history. Interrupt cancels unfinished work and discards earlier queued messages. |
| `close_agent` | `target` | Stops the child and returns `previous_status`. |

Wait for remaining children by passing only their IDs. After a follow-up,
wait reports the latest submission. A completed status carries the child's
final answer. Intermediate responses and MCP calls stay in the child history.
Delegated messages and results can appear in the parent's saved model
history, and a completed wait item can include the final answer.

## Fork the current conversation

For example, the model can call `spawn_agent` with the following arguments
when `reviewer` is an available model.

```json
{"message":"Check the proposed change","model":"reviewer","fork_context":true}
```

The child receives a copy of the input to the parent's latest model
request followed by its task. This includes the current user message and
earlier completed tool calls and results. The spawn call itself, sibling
calls in the same batch and subsequent parent activity stay out of the
copy. Tool permissions and worker limits still apply. Forking can share
sensitive context with another model and uses additional storage and
input tokens. A durable child keeps the copy across restarts. The copied
context counts against its history budget and creates no public turns.

## Durable children

By default, durable threads on a [private volume](DURABILITY.md) configured
with `CODEX_STATE_DIR` keep live workers between successful turns on the
same connection. Set `CODEX_PERSISTENT_SUBAGENTS=0` to end workers after
each turn and stop saving child history. Ephemeral threads always use
turn-scoped children.
Use `close_agent` to release slots. The child history remains on the private
volume under its parent's ID. The same rule applies to all descendants,
which only their direct parent can list and resume. Resumed workers keep
their saved model selection even if their parent has since switched models.

After the root turn commits, a running child can finish its answer, collect
results and close workers. New MCP calls and further delegation require a
fresh submission from the parent. Wait for tool-dependent work before
finishing the root turn, or use `send_input` in a later turn to continue it.

After reconnecting, resume the parent. Its model can call `list_agents`
with an empty object for up to 256 child IDs, then `resume_agent` with
`{"target":"CHILD_ID"}` and `send_input` for follow-up work. Only committed
submissions survive process loss. In-flight operations and queued messages
are never replayed automatically. Check external effects before retrying.
Forking the parent does not give the copy access to its children.

## Default limits and lifetime

- Each delegating turn can submit eight messages including initial tasks.
  Each WASIX process allows eight live workers shared across all sockets,
  children and their descendants. A full pool rejects further spawns immediately.
  Completed workers retain their slots until closed or their session ends.
- Child messages and final answers are limited to 16 KiB each. Child submissions
  have no timeout by default. For `spawn_agent` and `send_input`, set
  `timeout_ms` to 1–86,400,000 to limit the child turn. Expiry returns an
  error status. A wait accepts 1 to 3,600,000
  milliseconds and defaults to 30,000.
- Without durable children, descendants end with the parent turn. Closing a
  child ends its descendants too. An interrupt or disconnect stops active
  child work. Closing or interrupting a child cannot undo an external
  tool request that already reached the server.

## Verify locally

After the [release build](README.md#build-and-verify), run the packaged
test with simulated model and MCP endpoints.

```sh
WASM=target/codex-mcp.webc python3 test_agents.py
```
