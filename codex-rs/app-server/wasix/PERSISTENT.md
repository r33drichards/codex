# Reasoning effort and Persistent mode

Select `persistent` to give the model follow-through instructions and a
renewable UTC deadline. **On a durable thread, an unfinished interactive
turn can continue after you disconnect or the server restarts.** Use
`turn/interrupt` to stop a live turn. Closing the socket leaves the work
eligible for recovery.

## Start a turn

Configure [model access](README.md#configuration). For recovery, mount a
[private volume](DURABILITY.md) at `CODEX_STATE_DIR` and keep the same mount
on redeploy. Pin `OIDC_SUBJECT` to the owner. Everyone authorized for this
deployment shares one tenant and can use the configured tools, spend model
credits and cancel pending work. [ChatGPT](CHATGPT.md) requires this subject
restriction and the same `CODEX_CHATGPT_AUTH_KEY` across restarts.

Connect to `wss://YOUR_APP/` with `Authorization: Bearer <JWT>` on the
[WebSocket upgrade](README.md#websocket-authentication).
Initialize the connection and sign in to the model
provider if needed. Send one JSON object per frame and wait for each request's
reply. Replace `THREAD_ID` with `result.thread.id` from request 2.

```jsonl
{"id":1,"method":"initialize","params":{"clientInfo":{"name":"demo","version":"1"}}}
{"method":"initialized"}
{"id":2,"method":"thread/start","params":{"reasoningEffort":"persistent"}}
{"id":3,"method":"turn/start","params":{"threadId":"THREAD_ID","input":[{"type":"text","text":"Compare daily and weekly backups for a small shop. Check the tradeoffs and recommend a schedule."}]}}
```

Check that `result.thread.ephemeral` is `false` for recovery. Save the thread
ID and `result.turn.id` from request 3. The server records the pending turn
before acknowledging a durable Persistent request. Watch for `turn/completed`
on the original connection. Send `turn/interrupt` on that socket to stop
a running turn.

```jsonl
{"id":4,"method":"turn/interrupt","params":{"threadId":"THREAD_ID","turnId":"TURN_ID"}}
```

An acknowledged interrupt clears the recovery record. A turn that reports
`failed` also ends without automatic resubmission.

## Select effort

Use lowercase `low`, `medium`, `high`, `xhigh`, `max`, `ultra` or `persistent`.
The server accepts `thread/start` with either `reasoningEffort` or
`config.model_reasoning_effort`. Conflicting settings, unknown values and
non-string efforts other than `null` return `-32602`. A client implementing
`/persistent` should set the effort field. Sending the command as text passes
it to the model.

To switch back to ordinary reasoning on the next turn, send an explicit effort.

```jsonl
{"id":5,"method":"turn/start","params":{"threadId":"THREAD_ID","effort":"high","input":[{"type":"text","text":"Summarize the findings."}]}}
```

- `turn/start.effort` applies immediately. A successful commit makes it the
  thread default. Failed or interrupted overrides leave the prior selection
  intact. Omitted or `null` effort inherits the current setting.
  `turn/start.model` likewise selects an available model (below) for the
  turn and, on commit, as the thread default.
- `thread/settings/update` with `{"threadId": "...", "effort": "persistent"}`
  records a next-turn default and acknowledges immediately, including
  mid-turn; the running turn is unchanged and the overlay is consumed by
  the next successful turn commit (explicit `turn/start` model/effort
  still wins). On a durable thread the update is persisted; on a loaded
  ephemeral thread it applies in memory only. An unknown thread ID
  returns `-32602`.

## Select a model per thread

`OPENAI_MODEL` is the deployment default. Set `CODEX_AVAILABLE_MODELS` to a
comma-separated allowlist of additional model IDs the same credentials and
endpoint can serve; `model/list` reports all of them, with only
`OPENAI_MODEL` marked default. Select one at `thread/start`, per turn with
`turn/start.model`, or for subsequent turns with `thread/settings/update`:

```jsonl
{"id":6,"method":"thread/settings/update","params":{"threadId":"THREAD_ID","model":"MODEL_ID","effort":"high"}}
```

WASIX extensions over upstream `thread/settings/update`: `reasoningEffort`
aliases `effort` (conflicting values return `-32602`), and an explicit
`null` `model` or `effort` resets that field to the configured default
(`OPENAI_MODEL` / `CODEX_REASONING_EFFORT`) instead of leaving it
unchanged. Omitted fields are unchanged, and an empty patch is a no-op.
Models outside the allowlist and other substantive settings return
`-32602`. A non-empty update emits `thread/settings/updated` with the
full upstream `threadSettings` object (canonical `effort` field) after
the result, honoring notification opt-outs.

The selection applies to the next interactive, heartbeat, webhook and
MCP event turn, and to manual compaction. Child agents inherit the
parent turn's model; a resumed child keeps its own committed selection.
Recovery of an unfinished Persistent turn is not frozen to the
interrupted turn's model: it uses the thread's current effective model,
so a settings update while recovery is pending changes the recovery
model.
- `thread/start` and `thread/resume` report the selection in
  `result.reasoningEffort` when set and the effective model in
  `result.model`. Resume takes `threadId` and optional `excludeTurns`;
  an available `model` is accepted but ignored (the committed selection
  plus pending overlay wins), an unknown model returns `-32602`.
- `CODEX_REASONING_EFFORT` sets the deployment default for threads without a
  saved selection. Leaving it unset preserves provider defaults. API-key
  requests omit effort and ChatGPT Responses Lite defaults to `low`.
- The [bundled Astra profile](../../models-manager/models.json) maps `ultra`
  to `xhigh` and `persistent` to the internal wire value `disabled`. Pass
  `persistent` to the app server. It adds the native task and follow-through
  guidance adapted to WASIX tools. Both presets preserve the selected model
  and [subagent defaults](AGENTS_WASIX.md). Verify that the provider accepts
  the wire value.

## Renewable budgets

Each Persistent turn starts its own clock. For each parent model request,
the server adds the current UTC time and task deadline to the instructions.
These reminders stay out of saved conversation history.

| Setting | Default | Effect |
| --- | --- | --- |
| `CODEX_PERSISTENT_BUDGET_SECONDS` | `86400` | Positive duration from turn start or the last renewal to the deadline |
| `CODEX_PERSISTENT_REFRESH_SECONDS` | `43200` | Minimum interval between renewals. Use `0` for a fixed deadline |

Both settings take unsigned 32-bit integers. Invalid values or an invalid
deployment effort fail startup. For a turn starting Monday at 08:00 UTC,
the initial deadline is Tuesday at 08:00. If the first request after the
12-hour interval arrives Monday at 20:15, the new deadline is Tuesday at
20:15. Recovery uses the saved clock and intervals, including time offline.

The deadline guides the model. It does not start another turn, wake a
suspended instance, or extend the [request and step limits](README.md#client-flow).
A turn can finish early. [Heartbeats](HEARTBEATS.md), WebSocket
[MCP event turns](EVENTS.md) and signed HTTP webhook turns inherit the
thread effort and start a fresh budget. Only durable interactive Persistent turns get
automatic unfinished-turn recovery.
Ephemeral threads still receive the instructions and clock.

## Check recovery after a disconnect

Reconnect with a fresh JWT and initialize a **new socket**. Resume the
original thread and query its outstanding work. Keep `excludeTurns` unset
to receive completed turns.

```jsonl
{"id":1,"method":"initialize","params":{"clientInfo":{"name":"demo","version":"1"}}}
{"method":"initialized"}
{"id":2,"method":"thread/resume","params":{"threadId":"THREAD_ID"}}
{"id":3,"method":"thread/recovery/get","params":{"threadId":"THREAD_ID"}}
```

`result.recovery` is `null` when no pending turn remains. Otherwise it
contains `turnId`, `status` and `attempts`, the number of automatic recovery
attempts excluding the original turn.

| Status | Action |
| --- | --- |
| `ready` | Wait for the worker to claim the saved turn. |
| `running` | The turn has a lease or is awaiting lease expiry. Check again before resubmitting anything. |
| `blocked` | Check the transcript, deployment configuration and external tool effects before cancelling or submitting new work. |

While work is pending, new turns and compaction on the thread are blocked.
Look for the saved turn ID in `result.thread.turns` from `thread/resume`.
Status checks do not refresh an open socket's history or replay streamed
notifications. If the worker finished after you resumed, initialize another
fresh socket and resume again to retrieve the result.

To abandon pending recovery, use its exact turn ID on a connection that
has opened the durable thread.

```jsonl
{"id":4,"method":"thread/recovery/cancel","params":{"threadId":"THREAD_ID","turnId":"TURN_ID"}}
```

Success returns an empty `result` object. Cancellation can fail if the turn changed, a
tool may be running or a commit is underway. Check status again. Neither
cancellation method undoes remote actions or charges.

## Resolve a lost MCP acknowledgement

A durable Persistent turn records each direct MCP dispatch and its result.
If the last result was saved, recovery continues from it automatically.
If the process stops before recording the result or the call times out
without an acknowledgement, `thread/recovery/get`
returns a blocked turn with `pendingCall`. Use its `server`, `tool`, `arguments`
and `id` to check the external service's actual outcome. Keep the turn
blocked while the outcome is unknown. A lost acknowledgement alone cannot
tell you if a write took effect.

Once verified, an authenticated WebSocket operator can supply the outcome.
The QuickJS pipe cannot attest to it. Use the exact thread, turn and pending
call IDs and a short, nonempty explanation (up to 64 KiB). This text is
recorded in history and sent to the model. Do not include credentials.

```jsonl
{"id":5,"method":"thread/recovery/resolve","params":{"threadId":"THREAD_ID","turnId":"TURN_ID","callId":"CALL_ID","status":"completed","text":"Order 123 was created."}}
```

Use `completed` for confirmed success or `failed` for a confirmed error.
The server records this as an operator-confirmed tool result and returns
`{}`. The recovery worker then rechecks the saved account, configuration,
history and remaining attempt budget. Check status again after a race
or error. This RPC never dispatches a tool or resets the retry budget.
Later calls in the interrupted batch that had not started are marked as
skipped for the model. The model can still request new actions.

This path covers batches consisting entirely of direct MCP calls, starting
at a safe checkpoint. Mixed batches with host tools, active child agents,
live JavaScript cells, exhausted retries, and older recovery records without
call information can still require cancellation. The generic MCP transport
provides no universal lookup by request ID.

## What the server can recover

- After any automatic compaction, the server saves the validated input,
  original turn ID, thread revision and effort. Before a safe model request
  it checkpoints completed tool calls and results, turn progress, the clock
  and available Code Mode JSON state. The checkpoint payload limit is
  12 MiB. Protect the volume like the transcript.
- A running server scans on startup and waits three seconds between scans.
  A killed worker's lease expires after 15 seconds. The server allows up to
  three automatic recovery attempts, each capped at 1,800 seconds. A suspended
  Edge instance needs traffic to wake it. The [authenticated heartbeat job](HEARTBEATS.md#configure-the-clock)
  allows up to 60 seconds for a recovery scan even without a thread schedule.
- Recovery reopens the model and MCP clients. It checks the saved thread
  revision, expanded input including skill instructions, deployment settings
  for model, owner and tool routing, and the ChatGPT login identity.
  Changes to the effective subagent settings or enabled skill scripts can
  block recovery, including when an upgrade enables tools by default.
  Drain pending work before an upgrade. A turn already committed under
  the same ID takes precedence.
- The worker may repeat an interrupted model request and incur another
  charge. It skips tool results already saved at a safe checkpoint. A crash
  during a tool batch, live subagent or yielded JavaScript session, or final
  publication can leave effects uncertain and block replay. Check the remote
  service before retrying. Exactly-once remote execution is not guaranteed.

## Verify locally

[Build the package](README.md#build-and-verify) and run the loopback fixtures.

```sh
WASM=target/codex-mcp.webc python3 test_persistent.py
WASM=target/codex-mcp.webc python3 test_recovery.py
```

The first test checks invalid settings, selection across turns and restarts,
a ten-second budget with two-second renewal, and heartbeat inheritance.
The restart test kills Wasmer during a follow-up model request, starts two
workers on the same local volume and checks that the original turn completes
once without repeating the saved tool call. It also covers interruption,
cancellation and operator resolution of blocked calls without duplicate writes, and recovery of
Code Mode JSON state after a WebSocket disconnect.
