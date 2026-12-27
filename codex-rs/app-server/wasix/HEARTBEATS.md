# Scheduled follow-ups on Wasmer Edge

A heartbeat submits a new Codex turn to an existing durable thread. It runs
without a desktop or an open WebSocket. The server uses the thread ID as the
automation ID. Each thread can have one schedule. Use separate threads for
independent tasks.

## Configure the clock

1. [Deploy a durable app](DURABILITY.md#deploy-a-separate-app) with a trusted
   Responses provider, model and MCP server. Grant only the tools you want
   it to use unattended. All schedules in the app share this configuration.
2. Set a private `CODEX_HEARTBEAT_TOKEN` in the app. Generate at least 32
   random bytes, for example with `openssl rand -hex 32`. This credential
   authorizes only the scheduler POST. WebSocket clients still need a JWT.
   Omitting the token disables both the HTTP route
   and schedule management.
3. Configure one [Wasmer job](https://docs.wasmer.io/edge/configuration/jobs/)
   for the app. Use the following block in a **private** deployment manifest.
   Replace the placeholder with the matching secret before deploying. Wasmer
   stores the literal request body. Treat the configuration and CLI output as
   sensitive.

```yaml
jobs:
  - name: heartbeat
    trigger: "* * * * *"
    retries: 0
    timeout: 900s
    action:
      fetch:
        path: /internal/heartbeat
        method: POST
        body: "REPLACE_WITH_DEDICATED_TOKEN"
        expect:
          status_codes: [200]
```

For the repository's [Edge test app](app.durable.edge.yaml),
[deploy_wasix.py](../../../.github/scripts/deploy_wasix.py) generates the
private request body and matching environment variable on each release.
The entire body is the dedicated token, with a limit of 128 bytes. For
manual checks, an `Authorization: Bearer` header takes precedence over the
body. Keep both values out of source control and logs.

The [synthetic provider](fixture/README.md#verify-live-scheduled-recall)
can verify two scheduled turns that recall a random value from history.
Use a configured model for real follow-ups.

## Schedule a turn

Follow the [WebSocket initialization flow](README.md#client-flow), then
start or resume a durable thread. Send these requests one at a time using
its ID. The example runs at 09:00 UTC on weekdays.

```jsonl
{"id":10,"method":"heartbeat/set","params":{"threadId":"THREAD_ID","instructions":"Check the latest deployment and summarize any failures.","rrule":"FREQ=WEEKLY;BYDAY=MO,TU,WE,TH,FR;BYHOUR=9;BYMINUTE=0"}}
{"id":11,"method":"heartbeat/get","params":{"threadId":"THREAD_ID"}}
```

These methods extend the WASIX protocol. Each returns `result.heartbeat`
with the saved fields and `lastRun`, or null if no schedule exists. The
last run records `dueAt`, `claimedAt`, `turnId` and `status` (`running`,
`completed`, `deferred` or `failed`). A thread with pending recovery records
`deferred` with `reason: "pending-recovery"` and waits for the next occurrence
without failing the tick. Failures can include a `reason` of `invoke-error`,
`timeout` or `interrupted-*` (matching recovery phase, no matching journal, or unavailable journal; legacy `expired-claim`); older records may omit it. Times are Unix seconds in UTC.

- `heartbeat/set` replaces the definition. Set `enabled` to false to pause
  it. Include the previous `startAt` to preserve the interval anchor on edit.
  It defaults to the current UTC minute and must be divisible by 60.
  A schedule can therefore be due on the first tick.
- `heartbeat/delete` takes the same parameters as `heartbeat/get`. It
  stops future runs. Earlier turns and schedule revisions remain on disk.
  A running claim blocks edits and deletion.
- After a background turn, reconnect and send `thread/resume` to see the
  result. An already open socket has a snapshot and gets no background
  notifications.

The supported RRULE subset accepts an optional `RRULE:` prefix and a
positive `INTERVAL`. Omitted clock components come from `startAt`.

| FREQ | Additional fields |
| --- | --- |
| MINUTELY | None |
| HOURLY | BYMINUTE |
| DAILY, WEEKLY | BYDAY, BYHOUR, BYMINUTE |

Use single numeric hours and minutes. BYDAY accepts a comma-separated list
of two-letter weekdays. Weeks start on Monday. The server rejects unsupported
fields, including COUNT, UNTIL and timezone overrides.

## Execution and recovery

The authenticated POST asks the server to check its own UTC clock. Clients
cannot supply a prompt or invocation time on that route. A tick selects the
latest missed occurrence per enabled thread, giving priority to threads
that ran least recently. It processes up to eight runs within a shared
840-second budget (including recovery and scanning), reserving 60 seconds of the 900-second job for dispatch and publication. Other due threads wait for another tick.

The server runs each authenticated tick in a separate Tokio task and waits
for its outcome before responding. Disconnecting the HTTP client stops
waiting but does not cancel the task. The existing tick deadline and claim
still apply. This does not protect against instance suspension or shutdown,
and an uncertain tool outcome still requires the usual recovery checks.

Before inference, the worker publishes a durable claim under
`CODEX_STATE_DIR/codex-threads-v1/heartbeats-v1`. It resumes the thread,
builds the [native heartbeat envelope](../../history/src/heartbeat.rs),
and runs the existing model, MCP and hook pipeline. Only the scheduler
can set the internal `user.heartbeat` marker. The provider sees the
envelope and saved context. The host keeps the marker in durable history.

Overlapping workers compete for the same revision using the
[thread store's atomic rename assumptions](DURABILITY.md#residency-concurrency-and-retention).
A failed run or expired claim consumes that occurrence. At the original tick’s 900-second deadline,
a subsequent scan checks the turn ID in history to reconcile an abandoned
claim. Remote side effects can survive a failed commit. Check them before
retrying manually and avoid simultaneous interactive writes to the same
thread. The append-only journal and thread history need retention planning.
A thread can hold at most 1,024 committed turns.

Run `WASM=target/codex-mcp.webc python3 test_heartbeat.py` after the
[build](README.md#build-and-verify). The test races two Wasmer processes
against the same volume with loopback MCP and Responses fixtures.

### Diagnosing a blocked heartbeat

For an uncheckpointed admission, `thread/recovery/get` may include
`recovery.lastBoundary`: `stage`, `server` and `lastTool`. Names are filtered
ASCII identifiers (128 characters maximum), or null. Older or generic
fences may have no detail. The stage is the last recorded named boundary:

- `intent`: the item passed the journal guard, before the call.
- `dispatchEntered`: the local handler was entered, not proof of network I/O.
- `returned`: the handler returned, possibly with an error.
- `commit`: the turn reached the publication guard, also a Tools write.

None proves a remote effect or authorizes replay. At attempt zero the lease
drop handler writes the current second, whereas a Tools renewal writes
now + 15 seconds. A decrease of 13 seconds therefore fits a drop two seconds
later, not expiry. Check scheduler outcomes and storage errors as well as
request logs; the scheduler deadline is shared across the tick.
