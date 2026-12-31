# Retiring the app-server driver: scope assessment and spike

**Status: spike. Do not merge.** This document assesses what it
would take to absorb the external Python supervisor
(`appserver_driver.py`, ~27 KB, running under
`codex-appserver.service` on the Boat Codex sandbox) into this
fork, so the app-server can host its agent thread by itself. The
accompanying code is a proof of the mechanism, not a finished
port: `--standalone-host` runs the app-server as its own
in-process client and performs most of the driver's jobs. What
remains, and what it costs, is listed job by job below.

## Why the driver exists at all

The app-server is a stdio JSON-RPC process. It cannot be run by
a service manager directly: something has to spawn it, hold the
pipe, speak the initialize handshake, and keep holding the
connection while events drive turns. The driver is that
something, and over December 2026 it grew four more jobs that
production now depends on. Any retirement plan has to place all
five jobs, not just the first.

## The five jobs, one by one

### 1. The initialize handshake, under the stock client's name

The driver initializes with client name `codex_cli_rs`, because
the backend adopts the first client's name as the originator and
serves a different model catalog to anything else — with another
name, `gpt-6.3-astra` turns fail as model-not-found.

**In the fork:** `app-server/src/in_process.rs` already provides
a complete in-process client (`InProcessClientHandle`), used by
embedded consumers, and its `start()` performs the initialize
handshake from caller-supplied `InitializeParams`. **Spike:**
`run_standalone_host` supplies the stock name. Nothing else is
needed here. *Effort: done. Risk: none identified.*

### 2. A dedicated thread, resumed across restarts

Subscriptions are skipped for `SessionSource::Exec` threads
(`core/src/mcp_subscriptions.rs`), and the pre-existing main
session was created by `codex exec` — so the driver owns a
separate thread, persists its ID, and resumes it on every start
(fresh thread if resume fails).

**In the fork:** two pieces of prior art exist. The daemon path
already persists and restores thread runtimes
(`app-server/src/daemon_thread_recovery.rs`,
`MessageProcessor::restore_daemon_threads`), and the fork's own
commits (444679cf0, d4b0069b4) made config-driven subscriptions
activate for interactive threads and reconnect as the same
consumer with a resume cursor. **Spike:** resume-or-start
through the in-process client, ID persisted at
`$CODEX_HOME/standalone-thread-id`; the thread is created by
`thread/start`, so its source is the server's session source,
never Exec. **Remaining:** production should converge the
spike's ID file with the daemon recovery snapshot instead of
keeping two mechanisms; that is a small refactor once the shape
is proven. *Effort: small. Risk: low.*

### 3. Pointing the bridge subscription at the stable inbox

Before spawning, the driver calls `weechat_subscription_set`
through its own bridge session to pin the watch to the stable
`codex-app` inbox (removing the previous watch if the inbox ever
changes) and rewrites the config's subscription arguments to
match.

**Assessment:** this is the job most likely to be already
obsolete. It dates from the December 28 cutover, when the watch
had to exist before the app-server attached. With
replace-on-reconnect and a persisted resume cursor now in the
fork, the app-server's own config-driven subscription activation
should establish the same watch. **But "should" is not proof:**
the retirement checklist below includes a staging test that
attaches a fresh sandbox with no driver-side setup and verifies
wake, replay, and cursor behavior across restarts. If a gap
appears, the fallback is cheap — the same tool call issued
through the in-process client at startup
(`mcpServer/tool/call` is how the driver's watchdog already
reaches the bridge). *Effort: one staging test; small code if
the fallback is needed. Risk: medium until the test runs.*

### 4. The pending-task marker and the one guarded resume

The driver tracks the thread's active turn; when a turn does
substantive work (shell commands, file changes, tool calls
against any MCP server other than the bridge) it persists a
marker, and the matching turn/completed clears it. A marker
surviving a restart means the previous generation died mid-task:
after a 30-second grace window (in case a replayed event starts
a turn on its own), the driver submits exactly one resume turn
with a verify-before-acting prompt. A resume is never itself
resumed.

**Spike:** ported faithfully — same substantive test (now over
typed `ThreadItem`s instead of scraped JSON), same prompt, same
guards, marker at `$CODEX_HOME/standalone-pending-task.json`.
**Remaining:** unit tests for the substantive test and the
marker guards (the Python original has none in-tree either, but
the port is the moment to add them), and the migration note in
the checklist: the marker and thread ID move from `~/astra` to
`$CODEX_HOME`, so a cutover must carry the live thread ID across
or the agent starts a fresh thread and loses its conversation.
*Effort: done in spike; tests small. Risk: low.*

### 5. Forcing a header refresh when the event stream cannot re-attach

The one job the spike does **not** port. The bridge credential
renews in-process for ordinary requests because the rmcp client
re-runs the `http_headers_helper` when a POST is rejected. The
long-lived event-stream GET is different: its headers are cached
when the stream client attaches, so if the Keycloak pass expires
while the stream is down, re-attach loops on 401 and nothing
re-mints. The driver works around this from outside — it scrapes
the app-server's stderr for subscription-retry spam and, on
sustained distress, forces one bridge POST *through* the
app-server purely to refresh the cached headers.

That workaround cannot and should not move in-process: there is
no stderr to scrape, and log-scraping is the wrong layer. The
real fix is in core: when a subscription stream re-attach fails
with 401/403, re-run that server's `http_headers_helper` before
retrying — the same contract the POST path already honors. The
places to look are the stream client construction in
`core/src/mcp_subscriptions.rs` and the rmcp streamable-HTTP
transport it builds on. *Effort: medium — a core change plus a
test double bridge that expires tokens. Risk: medium; this is
the item that decides whether the retirement is safe, because
without it a long outage plus an expired pass can still wedge
the stream until restart.*

### The wrapper's remaining jobs

`codex-appserver-run.sh` also mints a token once at startup as a
gate (proving Keycloak and the client secret work before the
service reports up) and exports the originator override. In
standalone mode the first bridge attach exercises the same path
and the initialize name makes the override unnecessary for the
hosted thread; a failed mint surfaces as a subscription failure
and the unit's `Restart=always` covers boot ordering. The
override stays for the interactive CLI path (`launch-codex.sh`),
which is out of scope here.

## What the spike implements

- `codex-app-server --standalone-host`: assembles the same
  startup inputs `run_main_with_transport_options` builds
  (config, state DB, environment manager, embedded network
  policy) and hands them to the in-process client instead of a
  transport. Divergences from the transport path, all deliberate
  spike simplifications: config errors propagate instead of
  falling back to defaults with warnings, no OTEL/log-DB setup,
  no cloud-skills snapshot.
- `app-server/src/standalone_host.rs`: thread hosting, marker
  tracking, and the guarded resume, as described in jobs 2 and 4.
- Nothing changes on any existing path: the flag is additive and
  defaults off.

**Build status:** verified further than a spike usually gets.
`cargo check -p codex-app-server` passes clean (no errors, no
warnings) with both commits of this PR applied. That required
the drive-by repair described in checklist item 1, which is the
PR's first commit so it can be cherry-picked on its own. The
spike has not been *run* anywhere — compile-checked is not
behavior-checked, and the staging battery in the checklist is
still the gate. The real risks remain jobs 3 and 5, which are
behavioral.

## Retirement checklist (when this is taken past the spike)

1. Reconcile the production delta first: the running binary
   (`2426531e35`) was built from this branch plus an unpushed
   build-sandbox state (the 0.180.0 version stamp). Part of that
   delta is now identified: the branch tip as pushed did not
   compile at all outside test builds, because
   `core/src/mcp_subscriptions.rs` calls `Session::codex_home()`,
   which upstream gates behind `#[cfg(test)]`. The build sandbox
   must have carried a fix that never got pushed. This PR's
   first commit ungates the helper (one line in
   `core/src/session/mod.rs`) and restores a clean check; land
   or discard the rest of the delta so "the branch" and
   "production" mean the same source again.
2. Land job 5's core fix, with its test.
3. Run the staging battery against the staging bridge pair:
   wake-and-reply, stream alive past the platform's 900-second
   edge limit, restart mid-turn → exactly one resume, token
   expiry crossed during an outage → stream re-attaches unaided,
   job 3's no-driver-setup subscription test.
4. Migrate state: copy the live thread ID into
   `$CODEX_HOME/standalone-thread-id` on the sandbox.
5. Swap the unit: `ExecStart` becomes the app-server binary with
   `--standalone-host` (wrapper, driver, and the startup token
   gate retire; the header helper stays — it is config, not
   driver). Restart, verify through `#codex`, and prove the old
   driver process is gone and cannot act.
6. Update the agent-infra repository: the driver file leaves
   `modules/boat-agent/files/`, the auth and add-an-agent docs
   change, and this document's checklist is marked done.

## Effort summary

| Item | Size | Risk |
| --- | --- | --- |
| Job 1 — originator handshake | done (in-process client exists) | none |
| Job 2 — thread hosting | done in spike; converge with daemon recovery later | low |
| Job 3 — inbox setup | one staging proof; small fallback if needed | medium until proven |
| Job 4 — marker + guarded resume | done in spike; add unit tests | low |
| Job 5 — stream header refresh | one core change + test | medium — the gating item |
| Cutover + docs | a careful afternoon | low |
