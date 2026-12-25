# WASIX app-server feature coverage

This table compares the [native app-server protocol](../README.md) with
the [WASIX server](src/main.rs) in this checkout. Ported means the named
workflow runs in the WASIX guest. Partial describes a supported subset.
Deployment manifests can leave optional features disabled.

| Feature | WASIX status | Behavior and limits |
| --- | --- | --- |
| Model retries (#58) | Partial | Sampling and compaction retry the same prompt, not completed tools. See [recovery limits](#model-request-recovery). |
| [Turn loop](../../core/src/session/turn_loop.rs) | Ported | The shared driver controls model sampling, ordered tool follow-ups, final answer selection and stopping. |
| [Client protocol](README.md#client-flow) | Partial | WebSocket JSON at `/`, initialization, streamed items and deltas, turn interruption and queued steering. Up to 16 concurrent threads per socket, live resume, loaded list, unsubscribe, lifecycle notices, opt-outs, structured responses and a [Python SDK bridge](README.md#python-sdk). Notifications and loaded state are connection-local. See the [native and SDK comparison](COMPATIBILITY.md). |
| [Model backend](README.md#configuration) | Partial | JSON and SSE Responses API calls with an API key or ChatGPT. Only API-key mode allows `RESPONSES_URL`. |
| [Reasoning effort](PERSISTENT.md#select-effort) | Ported | Deployment default, thread selection and overrides saved on successful turns. Provider support varies. |
| [Persistent mode](PERSISTENT.md#renewable-budgets) | Partial | Astra follow-through instructions, UTC time and renewable turn deadlines. Select via protocol fields. No CLI command parser. |
| [Unfinished turn recovery](PERSISTENT.md#check-recovery-after-a-disconnect) | Host feature | Durable interactive Persistent turns can resume at safe model requests. Recorded direct MCP results can be restored. Operators can resolve a lost acknowledgement with `thread/recovery/resolve`. Unknown effects block automatic replay. |
| [Incoming authentication](src/oidc.rs) | Host feature | RS256 JWT required. The server checks issuer, audience and lifetime, and requires an exact subject for ChatGPT. |
| [ChatGPT device login](CHATGPT.md) | Ported | Sign in, cancel, read account and sign out. A private app uses one account by default. Optional encrypted storage supports switching between two device logins. Standard ChatGPT backend only. |
| [Automatic refresh](src/account/session.rs) | Ported | Rotation before expiry, forced refresh and one recovery attempt after a model HTTP 401. |
| [Encrypted credentials](src/account/vault.rs) | Ported | Optional private volume and separate key. Authenticated encryption covers the account record. Threads and tool results are stored separately. |
| [ChatGPT heartbeats](HEARTBEATS.md) | Ported | Scheduled turns restore the same managed login after restart. The Edge timer needs its own secret. |
| [Durable threads](DURABILITY.md) | Partial | [History pages](HISTORY.md), list, search, names, Git metadata, read receipts, attachments, archive, unarchive, revert, rollback and deletion. A stored thread can fork into memory or onto the volume. [Projects, ordered sections and saved side chats](ORGANIZATION.md) use durable storage. |
| [Submission queue](README.md#queued-input) | Partial | Experimental add, list, update, reorder, delete and start. Queue order and edits survive restart. Resume the durable thread and explicitly start pending work. Admission consumes the item. |
| [Model deadlines](README.md) | Ported | Configurable 300-second idle timeout; no total streaming cap. |
| [Remote MCP tools](MULTI_MCP.md) | Ported | Zero to 16 named Streamable HTTP servers with independent credentials, headers, startup/tool deadlines, sessions and tool allowlists. Legacy single-server configuration still works. |
| [Explicit subscriptions](EVENTS.md) (#2) | Ported | Experimental clients can start and stop named MCP streams on an open thread. |
| [Automatic subscriptions](EVENTS.md#configure-subscriptions) (#4) | Ported | Configured listeners open on interactive thread start and resume, and reconnect with backoff. |
| [Event-triggered turns](EVENTS.md#turn-behavior-and-limits) | Ported | Opt-in wakeups deliver native MCP tool results. Listeners need a live connection. Deduplication and rate limits apply per loaded thread. |
| [Context compaction](COMPACTION.md) | Ported | Manual or threshold-based model summaries. Public transcript survives restart. Compaction does not reclaim volume space. |
| [Embedded QuickJS](QUICKJS.md) | Partial | One-shot JS/TS and native Code Mode `exec`/`wait` sessions with hooks, MCP tools and per-thread JSON storage. Code Mode supports text, inline images and audio. Yielded cells survive successful turns on the same open thread with no default execution deadline. Operators can set a 1–300 second limit. Only committed JSON survives reconnect. Opt-in self-pipe to the app server. |
| [Subagents](AGENTS_WASIX.md) | Partial | Delegation through grandchildren is enabled by default. Eight live workers per process. Durable threads save committed child history by default. Children can select an allowed model and fork parent context. Configure depth from 0 to 8. |
| [Skills and plugins](EXTENSIONS.md) | Partial | Opt-in agent-created instruction skills, mounted SKILL.md and plugin manifests, discovery, explicit references and on-demand skill loading. Local marketplace, persistent install and enablement, declarative hooks and plugin HTTP MCP servers. The server discovers `/extensions` and runs [QuickJS scripts](SCRIPTS.md) by default. No remote marketplace downloads, shell scripts or subprocesses. |
| [Multimodal input](MULTIMODAL.md) | Partial | Text, image and audio, including provider file IDs. Model support varies. Local paths, uploads and live audio are unavailable. |
| [In-process hooks](README.md#in-process-hooks) | Partial | Lifecycle, tool, interrupt, stop, AfterAgent and history callbacks. No subprocess or CLI hook files. |
| [Scheduled heartbeats](HEARTBEATS.md) | Host feature | One schedule per durable thread. Wasmer calls a separately authenticated endpoint that runs due turns, including without a connected client. |
| [MCP OAuth and resources](MULTI_MCP.md#oauth-and-resources) | Partial | Browser PKCE, client credentials, token renewal, exact-URI discovery and reads. Explicit configuration reload. No dynamic registration, templates or stdio. |
| Other turn modes | Not ported | Realtime audio and review sessions. |
| Other session services | Not ported | Goals, long-term memory, prediction, raw item injection, live environment attachment and background terminals. |
| [MCP approvals and elicitation](ELICITATION.md) | Partial | Opt-in interactive tool approval and SSE forms. No URL or biometric prompts. |
| Local tools | Intentionally excluded | Terminal, shell, file editing and local sandbox execution. Allowed remote tools run with the remote server's permissions. |
| [Models and settings](DISCOVERY.md) | Partial | Deployment model allowlist (`OPENAI_MODEL` + `CODEX_AVAILABLE_MODELS`) and provider discovery, per-thread model/effort settings with `thread/settings/updated`, config reads and opt-in writes for reasoning defaults and plugin enablement. Optional API-key gateway edits use operator-approved URL and credential pairs. ChatGPT deployments can enable saved account switching. |

See [build and verification](README.md#build-and-verify). The
[workflow](../../../.github/workflows/wasmer-edge.yml) uses synthetic
services. Real ChatGPT authorization is a separate operator action.

## Model request recovery

The WASIX HTTP adapter has no native model WebSocket fallback or provider
retry settings. Each logical sample (including a compaction summary) gets
four request retries for transient transport errors, 408, 429 and 5xx, and
five stream retries for disconnects and retryable provider failures. The
budgets do not reset each other. Server Retry-After dates or seconds take
precedence over native exponential backoff with jitter. Existing turn
deadlines and cancellation still apply. Quota, authorization and incomplete
terminal responses are not retried. Provider errors are classified in one
place: deterministic 4xx (all except 408, 409 and 429) are terminal
provider rejections, 402 is quota, and a terminal error code
(usage_limit_reached on any status, insufficient quota, context length,
invalid request) wins over a retryable status, while known retryable codes
(rate limit, overloaded, policy capacity) retry even on a 4xx.
usage_limit_reached is terminal even with Retry-After. The WASIX HTTP
adapter lacks the native transport error bridge, so it reads up to 64 KiB
of error JSON and maps these to typed sampling failures; JSON-only failed
responses use the same mapping. Terminal provider errors log a bounded,
sanitized code and message to instance logs only. Interactive turn errors
and configured webhook notices show the Unix resets_at timestamp in UTC,
or a later-retry hint if absent. Exhausted rate limits use the remaining
server advice instead. These failures, quota, authorization, provider
rejections and exhausted overload retire the delivery under the admission
fence without retrying the entire turn. Inspect tool effects before resending
unfinished work. Notices never include raw provider messages.

Interactive clients receive an error notification with `willRetry: true`
and a reconnect count. Discard provisional deltas on reconnect; only accepted
messages enter history. Configured webhook progress coalesces reconnect
notices. Private compaction has no item channel and logs reconnects instead.
A fresh generation may incur provider usage; WASIX cannot resume an SSE
cursor. Retries never rerun the previous tool batch. On exhaustion a webhook
turn dead-letters with an in-channel notice, but its journal is cleared when
the outcome is known to the process, and admission auto-reconciles a foreign
blocked admission-only journal, so a completed or failed turn cannot park
the thread and dead-letter later messages. History publication after a
completed turn also retries with backoff. Only a process death mid-tools
leaves an uncertain outcome, and that job is never replayed: retiring it
publishes a no-replay tombstone before the dead letter and fence clear, so
a crash, redelivery or sweep reconciles the record instead of rerunning
tools, and queued compound follow-ups proceed. Its in-channel notice is
pending until IRC delivery is confirmed; the sweep resends it (once per
claim window) even after the fence has cleared.
