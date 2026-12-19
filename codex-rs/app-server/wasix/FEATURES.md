# WASIX app-server feature coverage

This table compares the [native app-server protocol](../README.md) with
the [WASIX server](src/main.rs) in this checkout. Ported means the named
workflow runs in the WASIX guest. Partial describes a supported subset.
Deployment manifests can leave optional features disabled.

| Feature | WASIX status | Behavior and limits |
| --- | --- | --- |
| [Turn loop](../../core/src/session/turn_loop.rs) | Ported | The shared driver controls model sampling, ordered tool follow-ups, final answer selection and stopping. |
| [Client protocol](README.md#client-flow) | Partial | WebSocket JSON at `/`, initialization, streamed items and deltas, turn interruption and queued steering. Up to 16 concurrent threads, loaded list, unsubscribe, lifecycle notices, opt-outs and a [Python SDK bridge](README.md#python-sdk). |
| [Model backend](README.md#configuration) | Partial | JSON and SSE Responses API calls with an API key or ChatGPT. Only API-key mode allows `RESPONSES_URL`. |
| [Reasoning effort](PERSISTENT.md#select-effort) | Ported | Deployment default, thread selection and overrides saved on successful turns. Provider support varies. |
| [Persistent mode](PERSISTENT.md#renewable-budgets) | Partial | Astra follow-through instructions, UTC time and renewable turn deadlines. Select via protocol fields. No CLI command parser. |
| [Unfinished turn recovery](PERSISTENT.md#check-recovery-after-a-disconnect) | Host feature | Durable interactive Persistent turns can resume at safe model requests. Uncertain tool effects block replay. |
| [Incoming authentication](src/oidc.rs) | Host feature | RS256 JWT required. The server checks issuer, audience and lifetime, and requires an exact subject for ChatGPT. |
| [ChatGPT device login](CHATGPT.md) | Ported | Sign in, cancel, read account and sign out. A private app shares one account. Standard ChatGPT backend only. |
| [Automatic refresh](src/account/session.rs) | Ported | Rotation before expiry, forced refresh and one recovery attempt after a model HTTP 401. |
| [Encrypted credentials](src/account/vault.rs) | Ported | Optional private volume and separate key. Authenticated encryption covers the account record. Threads and tool results are stored separately. |
| [ChatGPT heartbeats](HEARTBEATS.md) | Ported | Scheduled turns restore the same managed login after restart. The Edge timer needs its own secret. |
| [Durable threads](DURABILITY.md) | Partial | Start and resume by ID, including tool history and compacted context. List, search, fork, archive, unarchive and revert on a shared private volume. [History pages](HISTORY.md), names and Git metadata. Only committed public history is readable. |
| [Remote MCP tools](MULTI_MCP.md) | Ported | Zero to 16 named Streamable HTTP servers with independent credentials, sessions and tool allowlists. Legacy single-server configuration still works. |
| [Explicit subscriptions](EVENTS.md) (#2) | Ported | Experimental clients can start and stop named MCP streams on an open thread. |
| [Automatic subscriptions](EVENTS.md#configure-subscriptions) (#4) | Ported | Configured listeners open on interactive thread start and resume, and reconnect with backoff. |
| [Event-triggered turns](EVENTS.md#turn-behavior-and-limits) | Ported | Opt-in wakeups deliver native MCP tool results. Listeners need a live connection. Deduplication and rate limits apply per loaded thread. |
| [Context compaction](COMPACTION.md) | Ported | Manual or threshold-based model summaries. Public transcript survives restart. Compaction does not reclaim volume space. |
| [Embedded QuickJS](QUICKJS.md) | Partial | One-shot JS/TS and native Code Mode `exec`/`wait` sessions with hooks, MCP tools and per-thread JSON storage. Cells end with the turn. Text output only. Opt-in self-pipe to the app server. |
| [Subagents](AGENTS_WASIX.md) | Partial | An opt-in parent can spawn, message, wait for and close up to four concurrent children per turn. Opt-in durable children resume committed history. No recursive children. |
| [Skills and plugins](EXTENSIONS.md) | Partial | Mounted SKILL.md and plugin manifests, discovery, explicit references and on-demand skill loading. Local marketplace, persistent install and enablement, declarative hooks, [QuickJS scripts](SCRIPTS.md) and plugin HTTP MCP servers. No remote marketplace downloads or subprocesses. |
| [Multimodal input](MULTIMODAL.md) | Partial | Text, image and audio, including provider file IDs. Model support varies. Local paths, uploads and live audio are unavailable. |
| [In-process hooks](README.md#in-process-hooks) | Partial | Lifecycle, tool, interrupt, stop, AfterAgent and history callbacks. No subprocess or CLI hook files. |
| [Scheduled heartbeats](HEARTBEATS.md) | Host feature | One schedule per durable thread. Wasmer calls a separately authenticated endpoint that runs due turns, including without a connected client. |
| [MCP OAuth and resources](MULTI_MCP.md#oauth-and-resources) | Partial | Browser PKCE, client credentials, token renewal, exact-URI discovery and reads. Explicit configuration reload. No dynamic registration, templates or stdio. |
| Other turn modes | Not ported | Realtime audio and review sessions. |
| [MCP approvals and elicitation](ELICITATION.md) | Partial | Opt-in interactive tool approval and SSE forms. No URL or biometric prompts. |
| Local tools | Intentionally excluded | Terminal, shell, file editing and local sandbox execution. Allowed remote tools run with the remote server's permissions. |
| [Models and settings](DISCOVERY.md) | Partial | Deployment model allowlist (`OPENAI_MODEL` + `CODEX_AVAILABLE_MODELS`) and provider discovery, per-thread model/effort settings with `thread/settings/updated`, config reads and opt-in writes for reasoning defaults and plugin enablement. No provider editing or saved account switching. |

See [build and verification](README.md#build-and-verify). The
[workflow](../../../.github/workflows/wasmer-edge.yml) uses synthetic
services. Real ChatGPT authorization is a separate operator action.
