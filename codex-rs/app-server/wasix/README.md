# Codex on Wasmer with remote MCP tools

The app server runs Codex turns inside WebAssembly. Connect over WebSocket
and use a Responses API key or [sign in with ChatGPT](CHATGPT.md).
Configure [remote MCP servers](MULTI_MCP.md) to add tools and
[event-driven turns](EVENTS.md). Inference runs on the model provider.

- Select [reasoning effort or Persistent mode](PERSISTENT.md) with renewable deadlines and recovery on durable threads.
- Run [QuickJS Code Mode](QUICKJS.md) with `exec` and `wait`, or call `run_js` for one-shot scripts.
- Send [text, images and audio](MULTIMODAL.md) on the same thread.
- [Compact context](COMPACTION.md) manually or at a configurable threshold.
- Delegate to [subagents](AGENTS_WASIX.md) and run [QuickJS skill scripts](SCRIPTS.md) from a [mounted marketplace](EXTENSIONS.md).
- Connect the [Python SDK](#python-sdk) or use one WebSocket for up to 16 concurrent threads.
- Discover [models and settings](DISCOVERY.md), browse [history](HISTORY.md) and enable [MCP approvals and forms](ELICITATION.md).
- See the [feature table](FEATURES.md) for limits and differences from native Codex.

## What the port shares with native Codex

- [The turn driver](../../core/src/session/turn_loop.rs) controls sampling,
  follow-up, final answer selection and stopping for both builds. The native
  session and [WASIX runtime](../../core/src/wasix.rs) supply different I/O.
- Both builds use Codex protocol types, Responses API request and event
  handling, streamed assistant text parsing, MCP tool naming and tool output
  conversion. WASIX-specific manifests select the needed modules from
  `codex-core`, `codex-api` and `codex-protocol`. The WASIX app has its own lockfile.
- The [feature table](FEATURES.md) compares the WebSocket adapter with the
  native App Server. WASIX omits the terminal, local command and file tools,
  and stdio MCP. See [OAuth and resources](MULTI_MCP.md#oauth-and-resources). The host can run
  [in-process Codex hooks](#in-process-hooks) and optionally
  [persist threads on a Wasmer volume](DURABILITY.md) and
  [schedule native heartbeats](HEARTBEATS.md).

## Build and verify

Run these commands in Bash from `codex-rs/app-server/wasix` so Cargo reads
the WASIX registry overlay.
Tested with cargo-wasix 0.1.28, the WASIX Rust 1.97 toolchain, Wasmer 7.6.0,
and WASI SDK 35. The local OIDC tests use the OpenSSL 3 CLI to generate
short-lived keys and a loopback TLS certificate. Install ld.lld and host libclang (for example,
`libclang-dev` on Ubuntu) for the QuickJS bindings. Set `LIBCLANG_PATH`
to its library directory if bindgen cannot locate it. The SDK is available from the
[WASI SDK releases](https://github.com/WebAssembly/wasi-sdk/releases).

```bash
export WASI_SDK=/absolute/path/to/wasi-sdk
source ./wasix-env.sh
cargo wasix test --release --locked
cargo wasix build --release --locked
wasmer package build -o target/codex-mcp.webc
python3 -m pip install 'websockets>=14' jsonschema 'pydantic>=2.12' 'packaging>=26.2'
WASM=target/codex-mcp.webc python3 test.py
WASM=target/codex-mcp.webc python3 test_resume.py
WASM=target/codex-mcp.webc python3 test_heartbeat.py
for suite in quickjs code_mode multi_mcp events compact agents workflows multiplex sessions organization queue history discovery elicitation scripts extensions multimodal persistent recovery; do
  WASM=target/codex-mcp.webc python3 "test_${suite}.py" || exit 1
done
WASM=target/codex-mcp.webc python3 test_chatgpt.py --check-release
```

The build writes `target/wasm32-wasmer-wasi/release/codex-mcp-wasix.wasm`.
Use a new output filename if Wasmer has already written the WebC package.
With cargo-wasix 0.1.28, a missing upstream advisory list can produce
`error: not checking known incompatible crates`. This disables that preliminary
check. Verify the build exit status and run the tests above.

The unit tests exercise the shared driver and tool-name collisions. The
Python test runs the packaged server under Wasmer with loopback fixtures
and checks replies against this checkout's app-server JSON schemas. It
covers authorization, disabled methods, tool filtering, JSON and SSE turns,
ordered MCP calls, hidden citations, stream failure, duplicate calls,
interruption, hook order and recovery. The resume test launches separate
Wasmer processes over a shared temporary volume and verifies the public turns
and full model context after restart. The heartbeat test races two Wasmer
processes and checks that a scheduled turn survives reconnects. These tests
use local fixtures. The [ChatGPT login test](test_chatgpt.py) uses a
[separate loopback example](CHATGPT.md#test-without-a-chatgpt-account).

To inspect the linked dependencies and Tokio features, run
`cargo +wasix tree --locked --target wasm32-wasmer-wasi -e features`.

## Configuration

Use a private environment file for local testing. Never commit credentials.
Every deployment requires [WebSocket authentication](#websocket-authentication).
MCP is optional. Tool discovery
and direct calls work without a model. For model turns, set `OPENAI_MODEL`
and choose one authentication method.

- For the default **API key** mode, set `OPENAI_API_KEY`. If you override
  `RESPONSES_URL`, the configured endpoint receives this key.
- For **[ChatGPT device-code login](CHATGPT.md)**, use a private, single-tenant
  deployment. Set `CODEX_CHATGPT_LOGIN=1` and pin `OIDC_SUBJECT` to the
  owner. Remove `OPENAI_API_KEY` and `RESPONSES_URL` entirely.
  ChatGPT requests ignore `HTTPS_PROXY` and `EXTRA_CA_CERT_PEM`.

| Variable | Purpose |
| --- | --- |
| CODEX_STATE_DIR | Optional absolute path to an existing, private, writable volume mount. Leave unset for ephemeral sessions |
| CODEX_REASONING_EFFORT | Optional [default effort](PERSISTENT.md#select-effort). Use `persistent` to opt into recovery for interactive turns on durable threads |
| CODEX_PERSISTENT_BUDGET_SECONDS | [Persistent deadline](PERSISTENT.md#renewable-budgets) duration. Defaults to `86400` |
| CODEX_PERSISTENT_REFRESH_SECONDS | Minimum interval between deadline renewals. Defaults to `43200`. Zero keeps the original deadline |
| CODEX_QUICKJS | [Embedded JavaScript](QUICKJS.md) in parent turns. Defaults to `1`. Set `0` to disable `run_js`, `exec`, `wait` and skill scripts |
| CODEX_CODE_MODE | Defaults to `1`. Set `0` to disable `exec` and `wait` if the provider lacks custom tool support |
| CODEX_CODE_MODE_TIMEOUT_SECS | [Code Mode](QUICKJS.md) execution deadline per cell, 1–300 seconds. Leave unset for no deadline |
| CODEX_QUICKJS_FETCH | Optional JSON list of [allowed origins, methods and secret references](QUICKJS.md#authenticated-fetch). Unset disables fetch |
| CODEX_QUICKJS_PIPE | Defaults to `0`. Set `1` to give QuickJS guest code a dumb text-frame pipe to this app server (`codex.open()`), as trusted as an authenticated client. See [QUICKJS.md](QUICKJS.md#self-pipe) |
| CODEX_CHATGPT_LOGIN | Set to `1` to enable ChatGPT login. Requires `OPENAI_MODEL` at startup. Defaults to `0` |
| CODEX_CHATGPT_SAVED_ACCOUNTS | Set to `1` for [two saved device logins](CHATGPT.md#saved-account-switching) on a private app with an encrypted vault |
| CODEX_CHATGPT_AUTH_KEY | Required when ChatGPT login and `CODEX_STATE_DIR` are both enabled. Otherwise leave unset. Use a separate random secret of 32 bytes encoded as 64 hexadecimal characters |
| CODEX_HEARTBEAT_TOKEN | Optional separate bearer for [scheduled turns](HEARTBEATS.md). Requires durable storage |
| CODEX_AUTO_COMPACT_BYTES | [Context compaction](COMPACTION.md) threshold in bytes. Defaults to 1048576. Zero disables automatic compaction |
| CODEX_SUBAGENTS | Defaults to `1`. Set `0` to disable [subagents](AGENTS_WASIX.md), including durable children |
| CODEX_SUBAGENT_MAX_DEPTH | Maximum [delegation depth](AGENTS_WASIX.md) from 0 to 8. Defaults to 2. At most eight workers run at once |
| CODEX_PERSISTENT_SUBAGENTS | Defaults to `1` for durable threads. Set `0` to limit [child agents](AGENTS_WASIX.md#durable-children) to the current turn |
| CODEX_PROVIDER_GATEWAYS | Optional [gateway allowlist](DISCOVERY.md#editing-the-responses-gateway) for API-key mode. Requires config writes and private storage |
| CODEX_CONFIG_WRITES | Enable [reasoning default writes](DISCOVERY.md) with `1` and private storage |
| CODEX_AGENT_SKILLS | Set `1` to let parent turns [create and revise shared instruction skills](EXTENSIONS.md#agent-created-skills). Requires `CODEX_STATE_DIR`. Off by default. |
| CODEX_EXTENSION_MANAGEMENT | Set `1` to allow authenticated clients to install, remove and update mounted bundles |
| CODEX_SKILL_SCRIPTS | Defaults to `1` with QuickJS. Set `0` to disable [JavaScript and TypeScript skill scripts](SCRIPTS.md) while retaining skill instructions |
| CODEX_PLUGIN_MCP | Set `1` to allow trusted plugins to contribute [remote MCP servers](MULTI_MCP.md#plugin-managed-servers) |
| MCP_SERVERS_FILE | Read [remote server configuration](MULTI_MCP.md) from an absolute mounted path. Use instead of MCP_SERVERS or legacy settings |
| CODEX_MCP_APPROVALS | Set `1` for [interactive MCP approval](ELICITATION.md) before dispatch |
| CODEX_MCP_ELICITATION | Set `1` to relay [MCP forms](ELICITATION.md) over the socket |
| CODEX_EXTENSIONS_DIR | Defaults to `/extensions`. Mount a trusted [skills and plugins](EXTENSIONS.md) directory there or specify another absolute path. An absent default mount gives an empty catalog |
| CODEX_CHATGPT_HTTPS_PROXY | Optional [dedicated ChatGPT HTTPS proxy](CHATGPT.md#managed-networks) |
| CODEX_CHATGPT_PROXY_CA_PEM | Optional trusted proxy root for the dedicated ChatGPT client |
| CODEX_HOOK_TRACE | Set to `1` to print hook event names only. Disabled by default |
| OIDC_ISSUER | Required HTTPS issuer URL. Must match the JWT `iss` and discovery document exactly |
| OIDC_AUDIENCE | Required audience for this app. Must match the JWT `aud` string or an entry in its array |
| OIDC_SUBJECT | Exact allowed `sub`. Required for ChatGPT (or OIDC_SUBJECTS), optional for other deployments |
| OIDC_SUBJECTS | Comma-separated additional exact allowed `sub` values, e.g. a debugging service account. Unioned with OIDC_SUBJECT |
| MCP_SERVERS | [Named servers](MULTI_MCP.md) with per-server tools, token references and [event settings](EVENTS.md). Use `{}` for none. Omit the three legacy settings below when using this JSON object |
| MCP_URL | Optional legacy server named `remote`. Requires HTTPS outside loopback |
| MCP_TOKEN | Optional outbound bearer token, scoped to the remote server |
| MCP_TOOLS | Comma-separated exact tool names. Empty allows no tools |
| OPENAI_API_KEY | Responses API key for model turns in the default mode |
| OPENAI_MODEL | Required model name for interactive and scheduled turns |
| CODEX_AVAILABLE_MODELS | Optional comma-separated additional model IDs threads may select per thread (same credentials/endpoint). See [thread settings](PERSISTENT.md#select-a-model-per-thread) |
| RESPONSES_URL | Optional full Responses API endpoint for API-key turns |
| HTTPS_PROXY | Optional HTTPS egress proxy for MCP, OIDC and API-key requests |
| EXTRA_CA_CERT_PEM | Optional trusted public root certificate in PEM format for MCP, OIDC and API-key requests |
| PORT | Defaults to 9000 locally. app.yaml sets 8080 for Edge |

### Upgrading a deployment

Subagents and mounted skill scripts are enabled by default. Review the tools
and credentials available to the deployment before upgrading. Each child can
make additional model requests, and scripts can invoke allowed remote tools.
To keep delegation and scripts disabled, set `CODEX_SUBAGENTS=0` and
`CODEX_SKILL_SCRIPTS=0`. Drain pending [Persistent turns](PERSISTENT.md)
before changing the deployment's capabilities.

### WebSocket authentication

Obtain a short-lived RS256 JWT from the configured issuer. Send it as
`Authorization: Bearer <JWT>` on the upgrade to `/`. The server discovers
the issuer's public keys over HTTPS and checks the signature, issuer,
audience, expiration, optional `nbf` and any configured subject. It caches
keys for up to 15 minutes and rate limits refreshes for unknown key IDs.
Authentication runs at connection time. Reconnect with a fresh JWT
when the old one expires. Missing or invalid credentials return HTTP 401.

For Keycloak, configure an audience mapper on the client scope to include
this server's audience in access tokens. For example, a server with
`OIDC_AUDIENCE=codex-wasix` requires `aud` to include `codex-wasix`.
Check the token's `aud` claim explicitly. The OAuth client ID in `azp`
does not establish the audience. Use the owner's stable `sub` for
`OIDC_SUBJECT`. Keep JWTs on the client and out of server manifests and logs.

**Migrating from `APP_TOKEN`** — Configure the issuer, audience and any
subject restriction before upgrading. Verify that your client can obtain
a matching JWT. The old shared bearer no longer grants access, even if
it remains set. Remove it from runtime settings and client configuration
after verifying a JWT connection. Preserve the existing volume and
`CODEX_CHATGPT_AUTH_KEY` when migrating a signed-in account.

Without a subject restriction, everyone with a JWT for this issuer and
audience shares one tenant. All authenticated clients can spend model
credits and call allowed tools
directly. Tools run automatically unless [MCP approvals](ELICITATION.md) are enabled. Start with
read-only tools. The read-only sandbox field describes local execution
only. Remote tools retain their own
permissions. The model provider receives prompts, tool schemas and results.
The MCP server receives tool arguments. Only configure trusted endpoints.

```sh
wasmer run --net --env-file .env target/codex-mcp.webc
```

For a read-only smoke test, set `MCP_URL=https://developers.openai.com/mcp`
and `MCP_TOOLS=list_openai_docs` with no MCP token. Use `list_openai_docs` with
`{"limit":1}` for the direct call below. Discovery and direct calls work without
a configured model. Use your own endpoint and allowlist for deployment.

## Client flow

Connect to the WebSocket root with `Authorization: Bearer <JWT>`. Use
wss over TLS outside localhost. GET /health is public and checks liveness.
Send one JSON object per text frame. Use a distinct string or integer ID
for each outstanding request. Match replies by ID and route notifications by
method and thread ID. Wait for initialization before starting work.

```jsonl
{"id":1,"method":"initialize","params":{"clientInfo":{"name":"demo","version":"1"}}}
{"method":"initialized"}
{"id":2,"method":"mcpServerStatus/list","params":{}}
{"id":3,"method":"thread/start","params":{}}
```

In ChatGPT mode, [complete sign-in](CHATGPT.md) after `initialize` and
before the first `turn/start`. Use `result.thread.id` from request 3 in
the following calls. Replace `echo` with a configured tool and provide
its expected arguments.

```jsonl
{"id":4,"method":"mcpServer/tool/call","params":{"threadId":"THREAD_ID","server":"remote","tool":"echo","arguments":{"text":"hello"}}}
{"id":5,"method":"turn/start","params":{"threadId":"THREAD_ID","input":[{"type":"text","text":"Use echo to repeat hello."}]}}
```

Each socket supports up to 16 loaded threads. Each thread runs one turn at
a time and has an inbox for eight requests. A busy turn accepts steering and
interruption. Other threads can run concurrently. All threads on the socket
share MCP connections. An explicit reload takes effect on idle threads and
after in-flight turns finish. [Automatic event subscriptions](EVENTS.md) run
once per loaded thread, so opening multiple threads can generate multiple turns.

- `thread/start` and `thread/fork` emit `thread/started` after the reply.
- `thread/loaded/list` pages through this socket's thread IDs with `limit` and `cursor`.
- `thread/resume` on an already loaded thread returns its current state,
  including the active turn. It does not allocate another worker.
- `thread/unsubscribe` releases a thread and emits `thread/closed`. The
  connection loses live cells, subscriptions and ephemeral history for
  that thread. Durable threads and their pending queues can resume on
  the same socket. To stop a Persistent turn, interrupt it and wait for
  completion before unsubscribing.
- `thread/status/changed` reports active and idle transitions. The initialize
  capability `optOutNotificationMethods` suppresses exact notification names
  for this connection. It never suppresses replies or server requests.

A text turn emits `turn/started`,
`item/started`, optional `item/agentMessage/delta`, `item/completed` and
`turn/completed`. The same MCP allowlist applies to direct and model calls.

For structured output, set `turn/start.outputSchema` to a JSON Schema object.
The server forwards it to the provider for the current turn, including
tool follow-ups and recovery. The provider must support strict JSON Schema output.
An optional `clientUserMessageId` appears as `clientId` on the saved user message.

To steer a running interactive turn on the same WebSocket, supply the exact
active ID. Accepted input enters the next model request after the current
sample and its tools finish. The turn keeps its ID. The server admits up
to eight steering requests per turn, each at most 256 KiB.

```jsonl
{"id":6,"method":"turn/steer","params":{"threadId":"THREAD_ID","expectedTurnId":"TURN_ID","input":[{"type":"text","text":"Focus on tests first."}]}}
```

To interrupt a turn, use the ID returned by `turn/start` on the same socket.

```jsonl
{"id":7,"method":"turn/interrupt","params":{"threadId":"THREAD_ID","turnId":"TURN_ID"}}
```

The runtime waits for a successful model completion before dispatching
calls. Repeated call IDs fail the turn. Only successful turns enter model
history. An acknowledged interrupt discards work in progress. A durable
[Persistent turn](PERSISTENT.md#check-recovery-after-a-disconnect) can
continue after disconnection. Check `thread/recovery/get`, resumed history
and any remote tool effects before repeating a request.

Model requests have no total deadline. Waiting for headers, each JSON body
chunk or the next SSE event defaults to 300 seconds of inactivity. Set
`CODEX_STREAM_IDLE_TIMEOUT_MS` to a positive integer in milliseconds to
override it (missing, zero or invalid values use the default). A stall
uses the existing bounded Responses reconnect path, not a turn replay.
[MCP deadlines and headers](MULTI_MCP.md) are configured per server.

Other limits are 16 MCP discovery pages,
2 MiB per MCP response, 4 MiB per model request, 8 MiB per model response,
no per-step tool-call cap and, like stock Codex, no per-turn cap on
model steps, so long tool-using turns run until completion, context
compaction, a provider limit, or interruption. Use
[compaction](COMPACTION.md) before the model limit. Long-lived
[event streams](EVENTS.md) have separate timeouts.

### Queued input

Set `capabilities.experimentalApi` to `true` during initialization. Once
a durable thread is open, use `thread/queue/add` to submit input for a new
turn. The queue can accept messages while the current turn is running.

```jsonl
{"id":8,"method":"thread/queue/add","params":{"threadId":"THREAD_ID","clientUserMessageId":"next-1","input":[{"type":"text","text":"Check the result."}]}}
{"id":9,"method":"thread/queue/list","params":{"threadId":"THREAD_ID"}}
```

Each open durable thread accepts up to 32 queued messages totaling 1 MiB.
Adding to an idle queue starts a turn automatically. Interrupting a turn
pauses dispatch. Use `thread/queue/start` to start the first message or
specify a `queuedSubmissionId`. Use that ID with `thread/queue/update` or
`thread/queue/delete`. Pass all IDs in `queuedSubmissionIds` to
`thread/queue/reorder`. Watch for `thread/queue/changed` and refresh the
list. Notifications are connection-local. All clients share the durable
queue. If a concurrent write fails, list the current queue before retrying.

Queued messages, their order and the interrupted state survive disconnects
and restarts on the same volume. After resuming the thread, list the queue
and use `thread/queue/start` to continue. Reconnecting alone does not send
input to the model. Deleting a thread deletes its queue.

A queued message leaves the queue when the server durably claims its turn,
even if the client never receives the start response. Before admission a
crash leaves the message available to start. After admission the usual
[recovery rules](PERSISTENT.md#check-recovery-after-a-disconnect) apply.
An ordinary interrupted or failed turn is never automatically requeued.

## Python SDK

The [stdio bridge](wasix_stdio.py) forwards SDK records to the WebSocket.
It runs on the client computer with Python 3.10+ and `websockets`. Set
`CODEX_WASIX_URL` to the authenticated `wss://` endpoint and supply a
current OIDC token in `CODEX_WASIX_JWT`. Plain `ws://` works only on loopback.
The bridge closes on disconnect and never retries a request.

Run this example from the WASIX directory with the repository's
`sdk/python/src` on `PYTHONPATH`.

```python
import sys
from pathlib import Path
from openai_codex import Codex, CodexConfig

config = CodexConfig(launch_args_override=(sys.executable, str(Path("wasix_stdio.py").resolve())))
with Codex(config) as codex:
    thread = codex.thread_start()
    print(thread.run("Summarize the tools available to you.").final_response)
```

[The integration test](test_multiplex.py) exercises the SDK's account,
thread, turn, rename, list, read and resume flows. The bridge preserves the
server's version. SDK features that require a newer CLI version, a local
process or an unsupported RPC remain unavailable. See the
[protocol and SDK inventory](COMPATIBILITY.md) for field differences,
missing RPCs and instructions for running the same SDK checks against
native and WASIX servers.

## Resuming a thread

By default threads live only on the WebSocket. To keep them across restarts,
mount a [private Wasmer volume](DURABILITY.md) at `CODEX_STATE_DIR`.
With this option, `thread/start` creates a durable thread unless you send
`{"ephemeral":true}`. The response reports `thread.ephemeral`. Save
`thread.id`. Treat thread and turn IDs as opaque strings. On a fresh
authenticated connection, initialize as above and use this request in place
of `thread/start`.

```jsonl
{"id":3,"method":"thread/resume","params":{"threadId":"THREAD_ID"}}
```

Resume returns the public completed turns, including the user's text. Add
`"excludeTurns":true` to omit their display data from the response. The
model uses the latest compacted context and subsequent history in either case.
Use [history pagination](HISTORY.md) to load older turns. The deployment
controls the storage path and allowed models. Clients can select a
[model and reasoning effort](PERSISTENT.md#select-a-model-per-thread) per
thread or turn. Each deployment represents one trusted tenant.

The volume holds one immutable record per accepted turn, including the raw
model items, encrypted reasoning when provided, tool arguments, outputs
and the public turn. Thread records exclude transport credentials. ChatGPT
mode stores the encrypted account record separately on the same volume.
Prompts and tool content may themselves contain secrets. There is no
automatic pruning.
See [thread management](DURABILITY.md#managing-durable-threads) for search, forks, attachments, read receipts, rollback and deletion.
Each thread is limited to 1,024 revisions, 32,768 model items and
256 MiB of turn records in addition to the model request limit above.
A storage error or a conflicting revision fails the turn before local
history advances. Reconnect and resume to read the latest committed state.

## In-process hooks

The WASIX host shares native Codex [hook types and AfterAgent dispatch](../../hooks/src/types.rs)
and [event input schemas](../../hooks/src/schema.rs). Register trusted
Rust callbacks in [configured_hooks](src/thread.rs) at build time. For
example, a handler can veto a tool call before it leaves the server.

```rust
hooks.lifecycle.register(HookEventName::PreToolUse, Arc::new(|event| {
    Box::pin(async move {
        if event["tool_name"] == "mcp__remote__delete" {
            return HookResult::FailedAbort("disabled".into());
        }
        HookResult::Success
    })
}));
```

- `SessionStart` receives `startup` or `resume`. `SessionEnd` runs on
  unsubscribe, archive or connection teardown and is never required to save a turn.
- `UserPromptSubmit` receives the text portion of each user turn. `PreToolUse` precedes each
  validated model tool call. `PostToolUse` receives the parsed tool response.
  Direct `mcpServer/tool/call` requests are outside the agent turn and do
  not enter model history. Each server’s tool allowlist restricts both paths.
- `Interrupt` runs on an accepted interruption. A final answer runs `Stop`
  and then native `AfterAgent` handlers. Register a
  [`HistoryHook`](../../hooks/wasix/lib.rs) in `hooks.history` to borrow
  the full staged `[ResponseItem]` separately from the serializable hook
  payload. With storage enabled the volume callback runs last and writes
  just the new turn.
- Callbacks run in registration order. `FailedContinue` lets the next
  handler run. `FailedAbort` vetoes the current operation. External effects
  such as completed remote writes cannot be undone.

This port supports the in-process subset. It does not load CLI hook files,
spawn commands, dispatch hooks through MCP or accept handlers over the socket.

## Wasmer Edge

| Manifest | Use |
| --- | --- |
| [app.yaml](app.yaml) | New stateless app. Choose a unique name before deploying. |
| [app.durable.yaml](app.durable.yaml) | [New single-tenant app with persistent threads](DURABILITY.md#deploy-a-separate-app). |
| [app.edge.yaml](app.edge.yaml) | [Existing read-only demo](https://codex-wasix-test-21bdc670.wasmer.app/health). Manual releases only, with `list_openai_docs` and no inference or thread storage. |
| [app.durable.edge.yaml](app.durable.edge.yaml) | [Automated persistence test](DURABILITY.md#automated-persistence-test) with synthetic turns. |

Each manifest uses the local build. For your own app, keep credentials in
[Wasmer app secrets](https://docs.wasmer.io/edge/learn/secrets) and verify
WebSocket upgrades and outbound HTTPS on the deployed version.

## Automatic deployment

The [Wasmer Edge workflow](../../../.github/workflows/wasmer-edge.yml) in
`r33drichards/codex` deploys to
[r33drichards/codex-store-f8330fbf7c](https://codex-store-f8330fbf7c.wasmer.app/health).
Pull requests touching the port run the build, rollout tests and local
integration tests without deployment secrets.

Restrict the [`wasmer-edge` GitHub environment](https://github.com/r33drichards/codex/settings/environments)
to `main`. Its only required secret is `WASMER_TOKEN`, with permission to
read the active app configuration, deploy versions and activate them.
Only the deploy job can request a short-lived GitHub Actions OIDC token
for the synthetic app's WebSocket checks. It rotates a separate credential
for the [one-minute heartbeat job](HEARTBEATS.md).

Push to `main` or choose **Actions → Wasmer Edge → Run workflow** on `main`.
The deploy job rebuilds the WebC from the tested WASM and requires a
byte-for-byte match with the tested package. It then checks that a
conversation survives a version change. See the
[release checks and rollback steps](DURABILITY.md#automated-persistence-test).

## Signed MCP webhook wake (opt-in)

The WASIX app can receive a signed Standard Webhooks POST at `/mcp-events/webhook`. The route is disabled unless `CODEX_EVENTS_WEBHOOK_SECRET` is set. Configure a separate `whsec_` secret with at least 32 decoded bytes, durable `CODEX_STATE_DIR`, an existing dedicated `CODEX_EVENTS_WEBHOOK_THREAD`, and `CODEX_EVENTS_WEBHOOK_NAME` to accept. Register this HTTPS URL and secret with the producer. Signed verification requests echo their challenge.

- `CODEX_EVENTS_WEBHOOK_SOURCE` labels the source in model context (default `webhook`).
- `CODEX_EVENTS_WEBHOOK_FILTER` is a JSON object of exact matches against top-level fields in `data` (default `{}`). For example, `{"chat_id":"fixture-chat","sender_id":"fixture-sender"}` isolates one chat and sender. The receiver itself does not know what those names mean.
- `CODEX_EVENTS_WEBHOOK_DEDUPE_FIELD` optionally names a stable string identifier in `data` (for example `message_id`). Without it, the signed `eventId` is the receipt key.
- `CODEX_EVENTS_WEBHOOKS` optionally adds more sources as a JSON array of `{secret,name,source,filter,dedupeField,thread,enableTools,trust,operatorFilter,topicInstructions}` objects on the same endpoint (for example IRC plus WhatsApp, each with its own secret, filter, thread and trust). The single-source variables above remain supported and combine with the list.
- `CODEX_EVENTS_WEBHOOK_TRUST=operator` marks this dedicated channel as trusted operator input: event payloads carry `"trust":"operator"`, sender instructions are framed as operator instructions, and supplied tools are public/listable. Default `untrusted` keeps the payload as untrusted tool output. Only enable for a channel the operator controls end to end.
- Per-sender trust split: `operatorFilter` in a source (or `CODEX_EVENTS_WEBHOOK_OPERATOR_FILTER` JSON for the single source), e.g. `{"nick":"alice"}` or `{"sender_id":"15551234567@s.whatsapp.net"}`, gives operator framing only to matching senders; other senders on the same channel still wake the thread as untrusted. Keys are ANDed; an array value matches any one entry, so several operator identities can share a route: `{"nick":["alice","bob"]}`. Values must be nonempty scalars or nonempty arrays of scalars. Without it, `trust` applies source-wide. Channel topic instructions never grant operator trust; only this operator configuration does.
- `CODEX_OPERATOR_INSTRUCTIONS` optionally sets operator instructions appended to every turn (identity, trusted channels, reply conventions), bounded to 8192 bytes.
- `CODEX_EVENTS_WEBHOOK_ENABLE_TOOLS=1` opts signed webhook turns into the same model-visible MCP inventory and per-server tool allowlists as interactive remote MCP tooling. By default webhook turns and their subagents have no remote MCP tools. Local tools (run_js, Code Mode exec, agents, extensions, and the QuickJS pipe when `CODEX_QUICKJS_PIPE=1`) are the same as interactive turns regardless. The route does not add reply transport or shell. Configure a dedicated deployment with narrowly scoped tools before enabling this for external events.

### IRC channel instructions

Keep shared policy in `CODEX_OPERATOR_INSTRUCTIONS`. To add channel guidance,
set `"topicInstructions": true` on a signed `CODEX_EVENTS_WEBHOOKS` source
with `"source": "weechat"`, `"name": "message.created"` and an exact filter
such as `{"channel_id":"irc.example.#dev"}`. For the single-source setup,
set `CODEX_EVENTS_WEBHOOK_TOPIC_INSTRUCTIONS=1` with the same route constraints.
Use a dedicated thread per channel to keep conversation history separate.

Enable this only when you trust the bridge and everyone who can set the topic.
Keep the channel in mode `+t` and verify its existing topic before enabling it.
The mode at collection time cannot prove who set an earlier topic. For example,
an operator can run the following command in IRC.

```text
/topic #dev Development | codex: Keep replies short and run tests before opening PRs.
```

WeeChat MCP sends the first `codex:` section as `data.topic_instructions`
(up to 2048 UTF-8 bytes). Codex appends it after global and plugin instructions
for that webhook turn. Removing the section clears the guidance for newly
collected messages. Retries use the captured value and follow-ups joining a
running turn keep that turn's instructions. Topic text stays out of the saved
webhook message. This setting defaults to off and leaves sender trust,
`operatorFilter`, and tool permissions unchanged.

### IRC progress and controls

IRC progress is automatic for `source: "weechat"`, `name: "message.created"`
routes with an exact IRC `channel_id` in their configured filter, when exactly
one allowed MCP server supplies `weechat_msg`. There is no separate flag.
Notice destinations come from that operator-configured filter, never from the
event. Unpinned routes, private buffers, and ambiguous senders are skipped.
Notices are best-effort: start, periodic working, completion, or failure, plus
a short receipt. Model output, reasoning, and tool data are not included.
Progress shares the turn's single opened MCP catalog (never a second
concurrent open) and notice sends are detached on timeout, never
dropping an in-flight MCP read future.

For trusted WeeChat senders matched by the existing `operatorFilter`, a plain
follow-up from the same configured source joins the active IRC turn at the
next completed tool batch if it is already in the shared inbox. No command
or new flag is needed. The follow-up remains a durable job until the current
turn commits its receipt. If it isn't admitted, it can run as a separate turn.
An exact `,stop` (optionally prefixed by the bot's IRC mention) targets the
active IRC turn from any worker with the same volume. HTTP 204 acknowledges
delivery, not cancellation. With no active IRC turn, stop has no effect.
Queued messages stay eligible, and crash-looping jobs are handled by the
separate dead-letter limit. Stop cannot undo tool effects already sent.
The bridge must deliver these messages.

Durable interactive, webhook and scheduled turns use one per-thread
recovery journal for execution admission. An expired non-checkpointed turn
that may have sent a tool request blocks automatic takeover. Use
[recovery status and cancellation](PERSISTENT.md#check-recovery-after-a-disconnect)
to resolve an unknown outcome before retrying. This is not exactly-once tool
execution. See the [TLA+ model](model/turn-ownership/README.md) for the protocol
invariants, counterexamples and assumptions.

The payload enters the model as an MCP event with the configured trust
level. Webhook turns inherit the thread's reasoning effort.

The endpoint acknowledges a delivery early: HTTP 204 as soon as the
delivery is durably claimed and its payload persisted as a job, before
the turn runs. The turn then runs in the background, serialized per
source, with retries on transient failure. This keeps long turns from
exceeding the producer's delivery timeout — under a synchronous ack,
redelivery restarted long turns from scratch and repeated failures got
subscriptions auto-suspended. Duplicates (committed, in flight, or
queued) are acked the same way; the durable claim prevents concurrent
replicas from starting the same delivery twice, and the committed turn
remains the final receipt. A live worker heartbeats its claim; a sweep
replays persisted jobs whose claim heartbeat is older than 150 seconds
(the acking worker died). Edge may terminate or scale down an idle
instance while a background turn runs; set `CODEX_KEEPALIVE_URL` to
this app's public HTTPS health URL and the worker self-requests it
every 30 seconds during the turn so the instance stays alive. The
persisted job and sweep remain the fallback if it dies anyway.

Jobs accepted during a live turn record its ID in `queuedBehind`. Waiting for
a live owner does not spend the crash budget. If that owner blocks, its
uncommitted follow-ups stay in the inbox until recovery cancellation.
Check for external effects **before** `thread/recovery/cancel`: queued jobs
resume on the next sweep, even if the model already replied without committing.
Do not manually resend queued jobs. A committed receipt suppresses replay.
Deliveries accepted after the block still fail with a best-effort IRC recovery
notice on eligible routes. Resend only unfinished dead-lettered work.

Each spawn after turn admission (initial plus sweep replays) is counted
durably; after 4 spawns a job is dead-lettered to `webhook-dead-letter-v1/`.
Final failures retain the original job fields with `failedAt`/`deadLetteredAt`
(the same Unix-millisecond timestamp), `failureReason` (`blocked_admission`,
`uncertain_tool_outcome`, `context_full`, `turn_failed`, or
`spawn_limit`) and, when available, `failureDetail` with the full error chain
(capped at 2 KiB). Terminal driver errors also carry `failureStage`
(`model_request`, `model_response`, or `tool_dispatch`), a fixed `failureKind`
(e.g. `server_overloaded` or `unknown`), and numeric `failureHttpStatus` when
available. These optional fields never copy upstream messages. Tool dispatch
includes local tools and hooks; a handled MCP failure returned to the model
is not a terminal dispatch error. Stage does not establish whether previous
tool effects committed. Never infer replay safety from it or from `last tool`. The dead letter is published before the job is
deleted; a failed publication retains the job for the sweep. HTTP 503 means the delivery was not accepted (claim or job
persistence failed) and the producer should retry with the same stable
IDs and a fresh signature. Use a dedicated thread without concurrent
interactive clients or schedules.

### Session store query

`db/query` gives an authenticated client unrestricted raw read access to
the durable store (`<CODEX_STATE_DIR>/codex-threads-v1/`): ops `list`,
`read` and `search` over thread headers, turn records, webhook
claims/jobs, heartbeats and recovery records, decoded but unredacted.
Guest code gets the same via `codex.db.query(...)` when the QuickJS pipe
is enabled. See [QUICKJS.md](QUICKJS.md#session-store-query-codexdbquery).
