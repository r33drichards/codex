# Sign in to a private WASIX server with ChatGPT

Use a dedicated app for one owner. **Every allowed OIDC subject can
use saved ChatGPT accounts, manage their logins, call allowed tools and access
stored threads.** Use a fresh, private volume and
restrict access to the app, deployment settings and backups. Keep the
automated Edge test app on its synthetic provider.

## Configure the server

Build the [normal release](README.md#build-and-verify). For Edge, start from
[app.durable.yaml](app.durable.yaml) with a new app name. See
[volume setup and retention](DURABILITY.md) before deploying.

1. Set `CODEX_CHATGPT_LOGIN=1`, `OPENAI_MODEL` to a Codex model available to
   your account and `MCP_SERVERS={}` to start with no tools. Add
   [trusted MCP servers](MULTI_MCP.md) later if needed.
2. Configure [WebSocket JWT authentication](README.md#websocket-authentication)
   with `OIDC_ISSUER`, `OIDC_AUDIENCE` and the owner's exact `OIDC_SUBJECT`.
   The owner's issuer login grants access to the app. ChatGPT device login
   separately authorizes model requests. Use dedicated credentials for
   `MCP_TOKEN` and [heartbeats](HEARTBEATS.md) if enabled.
   Store secrets outside manifests, command history and source control.
3. For durable login, mount the private volume at `CODEX_STATE_DIR` (for
   example, `/data`). Set `CODEX_CHATGPT_AUTH_KEY` to a separate 32-byte
   random secret encoded as 64 hex characters. Generate it once with
   `openssl rand -hex 32` in a private terminal and keep it across releases.
   Without a volume, omit both variables. Each process then has its own
   in-memory login, which disappears when it stops.
4. Remove `OPENAI_API_KEY` and `RESPONSES_URL` entirely.
   Startup rejects these settings in ChatGPT mode. Allow HTTPS egress
   to `auth.openai.com` and `chatgpt.com`. ChatGPT requests reject
   redirects and ignore MCP proxy and extra CA settings.

## Astra models

Choose an Astra model listed for your ChatGPT workspace, for example
`OPENAI_MODEL=gpt-6.3-astra`. The server uses the exact configured name.
It never falls back to another model. Changing the model keeps the
existing login when the volume and encryption key stay the same.

For ChatGPT models named `gpt-…-astra`, the server prepares a Responses
Lite request for each sample, including compaction and scheduled turns.
It sends the base instructions as a developer message and groups enabled
functions in the default `functions` namespace. Those request items are
excluded from saved thread history. ChatGPT responses use the streaming
reader even without an SSE content type. API-key backends still support
both JSON and SSE.

The WASIX app exposes configured tools directly and offers [embedded
QuickJS](QUICKJS.md) through `run_js` and Code Mode sessions. Responses Lite
includes the freeform `exec` tool and JSON `wait` function in the same namespace.

## Managed networks

Direct connections are the default. For a managed network that requires an
explicit CONNECT proxy, set `CODEX_CHATGPT_HTTPS_PROXY` to its HTTP or
HTTPS origin without credentials. If required, supply its public root
certificate in `CODEX_CHATGPT_PROXY_CA_PEM`. Trusting a TLS-inspecting
proxy lets its operator see sign-in credentials, prompts and results.
Keep both variables unset unless you trust that operator.

## Sign in from a private terminal

Install the [Python prerequisites](README.md#build-and-verify) and run
the helper from this directory, replacing the host with your own app.

```sh
python3 chatgpt_login.py wss://YOUR-PRIVATE-APP.wasmer.app/
```

The helper reads a short-lived JWT from `CODEX_JWT` or prompts privately. It checks for an
existing login, displays the device verification URL and code in your
terminal, waits for confirmation, and verifies the account. Keep the
terminal open. Run it only for a server you trust. The server keeps the
OAuth tokens. For local testing you can use `ws://127.0.0.1:9000/`.

## Sign in over WebSocket

Connect to `wss://<private-host>/` with `Authorization: Bearer <JWT>`.
Send one JSON object per text frame. Wait for the matching response to
each request before continuing.

```jsonl
{"id":1,"method":"initialize","params":{"clientInfo":{"name":"private-client","version":"1"}}}
{"method":"initialized"}
{"id":2,"method":"account/read","params":{}}
```

If `result.account` is null, start a login. You may need to enable device
code authorization in ChatGPT security settings. See the
[Codex sign-in guide](https://developers.openai.com/codex/auth/).

```json
{"id":3,"method":"account/login/start","params":{"type":"chatgptDeviceCode"}}
```

Open the returned `verificationUrl` (`https://auth.openai.com/codex/device`)
in your browser and enter the returned `userCode` privately. Only approve
an attempt you initiated. Never log the response or forward the code.
Keep the initiating socket open while the server polls for up to 15 minutes.
The server exchanges the grant using the native PKCE flow.

Wait for `account/login/completed` with the matching `loginId` and
`success: true`, followed by `account/updated`. Recheck `account/read` on
reconnect. Then use [thread/start and turn/start](README.md#client-flow).
The login also applies to [scheduled turns](HEARTBEATS.md). The account
RPCs expose account metadata. OAuth access and refresh tokens stay on the
server.

| Action | Method | Params |
| --- | --- | --- |
| Cancel a pending attempt | `account/login/cancel` | `{"loginId":"<returned loginId>"}` |
| Force a refresh | `account/read` | `{"refreshToken":true}` |
| Sign out | `account/logout` | `{}` |

A new attempt supersedes a pending one. Sign out before starting another
login for an active account. Disconnecting stops the initiating socket's
poller. Other sockets can read the current state with `account/read`.

## Saved account switching

For a private deployment with one operator, set
`CODEX_CHATGPT_SAVED_ACCOUNTS=1` and initialize a WebSocket with
`capabilities.experimentalApi=true`. This feature is off by default. Anyone
allowed by `OIDC_SUBJECT` or `OIDC_SUBJECTS` can use both saved logins. They share
deployment settings, extensions and MCP credentials. Keep separate deployments
for separate operators.

1. Sign in to the primary account as above. Call `accountSession/add` with
   `{}`. Open the returned `authUrl` and enter the private `userCode` to
   authorize the second account. Wait for `account/login/completed`.
   Adding a login keeps the primary selected. Only two distinct grants
   are supported. Browser SSO and workspace discovery are unavailable.
2. Call `accountSession/list` with `{}`. Each entry includes an opaque
   `sessionId` and the `selectedWorkspaceAccountId` authorized at login.
3. Unsubscribe all threads on this socket and finish any searches or login.
   Send the matching pair from the list.

```json
{"id":4,"method":"accountSession/switch","params":{"sessionId":"<sessionId>","accountId":"<selectedWorkspaceAccountId>"}}
```

A successful switch returns the updated list and sends `account/updated`.
Subsequent requests on this connection and new connections use that account.
Other open connections keep their original selection. A failed switch leaves
the previous credential selected. Device login grants access to one workspace
at a time. An operator can switch back using the primary session's pair.

On durable deployments both grants and the default selection are in the
encrypted vault. Primary thread history, webhooks and scheduled heartbeats
stay on the original account. The additional account has a separate thread
store under `CODEX_STATE_DIR/codex-saved-<owner digest>/` and supports
Persistent recovery. Heartbeat management is available on the primary only.
Without a volume, credentials and selection last for this process only.
`account/logout` signs out both accounts. Reconnect after logout to start
a fresh primary login.

## Routing, storage and recovery

- The server checks the selected account through `/backend-api/wham/accounts/check`
  on sign-in, after token rotation and on first use after restart. Only
  the standard ChatGPT backend is supported. The server honors `us` and
  `us_cr` routing headers and omits the header for `NO_CONSTRAINT`.
  Missing or ambiguous routing, government workspaces, alternate origins
  and switching workspaces within a single grant are unsupported.
- A model HTTP 401 can trigger one retry before any response is consumed.
  Refresh runs independently of turn interruption so a rotated credential
  can be saved. A permanently invalid grant requires signing in again.
- The encrypted record at `codex-chatgpt-v1/record` uses ChaCha20-Poly1305.
  This encryption covers account state only. Thread history, tool output
  and schedules have separate storage. Anyone who can access both the key
  and the volume can recover the credentials.
- Logout clears local tokens and attempts revocation. Logout keeps threads
  and schedules and cannot undo requests already sent. Delete unwanted
  schedules before logging out. A fresh device login after logout may bind
  a different ChatGPT account (the operator is the pinned OIDC subject
  either way); a token rotation while signed in can never switch accounts.
  Login failures name the stage that failed, without provider detail.
- A wrong key, damaged record or busy lock blocks account access. Restore
  the matching key and record together. The lock relies on exclusive
  directory creation and atomic file rename. After a crash, **stop all
  writers** and verify the lock is orphaned before removing only
  `codex-chatgpt-v1/lock/next` (if present) and the empty `lock` directory.
  A crash during rotation can require another sign-in.

## Test without a ChatGPT account

From this directory, use the [build prerequisites](README.md#build-and-verify).
The loopback build accepts only a local fixture and has a separate
credential directory and encryption domain. Never deploy it. Rebuild the
normal release before packaging for Edge.

```sh
cargo wasix build --release --locked --example loopback-auth
WASM=target/wasm32-wasmer-wasi/release/examples/loopback-auth.wasm python3 test_chatgpt.py
cargo wasix build --release --locked
wasmer package build -o target/release-check.webc
WASM=target/release-check.webc python3 test_chatgpt.py --check-release
```
