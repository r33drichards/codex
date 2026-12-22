# Multiple remote MCP servers

Use `MCP_SERVERS` to configure up to 16 Streamable HTTP servers by name. Set
it to one JSON object in the private deployment environment. Store each
outbound bearer in a separate secret. Remove `MCP_URL`, `MCP_TOOLS` and
`MCP_TOKEN` when using this format.

```json
{
  "docs": {
    "url": "https://developers.openai.com/mcp",
    "tools": ["list_openai_docs"]
  },
  "issues": {
    "url": "https://issues.example.invalid/mcp",
    "tools": ["get_issue"],
    "tokenEnv": "MCP_TOKEN_ISSUES"
  }
}
```

Replace the placeholder endpoint with your own. Enter the JSON on one line
if the host uses an env file. Keep secrets out of configuration JSON and
URLs. Each server has its own protocol version, session ID, request counter,
tool allowlist and authentication settings. A connected client can spend the
model budget and invoke any allowed tool directly. The model can use a
result from one server as an argument to another. Choose trusted endpoints
and limit their permissions accordingly.

To disable remote access, set `MCP_SERVERS={}` or leave all four MCP
configuration variables unset. ChatGPT sign-in and model calls can then run
without connecting to an MCP server. Existing single-server deployments
can keep `MCP_URL` with optional `MCP_TOKEN` and comma-separated `MCP_TOOLS`.
The legacy server name remains `remote`.

## Server options

| Field | Behavior |
| --- | --- |
| `url` | Required HTTPS endpoint. Plain HTTP is restricted to loopback for local tests. Redirects, URL credentials and fragments are disallowed. |
| `tools` | Exact raw tool names. Empty or omitted disables all calls and skips tool discovery. |
| `startup_timeout_sec` | Positive seconds (default 30) for handshake and all discovery pages together; also used for event stream startup. |
| `tool_timeout_sec` | Positive seconds (default 300) per tool call or resource read, including response consumption. Fractions are accepted. Shorter caller deadlines such as QuickJS still apply. A timeout does not cancel remote effects: check remote state before retrying. |
| `http_headers` | Deployment-only string map, e.g. `{"X-Team":"docs"}`. Keep secrets out of literal values. Transport and MCP protocol headers are reserved; do not combine Authorization with bearer or OAuth. |
| `env_http_headers` | Deployment-only map from header names to dedicated bearer-style variable names, e.g. `{"X-API-Key":"MCP_TOKEN_DOCS"}`. Same variable and value restrictions as tokenEnv. Header names must be unique across both maps. |
| `tokenEnv` | Optional name of a bearer variable starting with `MCP_TOKEN_` followed by uppercase letters, digits or underscores. Keep it separate from app, model, heartbeat and encryption credentials. |
| `protocolVersion` | Defaults to `2025-06-18`. The legacy handshake supports `2025-03-26`, `2025-06-18` and `2025-11-25`. Select `2026-07-28` explicitly for `server/discover`, self-contained request metadata and proxy routing headers. Only completed results are supported in that mode. |
| `events` | Set to true to allow explicit subscriptions. Defaults to false. |
| `wake_on_event` | Allow eligible notifications to start model turns. Requires `events` and defaults to false. |
| `subscriptions` | Automatic filters with `name`, optional object `arguments` and optional boolean `enabled`. Automatic listening requires both flags and permits up to 64 enabled filters across all servers. |

Server names use ASCII letters, digits, dots, underscores or hyphens and
have a 128-character limit. The configuration is limited to 64 KiB.
Initialization opens connections concurrently and requires every configured
server to succeed. Tool discovery accepts up to 16 pages per server and
2 MiB of combined filtered tool metadata. Clients can inspect the effective
allowlists via `mcpServerStatus/list`.

## Calling a tool

After [initialization and thread creation](README.md#client-flow), use the
server and tool names from the status response in direct requests.

```json
{"id":8,"method":"mcpServer/tool/call","params":{"threadId":"THREAD_ID","server":"docs","tool":"list_openai_docs","arguments":{"limit":1}}}
```

The model sees normalized names such as `mcp__docs__list_openai_docs`.
Codex resolves collisions across all servers and pages using its shared
tool-name mapping. Direct calls and turn items use the original server and
tool names. The server rejects an ambiguous flattened name during discovery.

Run `WASM=target/codex-mcp.webc python3 test_multi_mcp.py` after the
[release build](README.md#build-and-verify). The test uses local fixtures.

## OAuth and resources

Configure registered clients in `MCP_SERVERS`. Each server accepts one of
`tokenEnv` and `oauth`. The example uses browser authorization for docs
and client credentials for a service account.

```json
{
  "docs": {
    "url": "https://docs.example.org/mcp",
    "resources": ["docs://guide"],
    "oauth": {
      "clientId": "registered-client",
      "authorizationUrl": "https://login.example.org/authorize",
      "tokenUrl": "https://login.example.org/token",
      "redirectUri": "https://your-app.example.org/mcp/oauth/callback",
      "scopes": ["docs.read"]
    }
  },
  "service": {
    "url": "https://service.example.org/mcp",
    "tools": ["lookup"],
    "oauth": {
      "clientId": "worker",
      "clientSecretEnv": "MCP_OAUTH_SECRET_WORKER",
      "tokenUrl": "https://login.example.org/token"
    }
  }
}
```

Use HTTPS endpoints. HTTP is available for loopback tests. Supply secrets
through `MCP_OAUTH_SECRET_*` variables. The token endpoint must accept form
parameters, including `resource` and, for confidential clients, `client_secret`.
Endpoints and scopes come from the deployment. Dynamic client registration
and authorization server discovery are unavailable.

Register the exact redirect URI and route its callback to the same process
as the WebSocket. Send `mcpServer/oauth/login` with `{"name":"docs"}`, open
the returned `authorizationUrl` in a browser, and keep the socket connected.
The server checks single-use state, exchanges the code using S256 PKCE and
sends `mcpServer/oauthLogin/completed`. On success, refresh the catalog
and restart any explicit event subscriptions. Browser tokens stay in memory
on that socket. They renew on demand when a refresh token is available.
Sign in again after reconnect. Children and unattended jobs use separate
MCP sessions and can use client credentials.

`mcpServerStatus/list` includes discovered resources whose exact URI appears
in that server's `resources` array. The default is empty. Read an entry with
`mcpServer/resource/read` and `{"server":"docs","uri":"docs://guide"}`.
Resource reads are client RPCs. Resource templates and subscriptions are
unavailable.

## Reloading the catalog

For live configuration, point `MCP_SERVERS_FILE` at an absolute path to an
operator-managed, read-only mount. Use the same JSON as `MCP_SERVERS`
and leave that variable and the legacy variables unset. The file must be a
regular file up to 64 KiB. Keep it separate from client-writable state.
Replace it atomically from the host. Only the deployment can set paths,
endpoints and credentials. Clients can request a refresh without supplying
any of those values.

```jsonl
{"id":9,"method":"config/mcpServer/reload"}
{"id":10,"method":"mcpServerStatus/list","params":{"detail":"toolsAndAuthOnly","limit":4}}
```

A reload validates the whole configuration and discovers a new catalog for
the socket. A failed reload leaves the previous catalog in place. On success
the response is `{}` and each connected server emits
`mcpServer/startupStatus/updated`. Automatic listeners restart. Resubscribe
explicit listeners. Wait for a pending OAuth login to complete before
reloading. Existing browser grants are reused only for unchanged server
names, OAuth settings and resource URLs. New sockets and unattended turns
read the current configuration when opening their sessions.

Status results include the connection state, plugin ID, origin, server info,
capabilities and first tool page metadata when available. The adapter keeps
the full endpoint URL private. Use `cursor` with the previous `nextCursor`
to page through the sorted names. `serverName` selects one server.
`connectorId` filters tools while keeping matching servers on the page.
`toolsAndAuthOnly` omits resources. The catalog has no environment-specific
registrations.

## Plugin-managed servers

Set `CODEX_PLUGIN_MCP=1` to enable remote tools from **trusted** installed
plugins. An enabled plugin can contribute a regular `.mcp.json` file
at its root, alongside `.codex-plugin/`.

```json
{
  "mcpServers": {
    "docs": {
      "type": "http",
      "url": "https://developers.openai.com/mcp",
      "tools": ["list_openai_docs"]
    }
  }
}
```

The same exact tool and resource allowlists apply. The combined limit is
16 servers. Server names must be unique across all sources. A plugin cannot
declare commands, choose environment credentials, configure OAuth or start
event streams. Configure authenticated services in the deployment.
After installing or updating plugins, call `config/mcpServer/reload` on
each existing socket to discover new registrations. Uninstalling,
disabling or changing a plugin's MCP manifest immediately blocks new
tool and resource calls through its old registrations.

## Discovery outages

A failed discovery never publishes a partial catalog: removing a server can
change which tool a stored name addresses. With durable storage enabled,
inspect `initialize.result.degraded` before starting work. If present, its
`mcpError` identifies the failure (for example, `server right: tools/list:
MCP HTTP error 503 Service Unavailable`) and `allowedMethods` contains only
`db/query`. The authenticated client can list, read and search as usual.
Treat a failed query as unknown, not an empty queue. Retry `initialize` on
the same connection to restore full service after recovery. Without storage,
initialization fails with -32000 and the diagnostic in `error.message`.
