# Interactive MCP approvals and forms

Both settings are optional. They apply to every client of a deployment.

| Setting | Default | Behavior |
| --- | --- | --- |
| `CODEX_MCP_APPROVALS` | `0` | Set to `1` to require one explicit acceptance before each allowlisted MCP tool call. |
| `CODEX_MCP_ELICITATION` | `0` | Set to `1` to forward MCP form requests from the SSE response to a tool call. |
| `CODEX_MCP_APPROVAL_TIMEOUT_SECONDS` | `30` | Maximum wait per prompt, from 1 to 60 seconds. Shorter outer deadlines still apply, including QuickJS execution limits. |

Leave `CODEX_QUICKJS_PIPE` off with either option. The server rejects this combination because a script with its own app-server connection could answer its own prompts.

## Handle a prompt

Keep reading the WebSocket while waiting for a turn or a direct `mcpServer/tool/call` result. For each `mcpServer/elicitation/request`, show the user the server, tool name and arguments. The server generates a fresh request ID on that connection. A direct tool call has a null `turnId`.

```json
{
  "id": "fb275387-f3a8-4783-b91f-6e16f5312c7f",
  "method": "mcpServer/elicitation/request",
  "params": {
    "threadId": "019a4600-3a4e-7000-9000-a128ee861cba",
    "turnId": null,
    "environmentId": null,
    "serverName": "docs",
    "mode": "form",
    "message": "Allow docs to call search?",
    "requestedSchema": {"type": "object", "properties": {}},
    "_meta": {"codex_approval_kind": "mcp_tool_call", "tool_name": "search", "tool_params": {"q": "API"}}
  }
}
```

Reply on that WebSocket with the same ID and one of `accept`, `decline` or `cancel`.

```json
{"id":"fb275387-f3a8-4783-b91f-6e16f5312c7f","result":{"action":"accept","content":null,"_meta":null}}
```

The server sends `serverRequest/resolved` to dismiss the prompt, including on timeout or interruption. Late and duplicate replies have no effect. Approval covers one call. A disconnect, rejection, invalid reply or missing client prevents dispatch. Background operations with no interactive client, including child agents, scheduled turns, webhooks and recovery, cannot invoke MCP tools with approvals enabled. Existing allowlists and thread revision checks still apply.

## MCP forms

The MCP server can send an `elicitation/create` form on the SSE stream of an interactive `tools/call` using the initialize-based Streamable HTTP versions. The app server relays up to eight forms per call. Each prompt and reply is limited to 256 KiB. A form has a null `_meta` because the server strips remote approval metadata. Render the requested schema and send an object in `result.content` on acceptance. Only the action and accepted form data return to the originating MCP session. Treat the message and schema as untrusted content and avoid sending secrets. URL prompts, biometric verification and multi-round 2026-07-28 requests are unsupported.

Run `test_elicitation.py` with the same `WASM` setting as [the other packaged tests](README.md#build-and-verify).
