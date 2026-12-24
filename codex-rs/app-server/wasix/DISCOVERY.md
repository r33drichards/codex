# Models and settings on WASIX

After `initialize`, a client can populate its model picker and settings using the
native v2 requests. These requests use local deployment metadata and never
perform a model call.

- `modelProvider/list` returns the fixed provider ID `openai`, also used by
  thread responses. A deployment with `RESPONSES_URL` reports a custom gateway
  with externally configured authentication. The deployment URL stays private. See [gateway edits](#editing-the-responses-gateway) for optional overrides.
  `modelProvider/capabilities/read` reports no built-in web search or image
  generation. Separately configured MCP tools can provide those capabilities.
- `model/list` filters the [native catalog](../../models-manager/models.json)
  to the available models: `OPENAI_MODEL` plus the comma-separated
  `CODEX_AVAILABLE_MODELS` allowlist (trimmed, deduplicated). Only
  `OPENAI_MODEL` is marked `isDefault`. It supports `modelProvider`,
  `includeHidden`, `cursor` and `limit`. Unknown model IDs get a text-only
  picker entry with no advertised effort presets. The required picker
  default falls back to `medium` on these entries. This fallback does not
  change the model request. Threads select among these models per
  [thread settings](PERSISTENT.md#select-a-model-per-thread); credentials
  and endpoint stay deployment-wide.
- `account/read` reports API-key presence in API-key mode. ChatGPT mode still
  uses the [managed account](CHATGPT.md).
- `experimentalFeature/list` exposes `code_mode`, `multi_agent`, `plugins` and
  `apps`, including name filtering, pagination and compact rows. The flags
  apply to the entire deployment. Subagents default to enabled and can be
  disabled with `CODEX_SUBAGENTS=0`. The plugins flag tracks the extension
  mount. A supplied `threadId` is checked for valid syntax.
- `permissionProfile/list` returns the fixed `:read-only` profile. Remote
  tools run with their own permissions.
- `app/list` and `app/installed` return empty catalogs because hosted
  ChatGPT connectors are unavailable. Use `mcpServerStatus/list` for remote
  servers and `plugin/installed` for mounted plugins.
- `config/read` exposes a limited set of effective defaults. Use
  `includeLayers: true` for precedence and versions or `excludeOrigins: true`
  to skip origin metadata. There are no project layers, so `cwd` has no
  effect. `configRequirements/read` returns null requirements.

## Changing defaults

Writes affect **all clients** of this deployment. Enable these settings only
for a private app whose authenticated callers are trusted to manage it. This
includes the [QuickJS app-server pipe](QUICKJS.md) if enabled.

| Key | Values | Deployment setting |
| --- | --- | --- |
| `model_reasoning_effort` | [Reasoning preset](PERSISTENT.md) or `null` to clear the override | `CODEX_CONFIG_WRITES=1` and a private `CODEX_STATE_DIR` |
| `plugins."docs@wasix".enabled` | Boolean for an installed plugin | [Extension management](EXTENSIONS.md) |

For example, set the default effort for future threads using a native request.

```json
{"id":4,"method":"config/value/write","params":{"keyPath":"model_reasoning_effort","mergeStrategy":"replace","value":"high"}}
```

`config/batchWrite` takes up to 128 edits, all targeting one settings file.
Both `replace` and `upsert` assign these scalar settings. A batch with any
unknown key or invalid value fails before publication. Omit `filePath` or
supply the exact path reported for the setting. Use the returned `version` as
`expectedVersion` on the next write to detect conflicts. These checks serialize
writes within one server process. Run only one writer process per volume.

The effort override is stored in `codex-defaults-v1.json` in the state directory.
It takes precedence over `CODEX_REASONING_EFFORT` while writes are enabled.
Explicit thread or turn settings still take precedence. Existing loaded
threads keep their selected effort, including when `reloadUserConfig` is true.
A resumed thread without a saved effort uses the current default.
Plugin settings use the separate extension registry. See [remote MCP](MULTI_MCP.md)
for reloading connections after changing plugins.

The deployment controls the available-model allowlist, provider selection,
credentials and connection policy. Arbitrary config keys are unavailable. Per-thread model/effort selection within the allowlist is
covered under [thread settings](PERSISTENT.md#select-a-model-per-thread),
including the WASIX `reasoningEffort` alias and `null`-reset extensions.

## Editing the Responses gateway

A private API-key deployment can allow direct WebSocket clients to edit
its single provider (`openai`). Enable `CODEX_CONFIG_WRITES=1`, set
`CODEX_STATE_DIR`, and set `CODEX_PROVIDER_GATEWAYS` to a JSON array of
1–32 allowed base URL and environment variable pairs. For example, use
`[{"baseUrl":"https://models.example.org/v1","envKey":"TEAM_API_KEY"}]`.
Set the credential itself in the named deployment variable. Never put a
secret in the URL. Clients can see the selected base URL and key name.

Call `modelProvider/config/write` with the following parameters.

```json
{"settings":{"type":"customGateway","providerId":"openai","name":"Team","baseUrl":"https://models.example.org/v1","envKey":"TEAM_API_KEY"}}
```

The server appends `/responses`. It requires HTTPS except for loopback,
rejects embedded credentials, queries and fragments, and checks the exact
URL and key name together. Omitted fields retain their values. Set both
`baseUrl` and `envKey` to null to restore the original deployment endpoint
and key. The original endpoint remains private. `modelProvider/list`
returns the current selection. Failed edits leave it unchanged.

The server stores the selection in `codex-provider-v1.json` without key
values and revalidates it on restart. Reset the route before removing its
allowlist entry. Edits affect subsequent turns across all threads, including
scheduled turns. Running turns keep their route. Changing the route blocks
recovery of a pending Persistent turn and may require canceling it. Drain pending work before changing routes.
The server does not support creating additional providers, Bedrock, GCP
or edits to the ChatGPT backend.
