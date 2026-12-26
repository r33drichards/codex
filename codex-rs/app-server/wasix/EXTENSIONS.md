# Skills and plugins on WASIX

Mount a trusted, read-only directory at `/extensions` inside WASIX.
Keep it separate from thread and account storage. The server scans the
mount once at startup by default. If it is absent, the catalog starts
empty. To use another directory, set `CODEX_EXTENSIONS_DIR` to its
absolute path. An invalid explicit path prevents startup.

An example mount at `/extensions` contains the following files.

```text
/extensions/
  skills/
    summarize/
      SKILL.md
      agents/openai.yaml
  plugins/
    docs/
      .codex-plugin/plugin.json
      skills/
        guide/
          SKILL.md
```

Codex's [native frontmatter parser](../../skills/src/parser.rs) reads
`SKILL.md`. The folder name is the fallback when `name` is omitted.

```markdown
---
name: summarize
description: Summarize an article and list open questions.
---
Give a three-sentence summary. Quote the article when an exact figure matters.
```

By default the model can discover descriptions and use the `load_skill`
function with a catalog name to read instructions. To require explicit
selection, put the following in the skill's `agents/openai.yaml` file.

```yaml
policy:
  allow_implicit_invocation: false
```

For the plugin above, use a manifest at `plugins/docs/.codex-plugin/plugin.json`.

```json
{"name":"docs","version":"1.0.0","description":"Documentation tools","skills":["./skills/"]}
```

Omitting `skills` uses the plugin's `skills/` directory. An explicit string or
array of `./` paths can select individual skill directories or collections
within the plugin. For example, if `guide/SKILL.md` declares `name: guide`,
the model and clients see `docs:guide`. The plugin ID is `docs@wasix`.

## Agent-created skills

For a trusted deployment, mount a writable volume at `/data` and set these
environment variables before starting the server.

```sh
CODEX_STATE_DIR=/data
CODEX_AGENT_SKILLS=1
```

This enables two model tools in parent turns, independent of extension
management. No marketplace or MCP server is required for skill storage.
All users and automated turns on the instance share these instructions.
Enable this only when every caller can be trusted to influence future
turns. Use one writer per volume. Keep secrets and private data out of skills.

- `register_skill` takes a new `name`, a one-line `description` and Markdown
  `instructions`. The model is encouraged to save verified reusable workflows.
- `load_skill` returns the current instructions with a revision for agent
  skills. When the model verifies an improvement, it can call `edit_skill`
  with the same three fields and the current `revision`. Edits replace the
  full text. A stale edit fails. Reload the skill before retrying.
- The model decides when to save improvements during a turn. There is no
  background training or review job. Mounted skills, plugins and scripts
  remain read-only. Disabled or uninstalled skills cannot be edited.

The writable scope is `$CODEX_STATE_DIR/skills/<name>/SKILL.md` (normally
`/data/skills`). Write ordinary upstream folders there: YAML frontmatter
with name and description, Markdown body, optional `scripts/`, `references/`
and `assets/`. Use plain writes for binary data or custom metadata. Finish
writing before refreshing with `skills/list` and `{"forceReload":true}`
or restarting. Do not race plain writes with wrappers. Mounted packages
remain read-only. Names must be unique across both scopes.

Both wrappers accept an optional `files` array, for example
`[{"path":"scripts/check.py","content":"print(42)"}]`. Paths are relative
to the skill folder; no traversal or root SKILL.md. Omit files on edit
to keep them. By default an array replaces all supporting files and
`[]` clears them. For large folders, register the skill first, then call
`edit_skill` with `"merge_files": true` for each batch. Only supplied paths
are added or replaced; an empty batch preserves all files. Include the
full description and instructions and use the revision returned by the
previous call. Each batch is published separately.

Supply only the Markdown body as instructions. A digest of
all file names and contents serves as the revision. The wrapper stages
a complete folder and checks the disk revision before swapping it in.
Keep space for a temporary copy. Use plain writes to preserve special
permissions, empty directories or extra frontmatter.

Lists expose metadata. Name-only `load_skill` returns SKILL.md, revision
and available paths. Use `{"name":"totals","path":"scripts/check.py"}`
to load one UTF-8 file. Writable scripts are data, never registered with
`run_skill_script`. Like upstream, there is no per-file, per-skill,
skill-count or aggregate size cap on skill storage; the volume itself is
the only limit. Symlinks and special files inside skills are rejected.

On first startup the server imports `codex-agent-skills-v1.json` into
folders, preserving the original revision in YAML and keeping the source
unchanged for verification. Identical interrupted imports resume. Resolve
conflicting folders manually; migration never overwrites them. A digest
receipt alongside the legacy file prevents reimport after later edits or
deletions. A changed legacy source after migration requires manual review.
Disabling CODEX_AGENT_SKILLS hides this scope without deleting it.

## Client protocol

After [initialization](README.md#client-flow), use the native discovery RPCs.

```jsonl
{"id":2,"method":"skills/list","params":{}}
{"id":3,"method":"plugin/list","params":{}}
{"id":4,"method":"plugin/installed","params":{}}
{"id":5,"method":"plugin/read","params":{"pluginName":"docs","marketplacePath":"/extensions/plugins"}}
```

Pass the exact name and path from `skills/list` as a skill item. A plugin
mention uses its ID and lets the model choose among that plugin's implicitly
available skills.

```jsonl
{"id":6,"method":"turn/start","params":{"threadId":"THREAD_ID","input":[{"type":"skill","name":"summarize","path":"/extensions/skills/summarize/SKILL.md"},{"type":"text","text":"Summarize the article above."}]}}
{"id":7,"method":"turn/start","params":{"threadId":"THREAD_ID","input":[{"type":"mention","name":"docs","path":"plugin://docs@wasix"},{"type":"text","text":"Use the guide to explain the steps."}]}}
```

Use the native `plugin/skill/read` fields to request an enabled plugin's
mounted skill text, including its frontmatter. Supply `wasix` and the local
plugin ID from `plugin/list` in the remote selector fields. Both the short
and namespaced skill names work. Unknown or disabled skills return null.
This adapter reads the catalog snapshot without contacting a remote service.

```jsonl
{"id":20,"method":"plugin/skill/read","params":{"remoteMarketplaceName":"wasix","remotePluginId":"docs@wasix","skillName":"docs:guide"}}
{"id":21,"method":"hooks/list","params":{}}
```

`hooks/list` reports active plugin instructions as managed prompt hooks.
A timeout of zero indicates that instruction injection runs synchronously.
The native hook schema has no handler type for an in-process deny list.
The response identifies each active `denyTools` policy in its warnings.
Use `plugin/read` to see both declared hook events.

## Local marketplace and lifecycle

Use `CODEX_EXTENSION_MANAGEMENT=1` on private deployments to let authenticated
clients select packages from the operator's mount. All clients share these
choices. Leave management off to prevent RPC writes and live reloads.

- Put preinstalled bundles in `skills/` and `plugins/` as shown above.
- Put optional bundles in `marketplace/skills/` and `marketplace/plugins/`
  using the same directory layout. The server scans the whole mount at startup
  and checks the same limits and path rules for every package.
- Installation enables a mounted bundle. Uninstalling removes its tools and
  skills from the active catalog and leaves the operator's files untouched.
  Clients can only select catalog entries. Client-supplied URLs, paths to
  arbitrary packages, remote marketplaces and package uploads are unsupported.
- The local marketplace is named `wasix`. Use the path returned by `plugin/list`.
  It points to `marketplace/` if present and `plugins/` otherwise. Use
  `plugin/installed` to show installed plugins. With the experimental API
  enabled, `plugin/search` searches names and descriptions with pagination.

For example, a package at `marketplace/plugins/news/` with manifest name
`news` can be installed, disabled, re-enabled and removed as follows.

```jsonl
{"id":8,"method":"plugin/install","params":{"marketplacePath":"/extensions/marketplace","pluginName":"news"}}
{"id":9,"method":"config/value/write","params":{"keyPath":"plugins.news@wasix.enabled","value":false,"mergeStrategy":"replace"}}
{"id":10,"method":"config/value/write","params":{"keyPath":"plugins.news@wasix.enabled","value":true,"mergeStrategy":"replace"}}
{"id":11,"method":"plugin/uninstall","params":{"pluginId":"news@wasix"}}
```

Use native `skills/config/write` with exactly one selector, `name` or `path`,
to change an installed skill's enablement. A disabled plugin overrides its
skills' individual settings. Three WASIX-specific methods manage standalone
skill packages. The following example assumes `marketplace/skills/reader/`.

```jsonl
{"id":12,"method":"skills/available","params":{}}
{"id":13,"method":"skills/install","params":{"name":"reader"}}
{"id":14,"method":"skills/config/write","params":{"name":"reader","enabled":false}}
{"id":15,"method":"skills/uninstall","params":{"name":"reader"}}
```

To update packages, change the trusted mount and call `plugin/reconcile`
or `marketplace/upgrade` with empty parameters. With management enabled,
`skills/list` with `forceReload` and `plugin/list` with `forceRefetch` also
refresh the whole mount. A failed scan preserves the previous catalog.
When clients receive `skills/changed`, they should refresh their inventory.

The app saves installation and enablement settings to
`$CODEX_STATE_DIR/codex-extensions-v1.json` when configured. Use one writer
instance per volume. A process reads settings on startup and keeps them
in memory, including when other processes write the same volume. Without
a state directory, the selections last for the current process. Settings are
keyed by stable names and IDs and apply again if a bundle is reintroduced.

## Scripts, remote tools and hooks

The [QuickJS script runner](SCRIPTS.md) enables mounted JavaScript and
TypeScript scripts by default. Set `CODEX_SKILL_SCRIPTS=0` for a catalog
without executable skill scripts.
Set `CODEX_PLUGIN_MCP=1` to load [plugin-managed remote MCP servers](MULTI_MCP.md#plugin-managed-servers)
from `.mcp.json`. Call `config/mcpServer/reload` on open connections after
installing or updating a plugin that contributes servers.

A plugin manifest may declare WASIX hooks for instructions and tool denial.
For example, the following plugin supplies guidance to new threads and
blocks one model-facing MCP tool.

```json
{"name":"policy","wasixHooks":{"instructions":"Use metric units","denyTools":["mcp__remote__echo"]}}
```

Treat hooks as app behavior. Any client with extension management access
can disable a plugin. Keep access controls on the remote MCP services.

## Limits and trust

- Skill text can affect model behavior and remote tool calls. Treat all
  installed content as instructions you trust. Users of the app share
  the catalog. Selected instructions reach the model and may remain in
  durable model history after the mount changes.
- Only the root working directory and local marketplace are available.
  The adapter does not launch subprocesses, plugin apps or schedules.
- The mounted catalog accepts up to 16 plugins, 1,024 bytes per skill
  description and 128 directory entries per scan. Skill count and file
  sizes are not capped, matching upstream.
  Names and folder components use up to 64 ASCII letters, digits, dots,
  underscores or hyphens. Leading dots are reserved. Invalid packages,
  duplicate names and symlinks in selected paths prevent startup.

Run the packaged [integration test](test_extensions.py) after building.

```sh
WASM=target/codex-mcp.webc python3 test_extensions.py
```
