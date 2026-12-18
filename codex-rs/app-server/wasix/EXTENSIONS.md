# Skills and plugins on WASIX

Mount an operator-managed directory and set `CODEX_EXTENSIONS_DIR` to its
absolute path inside WASIX. Each instance reads the catalog once at startup.
Use a trusted, read-only mount separate from thread and account storage.
Restart the server after changing the files. Leave the variable unset for an
empty catalog.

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

## Limits and trust

- Skill text can affect model behavior and remote tool calls. Treat all
  installed content as instructions you trust. Users of the app share
  the catalog. Selected instructions reach the model and may remain in
  durable model history after the mount changes.
- Only the root working directory and local marketplace are available.
  Discovery returns the startup snapshot even for refresh requests. Install,
  update and remove packages through the mount. This adapter does not
  run scripts, load arbitrary supporting files, configure MCP servers from
  plugin manifests, or launch plugin apps, hooks or schedules.
- The catalog accepts up to 16 plugins and 64 skills, 64 KiB per file,
  1,024 bytes per skill description and 128 directory entries per scan.
  Names and folder components use up to 64 ASCII letters, digits, dots,
  underscores or hyphens. Leading dots are reserved. Invalid packages,
  duplicate names and symlinks in selected paths prevent startup.

Run the packaged [integration test](test_extensions.py) after building.

```sh
WASM=target/codex-mcp.webc python3 test_extensions.py
```
