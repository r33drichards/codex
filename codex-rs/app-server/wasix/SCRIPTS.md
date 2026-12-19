# Executable skills on WASIX

WASIX discovers JavaScript and TypeScript by default in the `scripts/`
directory beside each mounted [SKILL.md](EXTENSIONS.md). Mount trusted
skills under `/extensions`. Set `CODEX_SKILL_SCRIPTS=0` to disable
scripts while keeping the instructions available. `CODEX_QUICKJS=0`
disables all QuickJS execution, including skill scripts.
An enabled script can call the same [remote MCP tools](MULTI_MCP.md)
available to QuickJS, including tools with side effects.

## Example

For a skill named `summarize`, place the following in
`skills/summarize/scripts/echo.ts` and describe the arguments in `SKILL.md`.
This example needs an allowlisted `echo` tool on a server named `remote`.

```ts
const text: string = skillArgs.text;
const result = await mcp.callTool("host", "mcp__remote__echo", {text});
console.log(result.content[0].text);
```

The model sees the `run_skill_script` tool when any enabled skill with a
script allows implicit invocation or has been selected for this turn.
It takes `name`, `script` and an `arguments` object. The server verifies the
skill and filename against the active catalog on each call.
Plugin skills use their full name such as `docs:guide`. The model can
run explicit-only scripts when the client selects the corresponding skill
by name and path in a `skill` item sent with `turn/start` or `turn/steer`.
That permission lasts only for the turn. Recovery restores selections made
before the checkpoint. A change to the enabled scripts or their code
blocks automatic recovery of unfinished persistent turns.
An authenticated client can also select scripts directly.

## Client requests

These WASIX extensions are available after initialization. Use the ID of an
open thread to run a script.

```jsonl
{"id":2,"method":"skills/scripts/list","params":{}}
{"id":3,"method":"skills/scripts/run","params":{"threadId":"THREAD_ID","name":"summarize","script":"echo.ts","arguments":{"text":"hello"}}}
```

The list result maps enabled skill names to filenames under `scripts`,
for example `{"scripts":{"summarize":["echo.ts"]}}`. The run result
contains console `output` and an `error` on guest failure. Unknown scripts
and invalid arguments return a request error. The client supplies only
JSON data and exact catalog identifiers. A direct call runs outside a
model turn and does not append to thread history. It uses the same MCP
authorization as `mcpServer/tool/call`, including configured approvals.
Model calls emit `dynamicToolCall` items and nested MCP events with
the usual turn hooks.

Scripts receive the JSON object as `skillArgs`. The alias `skillInput`
refers to the same object. Requests may use `input` in place of
`arguments`. Supplying both fields is an error.

## Limits

- Discovery considers up to eight regular `.js` or `.ts` files directly in
  each skill's `scripts/` directory. It rejects symlinks, invalid names,
  more than 128 directory entries, files over 24 KiB and more than 64 KiB
  of scripts per skill. Shell and Python files are ignored.
- Scripts execute in a fresh [QuickJS](QUICKJS.md) context. The encoded
  argument prelude and source together must fit in 32 KiB. The same
  five-second guest timeout, heap, output, worker and MCP limits apply.
  This time includes waiting for MCP responses. An interrupted or timed
  out remote operation may already have taken effect.
- Skill scripts have no access to the app-server self-pipe, even if the
  operator enables it for Code Mode. They cannot access the local
  filesystem, start subprocesses or make arbitrary network requests.

Run `WASM=target/codex-mcp.webc python3 test_scripts.py` after packaging.
