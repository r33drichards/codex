# Persist threads on Wasmer Edge

[app.durable.yaml](app.durable.yaml) is an opt-in template for a new,
single-tenant app. It mounts a volume named `threads` at `/data` and sets
`CODEX_STATE_DIR=/data`. The [read-only demo](app.edge.yaml) and the
[default manifest](app.yaml) leave persistence disabled. Use a separate app,
volume and credentials for each tenant.

With a state directory configured, `thread/start` persists a thread by
default. Send `{"ephemeral":true}` in its params to keep that thread out of
the store. Treat stored conversations and tool output as sensitive. Anyone
with the app's bearer token can act as the same client. Thread IDs do not
provide tenant isolation.

## Test a restart locally

Run the [build steps](README.md#build-and-verify) in this directory first.
The automated restart test uses local fixtures.

```sh
WASM=target/codex-mcp.webc python3 test_resume.py
```

For a manual check, set `WASIX_ENV_FILE` to a private file outside the
checkout containing a fresh `APP_TOKEN` and a trusted `MCP_URL`. Leave out
model credentials and `MCP_TOOLS` for this check. Initialization connects
to the MCP server for discovery. Wasmer's `--offline` flag applies only to
package resolution.

```sh
state_dir=$(mktemp -d)
run_local_wasix_server() {
  wasmer run --offline --net --volume "$state_dir:/data" \
    --env CODEX_STATE_DIR=/data --env-file "${WASIX_ENV_FILE:?set WASIX_ENV_FILE}" \
    target/codex-mcp.webc
}
run_local_wasix_server
```

1. Follow the [WebSocket client flow](README.md#client-flow) on
   `ws://127.0.0.1:9000/`. Run `thread/start`, check that
   `result.thread.ephemeral` is false and save `result.thread.id`.
2. Stop Wasmer and run `run_local_wasix_server` again in the same shell.
   Reusing `state_dir` is what preserves the test data.
3. Open a fresh connection, initialize it and call `thread/resume` with
   the saved ID in `params.threadId`. Check that the returned thread has
   the same ID. No model turn or tool invocation is needed.

Remove the temporary test data when finished. For longer local use, mount
a private directory on persistent storage instead of the temporary directory.

## Deploy a separate app

Use a private deployment checkout and set `WASMER_OWNER` to your Wasmer
namespace. The following commands create a uniquely named manifest next to
`wasmer.toml` so `package: .` resolves to the local build. Run them once.

```sh
wasmer login
app_name="codex-mcp-durable-$(openssl rand -hex 6)"
manifest="$PWD/$app_name.yaml"
sed "s/^name: .*/name: $app_name/" app.durable.yaml > "$manifest"
wasmer deploy --owner "${WASMER_OWNER:?set WASMER_OWNER}" --path "$manifest" --no-wait
```

The first deployment creates the app and volume. The server cannot start
until you configure its secrets. In the new app's **Environment Variables**
tab, set a unique, high-entropy `APP_TOKEN` and the trusted `MCP_URL`.
Mark credentials sensitive and choose **Save and redeploy**. Add
`MCP_TOKEN`, a narrow `MCP_TOOLS` allowlist, `OPENAI_MODEL` and
`OPENAI_API_KEY` only as needed. Keep keys in
[Wasmer app secrets](https://docs.wasmer.io/edge/learn/secrets).
The deploy command's `--env-file` option embeds values in version configuration.

Check that `GET /health` on the new HTTPS origin returns `200` and `ok`.
Use `wss` for the restart check above, deploying a new version between
starting and resuming the thread. Keep the generated manifest, including
the app ID Wasmer writes, for subsequent releases.

```sh
wasmer deploy --owner "$WASMER_OWNER" --path "$manifest"
```

## Residency, concurrency and retention

- The manifest pins the app and volume to `fr-roub1` in Roubaix, France.
  Check [region availability](https://docs.wasmer.io/edge/learn/regions)
  before deploying. Model providers and MCP servers process requests under
  their own retention and residency policies.
- [Edge volumes](https://docs.wasmer.io/edge/learn/volumes) support concurrent
  writers on multiple nodes within one region. Allow only one active writer
  per thread. The store relies on atomic directory renames to detect racing
  writes. Wasmer does not document that guarantee across Edge nodes. If a
  commit fails, check whether remote tools ran before retrying the turn.
- The store is append-only with no automatic pruning. Plan for growth,
  monitor usage in **Storage**, and set a retention and backup policy before
  sending sensitive data. Restrict volume access and leave S3 access disabled
  unless needed. Revoking a token does not erase stored history.
- **Removing or renaming the volume when deploying deletes its data.**
  Keep the `threads` volume in every deployment and rollback manifest.
  Wasmer documents daily backups. Confirm recovery and deletion requirements
  with the provider before relying on them.
