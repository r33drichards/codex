# Persist threads on Wasmer Edge

[app.durable.yaml](app.durable.yaml) is an opt-in template for a new,
single-tenant app. It mounts a volume named `threads` at `/data` and sets
`CODEX_STATE_DIR=/data`. The [read-only demo](app.edge.yaml) and the
[default manifest](app.yaml) leave persistence disabled. Use a separate app,
volume and credentials for each tenant.

With a state directory configured, `thread/start` persists a thread by
default. Send `{"ephemeral":true}` in its params to keep that thread out of
the store. Treat stored conversations and tool output as sensitive. All
authorized WebSocket clients share the same storage. Thread IDs do not
provide tenant isolation.

[Persistent mode](PERSISTENT.md) also saves checkpoints for unfinished
interactive turns. A disconnect can leave work running. Use
[recovery status and cancellation](PERSISTENT.md#check-recovery-after-a-disconnect)
before retrying a request or rolling back to a version without recovery.
New servers can read older thread records. Once a thread saves a reasoning
effort, its header or subsequent revisions can be unreadable by older
versions. Back up the volume before upgrading. Drain pending turns before
switching to a release that does not enforce recovery claims.

[Code Mode](QUICKJS.md) stores changed JSON snapshots alongside the turn
on this volume. The snapshot is private to the thread and counts toward
its storage budget. It is not sent to the model or returned by `thread/resume`.
A script can explicitly read and print these values. New releases read
older records. Older binaries cannot replay records containing Code Mode
calls or snapshots. Back up the volume before rolling back.

## Automated persistence test

The [release workflow](README.md#automatic-deployment) uses
[app.durable.edge.yaml](app.durable.edge.yaml) for
[r33drichards/codex-store-f8330fbf7c](https://wasmer.io/apps/r33drichards/codex-store-f8330fbf7c).
It keeps `threads` mounted at `/data` in `fr-roub1` and sets
`CODEX_STATE_DIR=/data`. The separate stateless service
`codex-store-fx-f8330fbf7c.wasmer.app` serves an empty tool list at `/mcp`
and deterministic replies for model `fixture` at `/responses`. Use only
synthetic messages. The fixture needs no provider credentials.

The workflow tests [the provider](fixture/README.md) locally and deploys
the durable server. To verify delivery by Wasmer's clock after deployment,
run the separate [scheduled recall test](fixture/README.md#verify-live-scheduled-recall).
It waits for two automatic turns and deletes its test schedule.

The [deployment script](../../../.github/scripts/deploy_wasix.py) uses
`WASMER_TOKEN` with the Wasmer CLI to read the active version's
`user_yaml_config` privately. Only the deployment job can request a
short-lived JWT from GitHub Actions. The synthetic app checks the GitHub
issuer, the app's HTTPS origin as audience and the exact subject
`repo:r33drichards/codex:environment:wasmer-edge`. Restrict that GitHub
environment to `main`. If the repository uses a custom or immutable subject
format, update both the manifest and the deployment script before rollout.
The JWT stays in the client. The scheduled job keeps its own credential.

When migrating an existing shared-token release, the workflow first
activates a JWT-only baseline. It then runs the checks below across two
distinct JWT-only releases. It never uses the old shared credential.
If migration fails after activation, rollback restores the original release
and its authentication policy.

1. Before staging, the workflow writes a random value into a durable thread
   and reconnects to verify the saved turn on the active version. It checks
   that a separate ephemeral thread cannot be resumed.
2. It stages a release with a random generation value to force a distinct
   version, activates it and verifies the version on `/health` and WebSocket
   connections. It also sends the [heartbeat job](HEARTBEATS.md) request
   directly and verifies that the new version accepts it.
3. It resumes the thread and asks for the value without repeating it.
   The fixture answers only when the previous exchange is present.
4. The [WebSocket test](../../../.github/scripts/wasix_persistence.py)
   races two writers on another thread. Exactly one must commit. Resuming
   with `excludeTurns` must still let the fixture recall the winning value.

If verification fails after activation, the workflow reactivates the
previous version and checks its health. If rollback fails, use the Wasmer
dashboard to activate the previous version and confirm its
`X-Edge-App-Version-Id` on [`/health`](https://codex-store-f8330fbf7c.wasmer.app/health).
Version changes preserve the volume. Test threads accumulate across runs.

## Test a restart locally

Run the [build steps](README.md#build-and-verify) in this directory first.
The automated restart test uses local fixtures.

```sh
WASM=target/codex-mcp.webc python3 test_resume.py
```

For a manual check, set `WASIX_ENV_FILE` to a private file outside the
checkout containing the [OIDC settings](README.md#websocket-authentication)
and `MCP_SERVERS={}`. Obtain a matching JWT for the client. Leave out
model credentials for this check. Wasmer's `--offline` flag applies only
to package resolution.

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
until you configure its issuer and audience. In the new app's **Environment
Variables** tab, set `OIDC_ISSUER`, `OIDC_AUDIENCE`, `OIDC_SUBJECT` for the
owner and `MCP_SERVERS={}`.
Mark credentials sensitive and choose **Save and redeploy**. Configure
[remote tools](MULTI_MCP.md) and [model access](README.md#configuration)
only as needed. [ChatGPT login](CHATGPT.md) requires a private app. Keep keys in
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
- Committed history and recovery headers are append-only. Superseded
  recovery payloads are cleaned up on a best-effort basis. Plan for growth,
  monitor usage in **Storage**, and set a retention and backup policy before
  sending sensitive data. Restrict volume access and leave S3 access disabled
  unless needed. Revoking a token does not erase stored history.
- **Removing or renaming the volume when deploying deletes its data.**
  Keep the `threads` volume in every deployment and rollback manifest.
  Wasmer documents daily backups. Confirm recovery and deletion requirements
  with the provider before relying on them.

## Managing durable threads

Use these WebSocket requests after initialization. Every authorized client
can list, read and change the deployment's durable threads. Use a private
volume and pin `OIDC_SUBJECT` for a single owner.

| Method | Parameters and behavior |
| --- | --- |
| `thread/list` | Returns metadata with empty turns. Optional `searchTerm` filters the first 120 characters of the opening prompt. |
| `thread/search` | Requires `searchTerm`. Case-insensitive substring search over public text returns a thread and snippet per match. |
| `thread/fork` | On a fresh socket, send `threadId` and optionally `lastTurnId` (inclusive) or `beforeTurnId` (exclusive). Opens the independent durable copy. Schedules, child stores and live subscriptions are separate. |
| `thread/archive` | Send `threadId` to hide a thread and disallow resume. Archiving the current thread detaches it. Disable schedules before archiving. |
| `thread/unarchive` | Send `threadId` to restore visibility. Resume separately. |
| `thread/revert` | On the open thread, send `threadId` and `beforeTurnId` to remove that turn and later turns from active history. Resume on a fresh socket to retrieve the retained transcript. |
| `thread/rollback` | Send `threadId` and a positive `numTurns` to remove that many trailing records, including compactions. Returns the retained transcript. |

List and search scan the volume. Both accept `archived` (default false),
`sortKey` (`created_at` or `updated_at`), `sortDirection` (`desc` or `asc`),
`limit` (1–100, default 25) and the previous page's `nextCursor` as `cursor`.
Keep the filters unchanged between pages.

Archive, unarchive and rollback append immutable control records. They
consume the same revision and byte budget as turns. Rollback restores model
history and Code Mode state without reclaiming space, deleting child
histories, undoing external writes or forgetting webhook receipts. Older
binaries cannot interpret these records. Back up the volume before upgrading.
