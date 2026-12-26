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

Ordinary webhook turns also checkpoint completed model/tool steps at each
inference boundary, checkpoint each tool step before dispatch, and checkpoint
the staged final turn before publication. A crash after a recorded tool
result resumes from that boundary; a crash after the final answer commits the
staged turn without sampling or dispatching tools again. A crash inside a
dispatched call whose outcome was never recorded resumes upstream-style:
that call is answered `aborted` (outcome unknown; verify current state before
repeating any side effect), later calls in the step are skipped, recorded
answers are kept, and nothing is re-dispatched. A live unconfirmed MCP
dispatch returns the same aborted result in-turn. Recovery attempts remain
bounded per checkpoint (8, with 30s–480s backoff between claims; recording
a new tool answer resets the budget, so a long turn that keeps progressing
is not bounded by it); exhausting them, a changed thread revision, or a
missing/tombstoned job still dead-letters rather than replaying. Resume
failures are logged (`webhook resume-pending ... error=`) so an exhausted
budget is diagnosable.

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
| `thread/list` | Returns thread metadata and read receipts. Filter by `includedThreadIds`, `excludedThreadIds`, `sourceKinds`, `modelProviders` or `cwd`. The optional `searchTerm` matches the name or opening prompt preview. |
| `thread/read` | Send `threadId` to read metadata without opening a session. Set `includeTurns` to retrieve all committed public turns. See [history pages](HISTORY.md). |
| `thread/name/set` | Set a nonempty `name`. Emits `thread/name/updated`. |
| `thread/metadata/update` | Patch `gitInfo` fields `sha`, `branch` and `originUrl`. Omit fields to keep their value or send null to clear them. Assign or clear [project membership](ORGANIZATION.md#projects) with `projectId`. |
| `thread/readState/update` | Send `operation` as `{"type":"read"}` or `{"type":"unread"}` with `expectedRevision` from the last read receipt. Stale revisions fail. The receipt is shared by the deployment, like its history. |
| `thread/search` | Requires `searchTerm`. Case-insensitive substring search over public text returns a thread and snippet per match. |
| `thread/fork` | Send `threadId` and optionally `lastTurnId` (inclusive) or `beforeTurnId` (exclusive). Opens an independent copy of a stored thread. Set `ephemeral: true` to keep the branch only in memory. Paginated ephemeral forks require `excludeTurns: true`. Schedules, child stores and live subscriptions are separate. |
| `thread/archive` | Send `threadId` to hide a thread and disallow resume. Archiving the current thread detaches it. Disable schedules before archiving. |
| `thread/unarchive` | Send `threadId` to restore visibility. Resume separately. |
| `thread/revert` | On the open thread, send `threadId` and `beforeTurnId` to remove that turn and later turns from active history. Retrieve the retained transcript with `thread/read` or `thread/turns/list`. |
| `thread/rollback` | Send `threadId` and a positive `numTurns` to remove that many trailing records, including compactions. Returns the retained transcript. |
| `thread/delete` | Permanently remove the durable thread, its child stores, pending settings, schedule and recovery journal. Independent forks and external effects remain. [Saved side chats](ORGANIZATION.md#saved-side-chats) survive unless explicitly included in `savedSideChatIds`. |

List and search scan the volume. Both accept `archived` (default false),
`sortKey` (`created_at`, `updated_at` or `recency_at`), `sortDirection` (`desc` or `asc`),
`limit` (1–100, default 25) and the previous page's `nextCursor` as `cursor`.
Keep the filters unchanged between pages.

Experimental clients can use `thread/search/stream` with the same parameters.
`thread/search/partial` carries the original request ID and best-effort
matches in discovery order. Use the final response for sorted results and
pagination. Up to four searches can run per socket. Send `requestId` with
`thread/search/cancel` or `thread/search/stream/cancel` to cancel the matching
request. A completed search wins a race with cancellation.

Metadata, receipt, archive, unarchive and rollback changes append immutable control records. They
consume the same revision and byte budget as turns. Rollback restores model
history and Code Mode state without reclaiming space, deleting child
histories, undoing external writes or forgetting webhook receipts. Older
binaries cannot interpret these records. Back up the volume before upgrading.

## Thread attachments

Use `thread/attachment/add` to associate a small JSON record with a durable
thread. For example, a client can save a reference to a document it owns.

```json
{
  "threadId": "<thread ID>",
  "attachmentType": "document",
  "identityKey": "report-14",
  "payload": {"title": "Weekly figures"}
}
```

A second add with the same type and key returns the original attachment
with `outcome: "existing"` and leaves its payload unchanged. To remove it,
send `thread/attachment/remove` with the same fields except `payload`.
The connection receives `thread/attachment/updated` after the response
only when the operation created or deleted a record.

Use `thread/attachment/list` with `threadId` to page through a thread's
attachments. Use `thread/attachmentOwner/list` with `attachmentType` and
`identityKey` to find all matching threads on the volume, including empty
threads. Set `archived` to filter owners or omit it to include both active
and archived owners. Both methods accept `limit` (default 25, maximum 100)
and return `nextCursor` for the next request's `cursor`.

Types and keys must each contain non-whitespace text and fit in 256 bytes.
Each thread can have up to 100 current attachments. Each JSON payload can
use up to 64 KiB. The store records changes against the thread's shared
revision and byte budgets, keeping payloads separate from model input.
Rollback keeps current attachments, and a durable fork receives independent copies
with new IDs. Removing an attachment leaves earlier immutable records
on the volume, where authenticated `db/query` callers can still read them.

### Secret-bearing webhook turns

Recognized credentials (including Twitch live keys, labeled assignments,
common token prefixes and structured credential fields) are acknowledged
with 204 but dropped before admission. Queued input skips these events;
a claimed sweep retry dead-letters them without executing them. Matching
dead letters retain only a redaction marker, reason and timestamp. Detection
is heuristic: it can discard benign examples and miss unfamiliar or encoded
credentials. Never send credentials through chat or manually resend raw records.

Rotate first. Quiesce all writers and sweeps, reconcile any outstanding tool
journal, then use a trusted local mount of the store and a known turn UUID.
Do not print payloads. From this directory:

    python3 webhook_cleanup.py /mount/codex-threads-v1 TURN_UUID redact
    python3 webhook_cleanup.py /mount/codex-threads-v1 TURN_UUID redact --apply

Without --apply this only counts matching records. Both modes of remediation
publish a permanent stop directory first and remove any queued job. Redact
replaces an existing dead letter with a minimal marker; substitute purge to
remove it instead. Rerun the dry run to check counts (one for a retained
marker, zero after purge). Keep the stop directory to block duplicate delivery.
This does not erase thread or channel history, backups, journals or logs.
Handle those separately. Verify deployment with synthetic data only.
