# Thread metadata and history in the WASIX app server

Use `thread/read` with a canonical `threadId` to inspect metadata without opening
a thread or triggering hooks. An open ephemeral thread supports only this
metadata read. Durable histories require `CODEX_STATE_DIR` and remain readable
after archival. `includeTurns: true` returns the entire committed public
transcript. For smaller responses, use these native v2 methods.

| Method | Behavior |
| --- | --- |
| `thread/turns/list` | Defaults to newest first. `itemsView` can be `summary` (user messages and the last non-commentary answer), `notLoaded` (headers only), or `full`. |
| `thread/items/list` | Defaults to oldest first. Supply a `turnId` to scope the page to one turn. Within a turn, a cursor of the form `{"type":"item","itemId":"…"}` starts after that item in the requested direction. |
| `thread/items/read` | Requires `experimentalApi`. Supply a `turnId` and 1 to 100 `itemIds` for entries in saved order. |

Page sizes default to 25 and are clamped to 1 through 100. Continue with
`nextCursor` and the same scope and `sortDirection`. Reverse direction using
`backwardsCursor` to include the first entry of the previous page. An anchor
removed by a revert or rollback is invalid. Refresh the page without a cursor
in that case.

On `thread/resume` with `excludeTurns: true`, use `turnsBackwardsCursor` or
`itemsBackwardsCursor` with `sortDirection: "desc"` to hydrate the saved
transcript. A matching `itemsRevision` on resume and headers-only reads before
and after pagination allows clients to reuse cached item pages. Each page
currently loads the volume snapshot. Only committed public items are visible.
The API omits pending turns, private model history and QuickJS state. Deferred
image and tool-output retrieval are unavailable.

## Editing metadata

- `thread/name/set` trims and stores `name`, then emits `thread/name/updated`.
  `thread/list` matches `searchTerm` against this title or the initial preview.
- `thread/metadata/update` accepts a nonempty `gitInfo` patch. Omitted fields
  retain their value, and `null` clears a field. The supported keys are
  `branch`, `sha` and `originUrl`. The native Git URL sanitizer removes embedded
  credentials. Query strings and fragments are rejected. This is descriptive
  metadata only. No Git command runs.
- Values are bounded to 2048 bytes without control characters. Metadata edits
  on archived, stale or pending Persistent threads are rejected. Edits consume
  the same immutable revision budget as other durable operations and survive
  rollback. Forks record `forkedFromId` and inherit Git information.
- `thread/archive`, `thread/unarchive` and `thread/revert` emit their corresponding
  v2 notifications on the requesting connection.

Run `WASM=target/codex-mcp.webc python3 test_history.py` alongside
`test_workflows.py` to exercise the native schemas, cursor behavior, metadata
edits, fork and restart with loopback services.
