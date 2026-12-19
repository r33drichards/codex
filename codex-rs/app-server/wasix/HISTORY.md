# Thread metadata and history in the WASIX app server

Use `thread/read` with a canonical `threadId` to inspect metadata without opening
a thread or triggering hooks. Ephemeral threads retain public history,
name and Git metadata until unloaded. Durable histories require `CODEX_STATE_DIR` and remain readable
after archival. `includeTurns: true` returns the entire committed public
transcript. Start a thread with `historyMode: "paginated"` to omit the
full transcript from future resume responses. Both durable and in-memory
forks inherit this mode. An optional `initialTurnsPage` on resume accepts
the view, sort direction and limit of `thread/turns/list`.

For smaller responses, use these native v2 methods.

| Method | Behavior |
| --- | --- |
| `thread/turns/list` | Defaults to newest first. `itemsView` can be `summary` (user messages and the last non-commentary answer), `notLoaded` (headers only), or `full`. |
| `thread/items/list` | Defaults to oldest first. Supply a `turnId` to scope the page to one turn. Within a turn, a cursor of the form `{"type":"item","itemId":"…"}` starts after that item in the requested direction. |
| `thread/items/read` | Requires `experimentalApi`. Supply a `turnId` and 1 to 100 `itemIds` for entries in saved order. |
| `thread/images/read` | Use the fields in a deferred `imageRef` together with the `threadId` to read an inline image data URL. |
| `thread/metadata/list` | Records for MCP calls, agent collaboration, commentary and reasoning in the public history. Optional `turnId`. Up to 128 records per page. |
| `thread/timeline/list` | Turn boundaries and public items in chronological order. |
| `thread/searchOccurrences` | Case-insensitive `searchTerm` matches in visible user and assistant messages. Snippet ranges use UTF-16 code units. Use `turnCursor` to open the matching turn. |

Turn and item page sizes default to 25 and are clamped to 1 through 100. Continue with
`nextCursor` and the same scope and `sortDirection`. Reverse direction using
`backwardsCursor` to include the first entry of the previous page. An anchor
removed by a revert or rollback is invalid. Refresh the page without a cursor
in that case.

On `thread/resume` with `excludeTurns: true`, use `turnsBackwardsCursor` or
`itemsBackwardsCursor` with `sortDirection: "desc"` to hydrate the saved
transcript. A matching `itemsRevision` on resume and headers-only reads before
and after pagination allows clients to reuse cached item pages. Each page
currently loads the volume snapshot. Only committed public items are visible.
The API omits pending turns, private model history and QuickJS state.

Set `deferImages: true` on item pages or turn summaries for inline image
references. Within a turn, `deferOutput: {"mcpToolCall":true}` defers
successful plain-text MCP results. Retrieve full items by ID with
`thread/items/read` or omit deferral on a subsequent `thread/items/list`.

## Editing metadata

- `thread/name/set` trims and stores `name`, then emits `thread/name/updated`.
  `thread/list` matches `searchTerm` against this title or the initial preview.
- `thread/metadata/update` accepts a nonempty `gitInfo` patch. Omitted fields
  retain their value, and `null` clears a field. The supported keys are
  `branch`, `sha` and `originUrl`. The native Git URL sanitizer removes embedded
  credentials. Query strings and fragments are rejected. This is descriptive
  metadata only. No Git command runs. An optional `daybreakEnabled` stores
  a client preference without changing runtime access.
- Values are bounded to 2048 bytes without control characters. Metadata edits
  on archived, stale or pending Persistent threads are rejected. Edits consume
  the same immutable revision budget as other durable operations and survive
  rollback. Forks record `forkedFromId` and inherit the name and Git information.
- `thread/archive`, `thread/unarchive` and `thread/revert` emit their corresponding
  v2 notifications on the requesting connection.

Run `WASM=target/codex-mcp.webc python3 test_history.py` alongside
`test_workflows.py` to exercise the native schemas, cursor behavior, metadata
edits, fork and restart with loopback services.
