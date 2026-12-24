# Organize durable WASIX conversations

Use a [durable volume](DURABILITY.md) and connect to the app server. Set
`capabilities.experimentalApi` to `true` at initialization for projects and
saved side chats. Section RPCs are available on the stable protocol.

## Projects

1. Call `project/create` with `{"name":"Work","roots":[{"path":"/work"}],"idempotencyKey":"work-1"}`.
   Pass an empty roots array for a project without a workspace. Paths are
   absolute guest paths used as metadata. They do not grant filesystem access.
   Optional `metadata` is a string-to-string map.
2. Use the returned `project.id` as `projectId` on `thread/start` or
   `thread/metadata/update`. Send an empty string to clear an assignment on
   update. Forks inherit the assignment. Ephemeral threads keep it in memory.
3. Use `thread/list` with `projectId` set to a project ID for members, null
   for unassigned threads or omitted for all projects.

`project/import` accepts the same fields as create plus a `threads` array of
distinct stored thread IDs. It validates all members before publishing the
project and assignments in one revision. Repeat an import or create with
the same key to read the existing project without replaying the assignment.
Keys remain reserved when a project is deleted.

Use `project/read`, `project/update` and `project/delete` with `projectId`.
Updates replace supplied name, roots and metadata fields. Deleting a project
leaves its threads unassigned. Reorder with `project/move` and an optional
`beforeProjectId` (append by default). `project/list` supports `cursor`,
`limit`, `sortKey` (`position` or `recencyAt`) and `sortDirection` (`asc` or
`desc` with an explicit key). Recency comes from non-archived member threads.
Empty projects sort last by recency.

## Sections

`threadSection/list` includes the built-in Pinned section and custom sections
in creation order. Call `threadSection/create` with a name and optional
`appearance` containing `icon` and `color`. Use `threadSection/update` with
`sectionId` and `name`. Omit appearance to keep it or use null to clear it.
`threadSection/delete` removes the section and clears its placements.
Pinned cannot be renamed or deleted.

Move a durable thread with `thread/section/move` and `{"threadId":"…","sectionId":"…","beforeThreadId":"…"}`.
Omit the anchor to append or send `sectionId: null` without an anchor to
remove the placement. Use `thread/list` with `sectionId` and
`"sortKey":"section_position"` for the stored order. A null section filter
returns unsectioned threads. Project and section filters can be combined.

## Saved side chats

Use `thread/fork` on a paginated parent with `attachToSource: true` and
`"threadSource":"tui_side_chat"`. These durable forks are hidden from the
default list. Pass `attachedToThreadId` for a particular parent or
`includeAttachedThreads: true` for all threads.

Deleting the parent preserves side chats by default. Their `attachedToThreadId`
becomes null, and `forkedFromId` retains the original parent. To delete
specific saved chats too, unsubscribe them first and send their IDs as
`savedSideChatIds` on the parent's `thread/delete`. The server validates
every selected thread before deleting any, rejecting ordinary forks and
unrelated threads.

## Persistence and events

The server stores ordered projects, sections and imports in immutable
`catalog-v1` revisions under the durable thread root. Each catalog revision
is limited to 2 MiB. Concurrent writers compete for one revision. Refresh
state before retrying a rejected edit. As with thread history, older catalog
revisions consume volume space. Multi-thread deletion uses per-thread
renames and can be interrupted between threads.

The issuing connection receives `project/changed`, `thread/project/updated`
and `thread/section/changed` notices. Other connections can refresh using
list and read. Run `python3 test_organization.py` with the [packaged test
environment](README.md#build-and-verify) to check restart behavior.
