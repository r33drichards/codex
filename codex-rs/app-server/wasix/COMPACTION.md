# Compact a WASIX thread

Compaction replaces the context sent to the model with recent user text and
a handoff summary. The server sends the current context to the configured
model using the [native compaction prompt](../../prompts/templates/compact/prompt.md).
This consumes an additional model request. The summary request offers no
tools and runs through the same authentication and response handling as an
ordinary turn.

## Request compaction

After [opening a thread](README.md#client-flow) and completing a turn,
send one request on the same socket.

```json
{"id":6,"method":"thread/compact/start","params":{"threadId":"THREAD_ID"}}
```

An accepted request returns an empty result followed by `turn/started` and
`item/started` with a `contextCompaction` item. Wait for `item/completed`
and `turn/completed` before continuing. Use `turn/interrupt` with the
reported thread and turn IDs to cancel a pending summary. A failed or
interrupted compaction leaves the old context intact. A stale writer must
reconnect and resume the thread.

## Automatic compaction

Set `CODEX_AUTO_COMPACT_BYTES` to a serialized model-history threshold.
The default is 1048576 bytes (1 MiB). Set it to `0` to disable automatic
compaction. Positive values must be below 4 MiB. Choose a smaller threshold
for models with short context windows. Byte counts only approximate token
usage.

Before an interactive turn, event wakeup or scheduled heartbeat, the server
checks the committed history against the threshold. A successful automatic
compaction commits independently before the new input is added. Its marker
appears on durable resume. If summarization fails, the pending turn fails
before running tools. The summary request still needs to fit the provider's
context window.

Mid-turn, before every sample, the server also compacts when serialized
history plus completed steps reaches 3 MiB, below the 4 MiB request guard:
the combined items are summarized into a checkpoint replacement and the
same turn continues, preserving event receipts and the public transcript.
A long tool-using turn therefore compacts and resumes instead of
dead-lettering context-full, matching stock pre-sampling and mid-turn
compaction. If summarization fails while the prompt is still sendable, the
turn continues and retries at the next sample boundary.

When a large model response pushes history past the 4 MiB request limit,
the server fits the newest complete turns and flags the omission to the
summarizer. It keeps tool calls and results together and never cuts media
data. If even the latest turn is too large, the summarizer receives only
bounded recent user text and the omission notice. The summary may therefore
miss details that are still visible in the original transcript.

## History and storage

- The replacement keeps up to 80,000 UTF-8 bytes of recent user text in
  order and a summary of up to 64 KiB. Media, previous summaries, model
  output, MCP calls and heartbeat inputs can inform the new summary. Their
  original contents leave the active context.
- `thread/resume` still returns prior public turns and compaction markers.
  Summary text stays in private model history. The authenticated client
  can still ask the model about that history.
- On a [durable volume](DURABILITY.md), a checkpoint uses the same
  stale-writer protection and atomic publication as other revisions. Old
  records stay on disk. Compaction uses one of the 1,024 revision slots
  and counts toward the 256 MiB storage limit. Volume records still contain
  sensitive conversation data. Older builds cannot resume a thread with
  a checkpoint.

## Local verification

Run the [build steps](README.md#build-and-verify) and then exercise the
packaged server with simulated JSON and streaming model responses.

```sh
WASM=target/codex-mcp.webc python3 test_compact.py
```
