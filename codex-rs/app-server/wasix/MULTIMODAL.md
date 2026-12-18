# Multimodal turns on WASIX

After [initializing the socket and starting a thread](README.md#client-flow),
send `turn/start` with an ordered array of native v2 user inputs. A turn can
contain just media. Choose a provider and model that support the supplied
modalities and reference types.

```json
{
  "id": 8,
  "method": "turn/start",
  "params": {
    "threadId": "THREAD_ID",
    "input": [
      {"type": "text", "text": "Describe this diagram and compare it to the narration."},
      {"type": "image", "url": "https://media.example.org/diagram.png", "detail": "high"},
      {"type": "audio", "fileId": "file-narration"}
    ]
  }
}
```

| Type | References accepted |
| --- | --- |
| `image` | `url` with a public HTTPS image or an inline Base64 PNG, JPEG or WebP. Alternatively use an existing provider `fileId`. |
| `audio` | `url` with an inline Base64 WAV or MP3, or an existing provider `fileId`. |

- Supply exactly one reference per media item. Use the standard Base64
  data URL syntax, for example `data:image/png;base64,<encoded bytes>`.
  The server checks the MIME type, Base64 encoding, size and file signature.
  The model provider performs full decoding. File IDs refer to existing
  uploads accessible to that provider account.
- Image detail accepts `auto`, `low`, `high` and `original`. The native
  default is `high`. For HTTPS images use a DNS hostname on port 443
  without credentials or a fragment. The provider fetches remote media.
  WASIX never downloads these URLs or opens local image or audio paths.
- Limit each turn to eight media items, 2 MiB of decoded inline data in
  total and 128 input parts. Text and expanded skill or plugin instructions
  share a 256 KiB budget. Model context and storage limits still apply.
- The text passed to prompt hooks excludes media. Durable threads retain
  the original references, including URLs, file IDs and inline data, in
  both model context and public history. Treat the volume as sensitive.
  Use an ephemeral thread to avoid storing media and keep secrets out of
  image URLs.

Run `WASM=target/codex-mcp.webc python3 test_multimodal.py` to verify the
packaged server against the local model and MCP fixtures.
