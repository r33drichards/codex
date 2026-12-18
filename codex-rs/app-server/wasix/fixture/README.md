# Stateless provider for Wasmer persistence tests

This fixture answers from the history in each request. A successful recall
after a restart shows that the WASIX server restored the conversation.
The fixture keeps no state, logs no inputs and makes no outbound calls.
Use synthetic data only. Never send it real provider keys or private prompts.

- `GET /health` returns `ok`.
- `POST /mcp` accepts `initialize`, `notifications/initialized` and
  `tools/list`. The tool list is empty.
- `POST /responses` accepts model `fixture` and one text part per message.
  `Remember <nonce>` returns `Stored <nonce>` for 32 lowercase hexadecimal
  characters. With that exchange in history, `Recall the value` returns the
  nonce. The fixed test pair `durable-first` and `durable-second` returns
  `durable-first-ok` and `durable-history-ok`.

Scheduled recall accepts up to 64 consecutive [heartbeats](../HEARTBEATS.md)
after the nonce exchange. Each must use the same thread UUID, a UTC timestamp
in whole seconds, exactly `Recall the value` as instructions and a final
newline. All prior answers must match. Invalid histories return HTTP 422.
The JSON body limit is 64 KiB.

## Build and test locally

First [build the server and install test dependencies](../README.md#build-and-verify).
From `codex-rs/app-server/wasix`, follow the
[workflow](../../../../.github/workflows/wasmer-edge.yml) to package the fixture.

```sh
cargo wasix build --release --locked -p durable-fixture
mkdir -p fixture/target/wasm32-wasmer-wasi/release
cp target/wasm32-wasmer-wasi/release/durable-fixture.wasm fixture/target/wasm32-wasmer-wasi/release/
(cd fixture && wasmer package build -o target/durable-fixture.webc)
WASM=target/codex-mcp.webc python3 test_fixture.py
```

[The test](../test_fixture.py) restarts both WebCs over loopback and verifies
scheduled and ordinary recall on separate threads. For repeat builds, use
a fresh WebC filename and point `FIXTURE_WASM` at that file.

## Update the existing fixture

The workflow tests the fixture locally. Release it separately from the
same directory after verifying [fixture/app.yaml](app.yaml) targets
`r33drichards/codex-store-fx-f8330fbf7c` with ID `da_KgYIZt9UDQly`.

```sh
wasmer deploy --path "$PWD/fixture/app.yaml"
```

**Never deploy this volume-free manifest to the durable app.** Removing
its `threads` mount can delete stored history. Keep credentials out of Git.

## Verify live scheduled recall

Use the `wasmer-edge` deployment environment with `id-token: write`.
From the repository root, set `VERSION_ID` to the active release (`dav_…`).
The test needs a fresh GitHub Actions JWT with the [synthetic app's audience
and subject](../DURABILITY.md#automated-persistence-test). Pass it privately
via `CODEX_JWT` and refresh it before retrying cleanup if needed. Use Python
with `websockets==16.0`. Keep the receipt path until cleanup is confirmed.

```sh
receipt="$(mktemp -d /tmp/wasix-scheduled.XXXXXXXX)/receipt.json"
python3 .github/scripts/wasix_scheduled.py --receipt "$receipt"
```

The [smoke test](../../../../.github/scripts/wasix_scheduled.py) seeds a durable
thread, closes the scheduling socket, checks two real Edge job invocations
and removes its schedule. The thread remains on the volume. If cleanup is
interrupted, retry with the same receipt.

```sh
python3 .github/scripts/wasix_scheduled.py --receipt "$receipt" --cleanup
```
