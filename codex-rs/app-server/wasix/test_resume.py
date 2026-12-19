"""Exercise thread persistence across Wasmer processes sharing a mounted volume."""

import json
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID

import test
from websockets.sync.client import connect


class ResumeModel(test.Mock):
    def respond(self, step):
        # No inference for a stale writer. Skip the shared fixture's denied
        # tool and follow-up, going directly to the simulated stream failure.
        super().respond(step if step < 6 else step + 2)


@contextmanager
def session(url, *, notifications=()):
    headers = {"Authorization": "Bearer " + test.TEST_TOKEN}
    with connect(url, additional_headers=headers) as ws:
        client = test.Session(ws, notifications=notifications)
        info = {"clientInfo": {"name": "resume-test", "version": "1"}}
        client.rpc("initialize", info, "InitializeResponse")
        ws.send('{"method":"initialized"}')
        yield client


def start(client, *, expect_ephemeral=False, **params):
    thread = client.rpc("thread/start", params, "ThreadStartResponse")["thread"]
    assert thread["ephemeral"] is expect_ephemeral and thread["turns"] == []
    assert str(UUID(thread["id"])) == thread["id"]
    return thread["id"]


def resume(client, tid, turns, **options):
    params = {"threadId": tid, **options}
    thread = client.rpc("thread/resume", params, "ThreadResumeResponse")["thread"]
    assert thread["id"] == tid and thread["ephemeral"] is False
    assert len(thread["turns"]) == len(turns)
    for saved, (text, completed) in zip(thread["turns"], turns):
        assert saved["id"] == completed["id"] and saved["status"] == "completed"
        user, *items = saved["items"]
        assert user["type"] == "userMessage"
        assert [part["text"] for part in user["content"]] == [text]
        assert items == completed["items"]


def check_ephemeral(server):
    with test.host(server) as url:
        with session(url) as client:
            tid = start(client, expect_ephemeral=True)
        with session(url) as client:
            assert client.rpc("thread/resume", {"threadId": tid}) == -32601
    return tid


def check_ids(url, ephemeral_id):
    with session(url) as client:
        private = start(client, expect_ephemeral=True, ephemeral=True)
    with session(url) as client:
        for tid in (private, ephemeral_id):
            assert client.rpc("thread/resume", {"threadId": tid}) == -32602
        empty = start(client)
    with session(url) as client:
        for tid in ("../" + empty, empty.replace("-", "")):
            assert client.rpc("thread/resume", {"threadId": tid}) == -32602
        for override in ({"path": "/data"}, {"history": []}):
            assert client.rpc("thread/resume", {"threadId": empty, **override}) == -32602
        resume(client, empty, [])
    return empty


def write_turns(server, volume, ephemeral_id):
    with test.host(server, volume) as url, session(url) as client:
        other = check_ids(url, ephemeral_id)
        tid = start(client)
        params = {"threadId": other, "input": [{"type": "text", "text": "wrong thread"}]}
        assert client.rpc("turn/start", params) == -32602
        first = client.turn(tid, "JSON", "success", calls=("call_json",))
        turns = [("JSON", first)]
        # Both processes start at the same revision. Reject the stale writer
        # before sampling or dispatching any tools on outdated context.
        with test.host(server, volume) as peer, session(peer) as stale:
            resume(stale, tid, turns)
            second = client.turn(tid, "SSE", "streamed", calls=("call_a", "call_b"))
            turns.append(("SSE", second))
            params = {"threadId": tid, "input": [{"type": "text", "text": "stale writer"}]}
            assert stale.rpc("turn/start", params) == -32000
            assert len(server.samples) == 5
        failed = client.turn(tid, "failed turn")
        interrupted = client.turn(tid, "interrupted turn", stall=server.stalled)
        server.release.set()
    attempts = {turn["id"] for turn in (first, second, failed, interrupted)}
    assert len(attempts) == 4
    return tid, turns, attempts


def check_history(server):
    # Compare the complete model input, including non-display data, with the
    # last good in-memory history immediately before failure and interruption.
    failed, interrupted, resumed = [s["input"] for s in server.samples[5:8]]
    history = resumed[:-1]
    assert history == failed[:-1] == interrupted[:-1]
    assert [item["content"][0]["text"] for item in history if item.get("role") == "user"] == [
        "JSON", "SSE"
    ]
    assert any(item.get("encrypted_content") == "opaque-reasoning" for item in history)
    assert history[-1]["content"] == test.SAMPLES[4][0]["content"]
    calls = [item for item in history if item["type"] == "function_call"]
    outputs = [item for item in history if item["type"] == "function_call_output"]
    ids = ["call_json", "call_a", "call_b"]
    assert [item["call_id"] for item in calls] == ids
    assert [item["call_id"] for item in outputs] == ids
    for call, output in zip(calls, outputs):
        assert json.loads(call["arguments"])["text"] in json.dumps(output["output"])
    assert sum(req["method"] == "tools/call" for req in server.mcp_requests) == 3


def check_attachments(url, tid):
    identity = {"attachmentType": "document", "identityKey": "file-1"}
    target = dict(identity, threadId=tid)
    with session(url, notifications={"thread/attachment/updated"}) as client:
        created = client.rpc(
            "thread/attachment/add", dict(target, payload={"title": "Example"}),
            "ThreadAttachmentAddResponse",
        )
        assert created["outcome"] == "created"
        item = created["attachment"]

        def changed(peer, operation):
            frame = peer.receive()
            assert frame["method"] == "thread/attachment/updated"
            test.validator("ThreadAttachmentUpdatedNotification").validate(frame["params"])
            assert frame["params"] == dict(target, attachmentId=item["id"], operation=operation)

        changed(client, "created")
        existing = client.rpc(
            "thread/attachment/add", dict(target, payload=None), "ThreadAttachmentAddResponse"
        )
        assert existing == {"outcome": "existing", "attachment": item}
        owners = client.rpc("thread/attachmentOwner/list", identity, "ThreadAttachmentOwnerListResponse")
        assert owners["data"] == [{"threadId": tid, "archived": False}]
    with session(url, notifications={"thread/attachment/updated"}) as client:
        page = client.rpc("thread/attachment/list", {"threadId": tid}, "ThreadAttachmentListResponse")
        assert page == {"data": [item], "nextCursor": None}
        assert client.rpc("thread/attachment/remove", target, "ThreadAttachmentRemoveResponse") == {}
        changed(client, "deleted")
        assert client.rpc("thread/attachment/remove", target, "ThreadAttachmentRemoveResponse") == {}
        page = client.rpc("thread/attachment/list", {"threadId": tid}, "ThreadAttachmentListResponse")
        assert page["data"] == []


def check_records(volume, url, tid):
    secrets = (test.TEST_TOKEN.encode(), b"mcp-test", b"model-test", b"session-test")
    corrupted = False
    for path in Path(volume).rglob("*"):
        if not path.is_file():
            continue
        data = path.read_bytes()
        assert all(secret not in data for secret in secrets), path
        if b"opaque-reasoning" in data:
            # A single-byte change preserves both JSON syntax and file size.
            path.write_bytes(data.replace(b"opaque-reasoning", b"opaque-reasoninX", 1))
            corrupted = True
    assert corrupted
    with session(url) as client:
        assert client.rpc("thread/resume", {"threadId": tid}) == -32602


def main():
    with TemporaryDirectory() as volume, test.fixture() as server:
        server.RequestHandlerClass = ResumeModel
        ephemeral_id = check_ephemeral(server)
        tid, turns, attempts = write_turns(server, volume, ephemeral_id)
        with test.host(server, volume) as url:
            with session(url) as client:
                resume(client, tid, turns)
            with session(url) as client:
                # Excluding UI turns must still restore the full model context.
                resume(client, tid, [], excludeTurns=True)
                final = client.turn(tid, "continue", "after interrupt")
                assert final["id"] not in attempts
                turns.append(("continue", final))
                check_history(server)
            with session(url) as client:
                resume(client, tid, turns)
            check_attachments(url, tid)
            check_records(volume, url, tid)
    print("Wasmer thread resume, interruption, isolation and stale write checks passed")


if __name__ == "__main__":
    main()
