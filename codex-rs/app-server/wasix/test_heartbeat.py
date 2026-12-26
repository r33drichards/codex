"""Verify scheduled Codex turns across Wasmer instances with a shared volume."""

import json
import secrets
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from http.client import HTTPConnection
from tempfile import TemporaryDirectory, TemporaryFile
from threading import Barrier
from unittest.mock import patch
from urllib.parse import urlsplit

import test
from test_resume import session, start
from websockets.exceptions import InvalidStatus
from websockets.sync.client import connect

TOKEN = secrets.token_hex(32)
HEARTBEAT_BODY = TOKEN.encode("ascii")
INSTRUCTIONS = "Check the previous tool result.\nReport any changes."


def tick(url, body=HEARTBEAT_BODY, *, bearer=None):
    headers = {} if bearer is None else {"Authorization": "Bearer " + bearer}
    connection = HTTPConnection("127.0.0.1", urlsplit(url).port, timeout=30)
    try:
        connection.request("POST", "/internal/heartbeat", body=body, headers=headers)
        response = connection.getresponse()
        body = response.read()
        for private in (TOKEN, test.TEST_TOKEN, INSTRUCTIONS, "opaque-reasoning"):
            assert private.encode() not in body
        return response.status
    finally:
        connection.close()


def heartbeat(client, action, tid, **fields):
    request_id = client.send("heartbeat/" + action, {"threadId": tid, **fields})
    reply = client.receive()
    assert reply.get("id") == request_id and "result" in reply, reply
    return reply["result"]["heartbeat"]


def configure(server, volume):
    with test.host(server, volume) as url, session(url) as client:
        other = start(client)
        assert client.rpc("heartbeat/get", {"threadId": other}) == -32601
        assert tick(url) == 404
    with test.host(server, volume, heartbeat_token=TOKEN) as url:
        try:
            with connect(url, additional_headers={"Authorization": "Bearer " + TOKEN}):
                raise AssertionError("Heartbeat token authorized a WebSocket")
        except InvalidStatus as exc:
            assert exc.response.status_code == 401
        with session(url) as client:
            private = start(client, expect_ephemeral=True, ephemeral=True)
            params = {"threadId": private, "instructions": INSTRUCTIONS, "rrule": "FREQ=DAILY"}
            assert client.rpc("heartbeat/set", params) == -32602
        with session(url) as client:
            tid = start(client)
            first = client.turn(tid, "Initial request", "success", calls=("call_json",))
            # A daily rule anchored to this minute remains due across minute boundaries.
            fields = {
                "instructions": INSTRUCTIONS,
                "rrule": "FREQ=DAILY",
                "startAt": int(time.time()) // 60 * 60,
            }
            for invalid in (
                {"threadId": other},
                {"rrule": "FREQ=SECONDLY"},
                {"startAt": fields["startAt"] + 1},
                {"instructions": " "},
                {"instructions": "x" * 4000},
                {"lastRun": None},
            ):
                params = {"threadId": tid, **fields, **invalid}
                assert client.rpc("heartbeat/set", params) == -32602
            assert heartbeat(client, "get", tid) is None
            heartbeat(client, "set", tid, **dict(fields, startAt=fields["startAt"] + 86400))
            assert tick(url) == 200
            paused = heartbeat(client, "set", tid, **fields, enabled=False)
            assert paused["enabled"] is False
            assert tick(url) == 200
            assert tick(url, b"", bearer=TOKEN) == 200
            saved = heartbeat(client, "set", tid, **fields, enabled=True)
            assert saved["enabled"] is True and saved.get("lastRun") is None
            assert all(saved[key] == value for key, value in fields.items())
            assert tick(url, b"") == 401
            # A signed JWT exceeds the 128-byte job body limit.
            assert tick(url, test.TEST_TOKEN.encode("ascii")) == 413
            assert tick(url, b"", bearer=test.TEST_TOKEN) == 401
            # A supplied Authorization header takes precedence over the correct job body.
            assert tick(url, bearer=test.TEST_TOKEN) == 401
            assert tick(url, b"x" * 128) == 401
            assert tick(url, b"x" * 129) == 413
            assert len(server.samples) == 2
    return tid, first, saved


def race(server, volume):
    # Neither process has an open WebSocket. Both see the same due schedule.
    barrier = Barrier(2, timeout=10)

    def run(url):
        barrier.wait()
        return tick(url)

    with TemporaryFile() as trace:
        options = {"heartbeat_token": TOKEN, "hook_trace": trace}
        with test.host(server, volume, **options) as a, test.host(server, volume, **options) as b:
            with ThreadPoolExecutor(max_workers=2) as pool:
                assert list(pool.map(run, (a, b))) == [200, 200]
            hooks = test.hook_checker(trace)(
                "SessionStart", "UserPromptSubmit", "PreToolUse", "PostToolUse",
                "PreToolUse", "PostToolUse", "Stop", "AfterAgent", "SessionEnd",
            )
            test.check_trace_privacy(hooks, server)
            assert TOKEN.encode() not in hooks
    assert len(server.samples) == 5
    calls = [
        r["params"]["arguments"]["text"]
        for r in server.mcp_requests if r["method"] == "tools/call"
    ]
    assert calls == ["from model", "first echo", "second echo"]


def verify(server, volume, tid, first, saved):
    history = server.samples[2]["input"]
    assert history[:-2] == server.samples[1]["input"]
    assert history[-2]["content"][0]["text"] == "success"
    assert history[-1]["role"] == "user"
    text = history[-1]["content"][0]["text"]
    prefix = f"<heartbeat>\n  <automation_id>{tid}</automation_id>\n  <current_time_iso>"
    suffix = (
        f"</current_time_iso>\n  <instructions>\n{INSTRUCTIONS}\n  </instructions>\n</heartbeat>\n"
    )
    assert text.startswith(prefix) and text.endswith(suffix)
    assert datetime.fromisoformat(text[len(prefix):-len(suffix)]).utcoffset().total_seconds() == 0
    assert "user.heartbeat" not in json.dumps(server.samples)

    with test.host(server, volume, heartbeat_token=TOKEN) as url:
        assert tick(url) == 200  # Replaying a tick after restart must be harmless.
        with session(url) as client:
            result = client.rpc("thread/resume", {"threadId": tid}, "ThreadResumeResponse")
            thread = result["thread"]
            original, scheduled = thread["turns"]
            assert original["id"] == first["id"] and original["items"][1:] == first["items"]
            assert scheduled["items"][0]["content"][0]["text"] == text
            assert scheduled["items"][-1]["text"] == "streamed"
            assert scheduled["status"] == "completed"
            run = heartbeat(client, "get", tid)["lastRun"]
            assert run["status"] == "completed" and run["turnId"] == scheduled["id"]
            assert run["dueAt"] == saved["startAt"]
            assert heartbeat(client, "delete", tid) is None
    with test.host(server, volume, heartbeat_token=TOKEN) as url, session(url) as client:
        client.rpc("thread/resume", {"threadId": tid}, "ThreadResumeResponse")
        assert heartbeat(client, "get", tid) is None
        assert tick(url) == 200
    assert len(server.samples) == 5


def check_failure(server, volume):
    # Block the provider's deliberate stream failure while another client
    # tries to replace or delete the claimed schedule.
    respond = test.Mock.respond

    def delay(handler, step):
        assert step == 8
        server.stalled.set()
        assert server.release.wait(20)
        respond(handler, step)

    with test.host(server, volume, heartbeat_token=TOKEN) as url, session(url) as client:
        tid = start(client)
        first = client.turn(tid, "Prepare a failing follow-up", "recovered")
        fields = {"instructions": INSTRUCTIONS, "rrule": "FREQ=DAILY"}
        heartbeat(client, "set", tid, **fields)
        with patch.object(test.Mock, "respond", delay), ThreadPoolExecutor(1) as pool:
            pending = pool.submit(tick, url)
            try:
                assert server.stalled.wait(10)
                assert heartbeat(client, "get", tid)["lastRun"]["status"] == "running"
                params = {"threadId": tid, **fields, "enabled": False}
                assert client.rpc("heartbeat/set", params) == -32602
                assert client.rpc("heartbeat/delete", {"threadId": tid}) == -32602
                manual = {"threadId": tid, "input": [{"type": "text", "text": "conflict"}]}
                assert client.rpc("turn/start", manual) == -32000
            finally:
                server.release.set()
            assert pending.result() == 500
    with test.host(server, volume, heartbeat_token=TOKEN) as url, session(url) as client:
        assert tick(url) == 200
        result = client.rpc("thread/resume", {"threadId": tid}, "ThreadResumeResponse")
        assert [turn["id"] for turn in result["thread"]["turns"]] == [first["id"]]
        assert heartbeat(client, "get", tid)["lastRun"]["status"] == "failed"
        assert len(server.samples) == 8


def check_busy(server, volume):
    respond = test.Mock.respond

    def delay(handler, step):
        if step == 1:
            server.stalled.set()
            assert server.release.wait(25)
        respond(handler, 8 if step == 2 else 2)

    with (
        test.host(server, volume, heartbeat_token=TOKEN) as url,
        session(url) as owner,
        session(url) as observer,
        session(url) as other,
        patch.object(test.Mock, "respond", delay),
        ThreadPoolExecutor(1) as pool,
    ):
        tid = start(owner)
        observer.rpc("thread/resume", {"threadId": tid}, "ThreadResumeResponse")
        failing = start(other)
        now = int(time.time()) // 60 * 60
        fields = {"instructions": INSTRUCTIONS, "rrule": "FREQ=DAILY"}
        # Advance the daily anchor to simulate successive due occurrences.
        heartbeat(observer, "set", tid, **fields, startAt=now - 120)
        active = pool.submit(owner.turn, tid, "Stay busy", "success")
        try:
            assert server.stalled.wait(10)
            assert tick(url) == 200
            run = heartbeat(observer, "get", tid)["lastRun"]
            assert run["status"] == "deferred" and run["reason"] == "pending-recovery"
            assert len(server.samples) == 1

            heartbeat(observer, "set", tid, **fields, startAt=now - 60)
            heartbeat(other, "set", failing, **fields, startAt=now)
            assert tick(url) == 500
            run = heartbeat(observer, "get", tid)["lastRun"]
            assert run["status"] == "deferred" and run["dueAt"] == now - 60
            failure = heartbeat(other, "get", failing)["lastRun"]
            assert failure["status"] == "failed" and failure["reason"] == "invoke-error"
        finally:
            server.release.set()
        active.result()
        heartbeat(observer, "set", tid, **fields, startAt=now)
        assert tick(url) == 200
        run = heartbeat(observer, "get", tid)["lastRun"]
        assert run["status"] == "completed" and "reason" not in run
        assert len(server.samples) == 3


def main():
    with TemporaryDirectory() as volume, test.fixture() as server:
        check_busy(server, volume)
    with TemporaryDirectory() as volume, test.fixture() as server:
        tid, first, saved = configure(server, volume)
        race(server, volume)
        verify(server, volume, tid, first, saved)
        check_failure(server, volume)
    print("Wasmer heartbeat scheduling, authentication, concurrent claims and restart checks passed")


if __name__ == "__main__":
    main()
