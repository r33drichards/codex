"""Kill a WASIX process mid-turn and verify autonomous, side-effect-safe recovery."""

import json
import re
import subprocess
import time
from contextlib import ExitStack
from tempfile import TemporaryDirectory
from threading import Event
from unittest.mock import patch

import test
import test_code_mode
from test_resume import session, start


class Model(test.Mock):
    def log_message(self, *_):
        pass

    def respond(self, step):
        server = self.server
        items = server.samples[-1]["input"]
        prompt = next(i["content"][0]["text"] for i in items if i.get("role") == "user")
        server.prompts.append(prompt)
        if prompt == "interrupt":
            server.stalled.set()
            server.release.wait(30)
            return
        if items[-1]["type"] == "function_call_output":
            if not server.checkpoint.is_set():
                # An MCP result reached the model. Do not acknowledge this request.
                server.checkpoint.set()
                server.killed.wait(30)
                return
            server.retried.set()
            output = test.message("recovered")
        else:
            output = test.call("echo", prompt)
        self.start()
        self.wfile.write(
            json.dumps({"id": f"resp_{step}", "output": [output]}).encode()
        )

    def mcp(self, body):
        if body["method"] == "tools/call":
            prompt = body["params"]["arguments"]["text"]
            self.server.effects.append(prompt)
            if prompt == "uncertain":
                # Simulate a write that took effect but whose acknowledgement was lost.
                self.server.in_flight.set()
                self.server.killed.wait(30)
                return
        super().mcp(body)


def begin(client, prompt):
    tid = start(client, reasoningEffort="persistent")
    params = {"threadId": tid, "input": [{"type": "text", "text": prompt}]}
    turn = client.rpc("turn/start", params, "TurnStartResponse")["turn"]
    notice = client.receive()
    assert notice["method"] == "turn/started"
    assert notice["params"]["turn"]["id"] == turn["id"]
    return tid, turn["id"]


def recovery(client, tid, action="get", **fields):
    request = client.send("thread/recovery/" + action, {"threadId": tid, **fields})
    reply = client.receive()
    assert reply.get("id") == request and "result" in reply
    return reply["result"]


def resume(client, tid):
    opened = client.rpc("thread/resume", {"threadId": tid}, "ThreadResumeResponse")
    assert opened["reasoningEffort"] == "persistent"
    return opened["thread"]["turns"]


def interrupt(server, url):
    with session(url) as client:
        tid = start(client, reasoningEffort="persistent")
        try:
            client.turn(tid, "interrupt", stall=server.stalled)
        finally:
            server.release.set()
        assert recovery(client, tid) == {"recovery": None}
        return tid


def crash(server, volume):
    with ExitStack() as host:
        url = host.enter_context(test.host(server, volume))
        cancelled = interrupt(server, url)
        with session(url) as client:
            blocked = begin(client, "uncertain")
            assert server.in_flight.wait(10), "MCP did not see the pending call"
        # The uncertain MCP connection stays stalled while a separate thread advances.
        with session(url) as client:
            pending = begin(client, "resume")
            assert server.checkpoint.wait(10), "No follow-up model request"
            # test.host closes the process by calling terminate(). Force SIGKILL
            # with the WebSocket still open to rule out disconnect cleanup.
            with patch.object(subprocess.Popen, "terminate", subprocess.Popen.kill):
                host.close()
            server.killed.set()
    return cancelled, blocked, pending


def check_recovered(url, pending):
    tid, turn_id = pending
    deadline = time.monotonic() + 10
    while True:
        # Resume a fresh snapshot on each attempt. The model response and the
        # durable commit are separate operations.
        with session(url) as client:
            turns = resume(client, tid)
            if turns and recovery(client, tid) == {"recovery": None}:
                break
        assert time.monotonic() < deadline, "Recovery did not commit"
        time.sleep(0.1)
    (completed,) = turns
    assert completed["id"] == turn_id and completed["status"] == "completed"
    user, tool, message = completed["items"]
    assert user["type"] == "userMessage" and user["content"][0]["text"] == "resume"
    assert tool["type"] == "mcpToolCall" and tool["id"] == "echo"
    assert tool["tool"] == "echo" and tool["status"] == "completed"
    assert message["type"] == "agentMessage" and message["text"] == "recovered"


def check_blocked(url, blocked):
    tid, turn_id = blocked
    with session(url) as client:
        assert not resume(client, tid)
        pending = recovery(client, tid)["recovery"]
        assert pending["turnId"] == turn_id and pending["status"] == "blocked"
        assert isinstance(pending["attempts"], int)
        params = {"threadId": tid, "input": [{"type": "text", "text": "new work"}]}
        assert client.rpc("turn/start", {**params, "effort": "low"}) == -32000
        assert client.rpc("thread/compact/start", {"threadId": tid}) == -32000
        wrong = {"threadId": tid, "turnId": "another-turn"}
        assert client.rpc("thread/recovery/cancel", wrong) == -32000
        assert recovery(client, tid)["recovery"] == pending
        assert recovery(client, tid, "cancel", turnId=turn_id) == {}
        assert recovery(client, tid) == {"recovery": None}
    with session(url) as client:
        assert not resume(client, tid)
        assert recovery(client, tid) == {"recovery": None}


def check(server, volume):
    server.RequestHandlerClass = Model
    server.effects = []
    server.prompts = []
    server.in_flight = Event()
    server.checkpoint = Event()
    server.killed = Event()
    server.retried = Event()
    try:
        cancelled, blocked, pending = crash(server, volume)
    finally:
        server.killed.set()
    # Explicitly selecting the same defaults must preserve the checkpoint.
    defaults = {"CODEX_SUBAGENTS": "1", "CODEX_PERSISTENT_SUBAGENTS": "1"}
    with (
        test.host(server, volume, extra_env=defaults) as url,
        test.host(server, volume, extra_env=defaults) as peer,
    ):
        # Two workers share the crashed process's volume. Exactly one may
        # reclaim the turn, without a client or authenticated heartbeat.
        assert server.retried.wait(45), "Missing automatic recovery after lease expiry"
        check_recovered(peer, pending)
        check_blocked(url, blocked)
        with session(url) as client:
            assert not resume(client, cancelled)
            assert recovery(client, cancelled) == {"recovery": None}
    assert server.effects == ["uncertain", "resume"]
    assert server.prompts == ["interrupt", "uncertain", "resume", "resume", "resume"]
    before, after = server.samples[-2:]
    assert before["input"] == after["input"]
    assert after["input"][-1]["call_id"] == "echo"
    assert after["reasoning"]["effort"] == "disabled"
    # Restarting must not grant a fresh budget before the refresh interval.
    deadline = re.compile(r"The task deadline is (.+? UTC)\.")
    original = deadline.search(before["instructions"])
    assert original and original[0] in after["instructions"]


def check_disconnected_cell(server, volume):
    class Cells(test_code_mode.CodeModel):
        def respond(self, step):
            if step == 2:
                server.stalled.set()
                server.release.wait(30)
                return
            super().respond(step)

    server.RequestHandlerClass = Cells
    server.actions = iter(['store("fixture", 42); text("stored")', test_code_mode.READ])
    with test.host(server, volume) as url:
        try:
            with session(url) as client:
                tid, turn_id = begin(client, "disconnect after exec")
                assert server.stalled.wait(10), "missing exec result"
            # No process restart. The server notices the lost socket and
            # releases its lease immediately, well before expiry.
            deadline = time.monotonic() + 12
            while True:
                with session(url) as client:
                    turns = resume(client, tid)
                    if turns and recovery(client, tid) == {"recovery": None}:
                        break
                assert time.monotonic() < deadline, "no recovery after disconnect"
                time.sleep(0.25)
        finally:
            server.release.set()
        (completed,) = turns
        assert completed["id"] == turn_id
        first, lost, resumed, final = server.samples
        assert first["input"] == lost["input"][:-2]
        assert lost["input"] == resumed["input"]
        assert final["input"][-1]["output"].partition("Output:\n")[2].strip() == "42"
        assert [i["type"] for i in completed["items"]] == [
            "userMessage",
            "dynamicToolCall",
            "dynamicToolCall",
            "agentMessage",
        ]
        with session(url) as client:
            resume(client, tid)
            _, replies = test_code_mode.turn(
                server, client, tid, "verify", test_code_mode.READ
            )
            assert replies == [(test_code_mode.COMPLETE, "42")]


if __name__ == "__main__":
    with test.fixture() as server, TemporaryDirectory() as volume:
        check(server, volume)
    with test.fixture() as server, TemporaryDirectory() as volume:
        check_disconnected_cell(server, volume)
    print(
        "Wasmer recovery, MCP and Code Mode checkpoints, cancellation and blocked calls passed"
    )
