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
import test_elicitation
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
            if prompt in ("uncertain", "resolve"):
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
        server.in_flight.clear()
        with session(url) as client:
            resolved = begin(client, "resolve")
            assert server.in_flight.wait(10), "MCP did not see the second pending call"
        # The uncertain MCP connections stay stalled while a separate thread advances.
        with session(url) as client:
            pending = begin(client, "resume")
            assert server.checkpoint.wait(10), "No follow-up model request"
            # test.host closes the process by calling terminate(). Force SIGKILL
            # with the WebSocket still open to rule out disconnect cleanup.
            with patch.object(subprocess.Popen, "terminate", subprocess.Popen.kill):
                host.close()
            server.killed.set()
    return cancelled, blocked, resolved, pending


def check_recovered(url, pending, prompt="resume"):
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
    assert user["type"] == "userMessage" and user["content"][0]["text"] == prompt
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


def check_resolved(url, pending):
    tid, turn_id = pending
    with session(url) as client:
        assert not resume(client, tid)
        state = recovery(client, tid)["recovery"]
        assert state["status"] == "blocked"
        call = state["pendingCall"]
        assert call["id"] == call["tool"] == "echo"
        assert call["arguments"] == {"text": "resolve"}
        params = dict(turnId=turn_id, callId="echo", status="completed", text="confirmed write")
        request = {"threadId": tid, **params}
        for patch in [
            {"turnId": "stale"}, {"callId": "stale"}, {"text": ""},
            {"status": "retry"}, {"extra": True},
        ]:
            assert client.rpc("thread/recovery/resolve", {**request, **patch}) == -32000
        assert recovery(client, tid)["recovery"] == state
        assert recovery(client, tid, "resolve", **params) == {}
        assert client.rpc("thread/recovery/resolve", request) == -32000
    check_recovered(url, pending, "resolve")


def check(server, volume):
    server.RequestHandlerClass = Model
    server.effects = []
    server.prompts = []
    server.in_flight = Event()
    server.checkpoint = Event()
    server.killed = Event()
    server.retried = Event()
    try:
        cancelled, blocked, resolved, pending = crash(server, volume)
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
        check_resolved(url, resolved)
        with session(url) as client:
            assert not resume(client, cancelled)
            assert recovery(client, cancelled) == {"recovery": None}
    assert server.effects == ["uncertain", "resolve", "resume"]
    assert server.prompts == ["interrupt", "uncertain", "resolve", "resume", "resume", "resume", "resolve"]
    before, after, resolution = server.samples[-3:]
    assert "Operator-confirmed completed: confirmed write" in json.dumps(resolution["input"][-1]["output"])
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


def check_lost_ack_timeout(server, volume):
    class SlowTool(test.Mock):
        def respond(self, step):
            output = test.call("echo", "write") if step == 1 else test.message("unexpected retry")
            if step == 1:
                output["arguments"] = json.dumps({"text": "write", "timeout_ms": 500})
            self.start()
            self.wfile.write(json.dumps({"id": f"resp_{step}", "output": [output]}).encode())

        def mcp(self, body):
            if body["method"] != "tools/call":
                return super().mcp(body)
            server.effects.append(body["params"]["arguments"])
            server.release.wait(10)

    server.RequestHandlerClass = SlowTool
    server.effects = []
    with test.host(server, volume) as url, session(url) as client:
        tid = start(client, reasoningEffort="persistent")
        try:
            failed = client.turn(tid, "lost acknowledgement")
        finally:
            server.release.set()
        assert "MCP outcome unknown" in failed["error"]["message"]
        state = recovery(client, tid)["recovery"]
        assert state["status"] == "blocked" and state["pendingCall"]["id"] == "echo"
        assert server.effects == [{"text": "write"}]
        assert len(server.samples) == 1


class ApprovalModel(test.Mock):
    def respond(self, step):
        output = test.call("echo", "decline") if step == 1 else test.message("all done")
        self.start()
        self.wfile.write(json.dumps({"id": f"resp_{step}", "output": [output]}).encode())


def check_denied(server, volume):
    server.RequestHandlerClass = ApprovalModel
    with (
        test.host(server, volume, extra_env={"CODEX_MCP_APPROVALS": "1"}) as url,
        session(url) as client,
    ):
        tid, turn = begin(client, "decline")
        test_elicitation.exchange(client, tid, {"text": "decline"}, "decline", turn=turn)
        assert recovery(client, tid) == {"recovery": None}
        assert "No request sent" in json.dumps(server.samples[-1]["input"][-1]["output"])
        assert all(item["method"] != "tools/call" for item in server.mcp_requests)


if __name__ == "__main__":
    with test.fixture() as server, TemporaryDirectory() as volume:
        check_denied(server, volume)
    with test.fixture() as server, TemporaryDirectory() as volume:
        check_lost_ack_timeout(server, volume)
    with test.fixture() as server, TemporaryDirectory() as volume:
        check(server, volume)
    with test.fixture() as server, TemporaryDirectory() as volume:
        check_disconnected_cell(server, volume)
    print(
        "Wasmer recovery, MCP and Code Mode checkpoints, cancellation and blocked calls passed"
    )
