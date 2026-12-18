"""Exercise reasoning selection and renewable Persistent deadlines in a packaged server."""

import json
import re
import time
from datetime import datetime
from tempfile import TemporaryDirectory

import test
from test_heartbeat import TOKEN, heartbeat, tick
from test_resume import session

BUDGET = {
    "CODEX_PERSISTENT_BUDGET_SECONDS": "10",
    "CODEX_PERSISTENT_REFRESH_SECONDS": "2",
    "CODEX_REASONING_EFFORT": "medium",
}


class Model(test.Mock):
    def respond(self, step):
        if self.server.fail:
            self.send_error(400)
            return
        if self.server.use_tool:
            self.server.use_tool = False
            output = test.call("echo", "wait for renewal")
        else:
            output = test.message("done")
        self.start()
        self.wfile.write(
            json.dumps({"id": f"resp_{step}", "output": [output]}).encode()
        )

    def mcp(self, body):
        # A real tool boundary must renew the deadline on the next inference.
        if body["method"] == "tools/call":
            time.sleep(2.1)
        super().mcp(body)


def persistent(sample):
    assert sample["reasoning"]["effort"] == "disabled"
    instructions = sample["instructions"]
    assert instructions.count("<persistent_mode>") == 1
    assert "<persistent_mode>" not in json.dumps(sample["input"])
    clock = re.search(r"<current_time_reminder>It is (.+? UTC)\.", instructions)
    deadline = re.search(r"The task deadline is (.+? UTC)\.", instructions)
    assert clock and deadline
    fmt = "%Y-%m-%d %H:%M:%S UTC"
    now, end = (datetime.strptime(m[1], fmt) for m in (clock, deadline))
    # An initial model request can cross one UTC second after turn start.
    # At two seconds, renewal must move the anchor to the current clock.
    assert (end - now).total_seconds() in (9, 10)
    return end


def ordinary(sample, expected):
    assert sample["reasoning"]["effort"] == expected
    for marker in (
        "<persistent_mode>",
        "<current_time_reminder>",
        "The task deadline is",
    ):
        assert marker not in json.dumps(sample)


def override(client, tid, effort, expected):
    params = {
        "threadId": tid,
        "input": [{"type": "text", "text": "override"}],
        "effort": effort,
    }
    turn = client.rpc("turn/start", params, "TurnStartResponse")["turn"]
    while True:
        notice = client.receive()
        method, params = notice["method"], notice["params"]
        test.validator(test.NOTIFICATIONS[method]).validate(params)
        assert params["threadId"] == tid
        if method == "turn/completed":
            assert (
                params["turn"]["id"] == turn["id"]
                and params["turn"]["status"] == expected
            )
            return


def check(server, volume):
    server.RequestHandlerClass = Model
    server.fail = server.use_tool = False
    with test.host(server, volume, extra_env=BUDGET) as url:
        with session(url) as client:
            for effort in ("disabled", "unknown", 42, {"effort": "high"}):
                assert client.rpc("thread/start", {"reasoningEffort": effort}) == -32602
            conflicting = {
                "config": {"model_reasoning_effort": "high"},
                "reasoningEffort": "persistent",
            }
            assert client.rpc("thread/start", conflicting) == -32602
            opened = client.rpc("thread/start", {}, "ThreadStartResponse")
            assert opened["reasoningEffort"] == "medium"
            tid = opened["thread"]["id"]
            for effort in ("disabled", "", True, ["persistent"]):
                params = {
                    "threadId": tid,
                    "input": [{"type": "text", "text": "invalid"}],
                }
                assert client.rpc("turn/start", {**params, "effort": effort}) == -32602
            assert not server.samples
            client.turn(tid, "default", "done")
            ordinary(server.samples[-1], "medium")
            override(client, tid, "persistent", "completed")
            persistent(server.samples[-1])
            client.turn(tid, "same session", "done")
            persistent(server.samples[-1])

        with session(url) as client:
            direct = {"reasoningEffort": "persistent", "ephemeral": True}
            opened = client.rpc("thread/start", direct, "ThreadStartResponse")
            assert opened["reasoningEffort"] == "persistent"
            client.turn(opened["thread"]["id"], "one-off", "done")
            persistent(server.samples[-1])

        with session(url) as client:
            params = {"config": {"model_reasoning_effort": "persistent"}}
            opened = client.rpc("thread/start", params, "ThreadStartResponse")
            assert opened["reasoningEffort"] == "persistent"
            tid = opened["thread"]["id"]

    # A thread keeps its choice even if restarted before its first turn.
    options = {"extra_env": BUDGET, "heartbeat_token": TOKEN}
    with test.host(server, volume, **options) as url, session(url) as client:
        params = {"threadId": tid}
        opened = client.rpc("thread/resume", params, "ThreadResumeResponse")
        assert opened["reasoningEffort"] == "persistent"
        server.use_tool = True
        client.turn(tid, "renew", "done", calls=("echo",))
        first, second = map(persistent, server.samples[-2:])
        assert (second - first).total_seconds() >= 2
        server.fail = True
        override(client, tid, "high", "failed")
        ordinary(server.samples[-1], "high")
        server.fail = False
        client.turn(tid, "still persistent", "done")
        persistent(server.samples[-1])
        heartbeat(
            client, "set", tid, instructions="scheduled follow-up", rrule="FREQ=DAILY"
        )

    with test.host(server, volume, **options) as url:
        assert tick(url) == 200
        assert "<heartbeat>" in server.samples[-1]["input"][-1]["content"][0]["text"]
        persistent(server.samples[-1])
        with session(url) as client:
            opened = client.rpc("thread/resume", params, "ThreadResumeResponse")
            assert opened["reasoningEffort"] == "persistent"
            assert len(opened["thread"]["turns"]) == 3
            override(client, tid, "high", "completed")
            ordinary(server.samples[-1], "high")

    with test.host(server, volume, **options) as url, session(url) as client:
        opened = client.rpc("thread/resume", params, "ThreadResumeResponse")
        assert opened["reasoningEffort"] == "high"
        client.turn(tid, "new default", "done")
        ordinary(server.samples[-1], "high")


if __name__ == "__main__":
    with test.fixture() as server, TemporaryDirectory() as volume:
        check(server, volume)
    print(
        "Wasmer effort selection, Persistent renewal, restart and heartbeat checks passed"
    )
