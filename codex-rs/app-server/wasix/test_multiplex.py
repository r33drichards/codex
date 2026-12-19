"""Exercise concurrent thread routing, notification filtering and the repo's Python SDK."""

import json
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

import test
from test_resume import session, start
from test_workflows import Steer
from websockets.sync.client import connect


class ConcurrentModel(Steer):
    def respond(self, step):
        if step == 1:
            self.server.stalled.set()
            assert self.server.release.wait(15)
            return  # interrupted while waiting for the second thread
        super().respond(step)


def concurrent(url, server):
    with session(url) as c:
        first = start(c)
        second = start(c)
        assert c.rpc("thread/resume", {"threadId": first}, "ThreadResumeResponse")["thread"]["id"] == first
        page = c.rpc("thread/loaded/list", {"limit": 1}, "ThreadLoadedListResponse")
        tail = c.rpc("thread/loaded/list", {"cursor": page["nextCursor"]}, "ThreadLoadedListResponse")
        assert page["data"] + tail["data"] == sorted([first, second])
        assert tail["nextCursor"] is None
        assert c.rpc("thread/loaded/list", {"cursor": "invalid"}) == -32602

        params = {"threadId": first, "input": [{"type": "text", "text": "slow"}]}
        turn = c.rpc("turn/start", params, "TurnStartResponse")["turn"]["id"]
        assert c.receive()["method"] == "turn/started"
        assert server.stalled.wait(5)
        read = c.rpc("thread/read", {"threadId": first, "includeTurns": True}, "ThreadReadResponse")
        assert read["thread"]["status"]["type"] == "active"
        assert not read["thread"]["turns"]
        assert c.rpc("hooks/list", {"threadId": second}, "HooksListResponse")["data"]
        assert c.rpc("hooks/list", {"threadId": first, "cwds": ["/"]}) == -32602
        # The first model request is still in flight. A complete turn on
        # another thread must finish without sharing steering or interrupts.
        c.turn(second, "fast", "answer fast")
        assert "slow" not in json.dumps(server.samples[-1]["input"])
        assert c.rpc("turn/interrupt", {"threadId": second, "turnId": turn}) < 0
        c.rpc("turn/interrupt", {"threadId": first, "turnId": turn}, "TurnInterruptResponse")
        done = c.receive()
        assert done["method"] == "turn/completed"
        assert done["params"]["threadId"] == first
        assert done["params"]["turn"]["status"] == "interrupted"
        server.release.set()

        params = {"threadId": second}
        assert c.rpc("thread/unsubscribe", params, "ThreadUnsubscribeResponse")["status"] == "unsubscribed"
        assert c.rpc("thread/loaded/list", {}, "ThreadLoadedListResponse")["data"] == [first]
        assert c.rpc("thread/unsubscribe", params, "ThreadUnsubscribeResponse")["status"] == "notLoaded"
        resumed = c.rpc("thread/resume", params, "ThreadResumeResponse")["thread"]
        assert len(resumed["turns"]) == 1
        assert c.rpc("thread/read", params, "ThreadReadResponse")["thread"]["status"]["type"] == "idle"
        assert len([r for r in server.mcp_requests if r["method"] == "initialize"]) == 1


def notifications(url):
    with connect(url, additional_headers={"Authorization": "Bearer " + test.TEST_TOKEN}) as ws:
        # Bypass Session.send's default lifecycle opt-outs for this connection.
        ws.send(json.dumps({"id": "init", "method": "initialize", "params": {
            "clientInfo": {"name": "lifecycle", "version": "1"},
            "capabilities": {"optOutNotificationMethods": ["item/started"]},
        }}))
        c = test.Session(ws)
        assert c.receive()["id"] == "init"
        ws.send('{"method":"initialized"}')
        tid = start(c)
        started = c.receive()
        assert started["method"] == "thread/started"
        test.validator("ThreadStartedNotification").validate(started["params"])
        assert started["params"]["thread"]["id"] == tid
        p = {"threadId": tid, "input": [{"type": "text", "text": "lifecycle"}]}
        c.rpc("turn/start", p, "TurnStartResponse")
        states = []
        while states != ["active", "idle"]:
            notice = c.receive()
            method, params = notice["method"], notice["params"]
            assert method != "item/started" and params["threadId"] == tid
            if method == "thread/status/changed":
                test.validator("ThreadStatusChangedNotification").validate(params)
                states.append(params["status"]["type"])
        c.rpc("thread/unsubscribe", {"threadId": tid}, "ThreadUnsubscribeResponse")
        closed = c.receive()
        assert closed["method"] == "thread/closed" and closed["params"]["threadId"] == tid
        test.validator("ThreadClosedNotification").validate(closed["params"])


def sdk(url):
    sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "sdk/python/src"))
    from openai_codex import Codex, CodexConfig

    config = CodexConfig(
        launch_args_override=(sys.executable, str(Path(__file__).with_name("wasix_stdio.py"))),
        env={"CODEX_WASIX_URL": url, "CODEX_WASIX_JWT": test.TEST_TOKEN},
    )
    with Codex(config) as client:
        assert client.account().account is not None
        thread = client.thread_start()
        assert thread.run("sdk").final_response == "answer sdk"
        thread.set_name("Python SDK")
        assert client.thread_list(search_term="Python SDK").data[0].id == thread.id
    with Codex(config) as client:
        resumed = client.thread_resume(thread.id)
        assert resumed.read(include_turns=True).thread.name == "Python SDK"
        assert resumed.run("again").final_response == "answer again"


def main():
    with test.fixture() as server, TemporaryDirectory() as volume:
        server.RequestHandlerClass = ConcurrentModel
        with test.host(server, volume) as url:
            concurrent(url, server)
            notifications(url)
            sdk(url)


if __name__ == "__main__":
    main()
