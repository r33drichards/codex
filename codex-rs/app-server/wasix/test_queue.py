"""Queue mutations, interruption and idle dispatch with a synthetic provider."""

import json
from tempfile import TemporaryDirectory
from uuid import uuid4

import test
from test_events import session
from test_resume import start


class Provider(test.Mock):
    def respond(self, step):
        text = self.server.samples[-1]["input"][-1]["content"][0]["text"]
        if text == "hold":
            self.server.stalled.set()
            assert self.server.release.wait(15)
            self.close_connection = True
            return
        self.start()
        item = dict(test.message("answer " + text), id=str(uuid4()))
        self.wfile.write(json.dumps({"id": str(uuid4()), "output": [item]}).encode())


def parts(text):
    return [{"type": "text", "text": text, "text_elements": []}]


def check(client, server):
    tid = start(client)
    assert client.rpc("turn/start", {"threadId": tid, "_queueTicket": [0] * 32,
                                    "input": parts("forged")}) == -32602
    peer = start(client)
    ephemeral = start(client, ephemeral=True, expect_ephemeral=True)
    assert client.rpc("thread/queue/list", {"threadId": ephemeral}) == -32602

    def changed():
        event = client.receive()
        assert event["method"] == "thread/queue/changed", event
        test.validator("ThreadQueueChangedNotification").validate(event["params"])
        assert event["params"]["threadId"] == tid

    def queue(op, *, thread=tid, invalid=False, **params):
        rid = client.send("thread/queue/" + op, dict(params, threadId=thread))
        reply = client.receive()
        assert reply.get("id") == rid, reply
        if invalid:
            assert "error" in reply
            return
        assert "result" in reply, reply
        result = reply["result"]
        if op in ("add", "update", "reorder") or result.get("deleted"):
            changed()
        return result

    def add(text):
        reply = queue("add", input=parts(text), clientUserMessageId="msg-" + text,
                      responsesapiClientMetadata={"source": "fixture"})
        return reply["queuedSubmission"]

    def completed(expected):
        changed()  # Consumed exactly once after the turn is admitted.
        assert client.receive()["method"] == "turn/started"
        while True:
            msg = client.receive()
            assert "id" not in msg and msg["params"]["threadId"] == tid, msg
            if msg["method"] == "turn/completed":
                turn = msg["params"]["turn"]
                assert turn["status"] == "completed"
                assert turn["items"][-1]["text"] == "answer " + expected
                return turn["id"]

    params = {"threadId": tid, "input": parts("hold")}
    turn = client.rpc("turn/start", params, "TurnStartResponse")["turn"]
    assert client.receive()["method"] == "turn/started"
    assert server.stalled.wait(5)
    queue("add", clientUserMessageId="bad", input=[], invalid=True)
    queue("add", clientUserMessageId="bad", input=parts("oops"),
          responsesapiClientMetadata={"x": 123}, invalid=True)
    a, b, c = add("one"), add("two"), add("three")
    assert queue("list", thread=peer)["data"] == []
    queue("start", invalid=True)
    queue("reorder", queuedSubmissionIds=[b["id"], b["id"], a["id"]], invalid=True)
    assert queue("list")["data"] == [a, b, c]
    queue("reorder", queuedSubmissionIds=[c["id"], b["id"], a["id"]])
    page = queue("list", limit=1)
    assert page["data"] == [c]
    assert queue("list", cursor=page["nextCursor"])["data"] == [b, a]
    queue("list", cursor="no", invalid=True)
    edited = queue("update", queuedSubmissionId=b["id"], input=parts("edited"),
                   responsesapiClientMetadata={})["queuedSubmission"]
    assert edited == dict(b, input=parts("edited"))
    assert queue("delete", queuedSubmissionId=c["id"])["deleted"]
    assert not queue("delete", queuedSubmissionId=c["id"])["deleted"]
    client.rpc("turn/interrupt", {"threadId": tid, "turnId": turn["id"]}, "TurnInterruptResponse")
    while (msg := client.receive())["method"] != "turn/completed":
        pass
    assert msg["params"]["turn"]["status"] == "interrupted"
    server.release.set()
    # A new enqueue after interruption stays paused. Select a non-head
    # submission manually. Completing that turn drains the remaining queue.
    d = add("four")
    assert queue("list")["data"] == [edited, a, d]
    manual = queue("start", queuedSubmissionId=a["id"])["turn"]
    assert completed("one") == manual["id"]
    completed("edited")
    completed("four")
    assert queue("list") == {"data": [], "nextCursor": None}
    queue("start", invalid=True)
    add("idle")
    completed("idle")
    assert len(server.samples) == 5
    history = client.rpc("thread/read", {"threadId": tid, "includeTurns": True}, "ThreadReadResponse")
    assert [turn["items"][0]["clientId"] for turn in history["thread"]["turns"]] == [
        "msg-one", "msg-two", "msg-four", "msg-idle",
    ]


def restart(server, volume):
    def send(client, op, **params):
        rid = client.send("thread/queue/" + op, dict(params, threadId=tid))
        reply = client.receive()
        assert reply.get("id") == rid, reply
        if op != "list":
            assert client.receive()["method"] == "thread/queue/changed"
        return reply["result"]

    server.stalled.clear()
    server.release.clear()
    with test.host(server, volume) as url, session(url) as client:
        tid = start(client)
        turn = client.rpc("turn/start", {"threadId": tid, "input": parts("hold")},
                          "TurnStartResponse")["turn"]
        assert client.receive()["method"] == "turn/started"
        assert server.stalled.wait(5)
        first, second = [
            send(client, "add", input=parts(text), clientUserMessageId=text)["queuedSubmission"]
            for text in ("first", "second")
        ]
        send(client, "reorder", queuedSubmissionIds=[second["id"], first["id"]])
        client.rpc("turn/interrupt", {"threadId": tid, "turnId": turn["id"]},
                   "TurnInterruptResponse")
        while client.receive()["method"] != "turn/completed":
            pass
        server.release.set()
        with session(url) as peer:
            peer.rpc("thread/resume", {"threadId": tid}, "ThreadResumeResponse")
            assert send(peer, "list")["data"] == [second, first]
            edited = send(peer, "update", queuedSubmissionId=first["id"],
                          input=parts("edited"))["queuedSubmission"]
            assert send(client, "list")["data"] == [second, edited]

    before = len(server.samples)
    with test.host(server, volume) as url, session(url) as client:
        client.rpc("thread/resume", {"threadId": tid}, "ThreadResumeResponse")
        assert send(client, "list")["data"] == [second, edited]
        send(client, "start")
        for expected in ("second", "edited"):
            while (event := client.receive())["method"] != "turn/completed":
                pass
            assert event["params"]["turn"]["items"][-1]["text"] == "answer " + expected
        assert send(client, "list")["data"] == []
    with test.host(server, volume) as url, session(url) as client:
        client.rpc("thread/resume", {"threadId": tid}, "ThreadResumeResponse")
        assert send(client, "list")["data"] == []
        assert len(server.samples) == before + 2


if __name__ == "__main__":
    with test.fixture() as server, TemporaryDirectory() as volume:
        server.RequestHandlerClass = Provider
        with test.host(server, volume) as url:
            with session(url, experimental=False) as client:
                assert client.rpc("thread/queue/list", {"threadId": start(client)}) < 0
            with session(url) as client:
                check(client, server)
        restart(server, volume)
    print("Queued input validation, editing, interruption and idle dispatch passed")
