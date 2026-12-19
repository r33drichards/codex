"""Exercise overlapping turns, loaded state, and lifecycle notices on one socket."""

import json
from tempfile import TemporaryDirectory

from websockets.sync.client import connect

import test
from test_resume import session, start


class Interleaved(test.Mock):
    def respond(self, step):
        text = self.server.samples[-1]["input"][-1]["content"][0]["text"]
        if text == "blocked":
            self.server.stalled.set()
            self.server.release.wait(30)
            return
        self.start()
        item = dict(test.message("answer " + text), id=f"msg_{step}")
        self.wfile.write(json.dumps({"id": f"resp_{step}", "output": [item]}).encode())


def params(tid, text):
    return {"threadId": tid, "input": [{"type": "text", "text": text}]}


def overlap(url, server):
    with session(url) as client:
        a = start(client)
        b = start(client, ephemeral=True, expect_ephemeral=True)
        first = client.rpc("thread/loaded/list", {"limit": 1}, "ThreadLoadedListResponse")
        more = client.rpc(
            "thread/loaded/list", {"cursor": first["nextCursor"]}, "ThreadLoadedListResponse"
        )
        assert first["data"] + more["data"] == sorted([a, b])
        assert more["nextCursor"] is None
        assert client.rpc("thread/loaded/list", {"cursor": "invalid"}) == -32602

        turn = client.rpc("turn/start", params(a, "blocked"), "TurnStartResponse")["turn"]
        assert client.receive()["params"]["threadId"] == a
        assert server.stalled.wait(10)
        assert client.rpc("turn/start", params(a, "collision")) == -32000
        assert client.rpc("turn/interrupt", {"threadId": b, "turnId": turn["id"]}) == -32602
        active = client.rpc("thread/read", {"threadId": a}, "ThreadReadResponse")
        assert active["thread"]["status"]["type"] == "active"
        live = client.rpc("thread/resume", {"threadId": a}, "ThreadResumeResponse")["thread"]
        assert live["status"]["type"] == "active" and live["turns"][-1]["id"] == turn["id"]
        client.rpc("thread/name/set", {"threadId": b, "name": "second"}, "ThreadSetNameResponse")
        done = client.turn(b, "independent", "answer independent")
        assert "blocked" not in json.dumps(server.samples[-1]["input"])
        history = client.rpc("thread/read", {"threadId": b, "includeTurns": True}, "ThreadReadResponse")
        assert history["thread"]["turns"][0]["id"] == done["id"]
        assert history["thread"]["name"] == "second"
        reopened = client.rpc("thread/resume", {"threadId": b}, "ThreadResumeResponse")
        assert reopened["thread"]["turns"] == history["thread"]["turns"]
        client.rpc("turn/interrupt", {"threadId": a, "turnId": turn["id"]}, "TurnInterruptResponse")
        end = client.receive()
        assert end["method"] == "turn/completed" and end["params"]["threadId"] == a
        assert end["params"]["turn"]["status"] == "interrupted"
        server.release.set()
        client.turn(a, "replacement", "answer replacement")
        assert "independent" not in json.dumps(server.samples[-1]["input"])
        fork = client.rpc("thread/fork", {"threadId": a}, "ThreadForkResponse")["thread"]
        assert fork["id"] != a and len(fork["turns"]) == 1
        client.rpc("thread/archive", {"threadId": fork["id"]}, "ThreadArchiveResponse")
        assert client.rpc("thread/loaded/list", {}, "ThreadLoadedListResponse")["data"] == sorted([a, b])
        for status in ("unsubscribed", "notLoaded"):
            reply = client.rpc("thread/unsubscribe", {"threadId": b}, "ThreadUnsubscribeResponse")
            assert reply["status"] == status
        assert client.rpc("turn/start", params(b, "closed")) == -32602
        client.turn(a, "still open", "answer still open")


def forks(url, server):
    with session(url) as client:
        parent = start(client)
        first = client.turn(parent, "keep", "answer keep")
        client.turn(parent, "omit", "answer omit")
        fork = client.rpc(
            "thread/fork",
            {"threadId": parent, "ephemeral": True, "lastTurnId": first["id"]},
            "ThreadForkResponse",
        )["thread"]
        assert fork["ephemeral"] and fork["forkedFromId"] == parent
        assert [turn["id"] for turn in fork["turns"]] == [first["id"]]
        client.turn(fork["id"], "branch", "answer branch")
        context = json.dumps(server.samples[-1]["input"])
        assert "keep" in context and "omit" not in context
        read = client.rpc("thread/read", {"threadId": parent, "includeTurns": True}, "ThreadReadResponse")
        assert len(read["thread"]["turns"]) == 2 and "branch" not in json.dumps(read)
        client.rpc("thread/unsubscribe", {"threadId": fork["id"]}, "ThreadUnsubscribeResponse")
        assert client.rpc("thread/resume", {"threadId": fork["id"]}) == -32602


def capacity(url):
    with session(url) as client:
        ids = [start(client, ephemeral=True, expect_ephemeral=True) for _ in range(16)]
        assert client.rpc("thread/start", {"ephemeral": True}) == -32000
        loaded = client.rpc("thread/loaded/list", {}, "ThreadLoadedListResponse")
        assert loaded["data"] == sorted(ids)
        resumed = client.rpc("thread/resume", {"threadId": ids[0]}, "ThreadResumeResponse")
        assert resumed["thread"]["id"] == ids[0]
        client.rpc("thread/unsubscribe", {"threadId": ids[0]}, "ThreadUnsubscribeResponse")
        replacement = start(client, ephemeral=True, expect_ephemeral=True)
        assert replacement not in ids


def pipelined_unsubscribe(url):
    with session(url) as c:
        tid = start(c, ephemeral=True, expect_ephemeral=True)
        opening = c.send("turn/start", params(tid, "pipelined"))
        close = c.send("thread/unsubscribe", {"threadId": tid})
        # A reply may race the close, but neither request may go unanswered.
        after = c.send("thread/loaded/list", {})
        replies = {}
        while len(replies) < 3:
            frame = c.receive()
            if "id" in frame:
                assert frame["id"] not in replies
                replies[frame["id"]] = frame
        assert replies[close]["result"]["status"] == "unsubscribed"
        assert "result" in replies[opening] or replies[opening]["error"]["code"] == -32000
        assert replies[after]["result"]["data"] == []


def pipelined_close(url):
    for method in ("thread/archive", "thread/delete"):
        with session(url) as c:
            tid = start(c)
            query = {"threadId": tid}
            # A refused deletion must leave the thread open to new requests.
            assert c.rpc("thread/delete", dict(query, savedSideChatIds=["keep"])) == -32602
            assert c.rpc("thread/loaded/list", {}, "ThreadLoadedListResponse")["data"] == [tid]
            close = c.send(method, query)
            follow = c.send("turn/start", params(tid, "too late"))
            replies = {frame["id"]: frame for frame in (c.receive(), c.receive())}
            assert "result" in replies[close]
            assert replies[follow]["error"]["code"] in (-32000, -32602)


def active_ephemeral(url, server):
    with session(url) as c:
        tid = start(c, ephemeral=True, expect_ephemeral=True)
        first = c.turn(tid, "first", "answer first")
        server.stalled.clear()
        server.release.clear()
        turn = c.rpc("turn/start", params(tid, "blocked"), "TurnStartResponse")["turn"]
        assert c.receive()["method"] == "turn/started" and server.stalled.wait(10)
        query = {"threadId": tid}
        page = c.rpc("thread/turns/list", query, "ThreadTurnsListResponse")
        assert [t["id"] for t in page["data"]] == [first["id"]]
        items = c.rpc("thread/items/list", query, "ThreadItemsListResponse")
        assert items["data"]
        assert c.rpc("thread/items/read", dict(query, turnId=first["id"], itemIds=[first["items"][0]["id"]])) == -32602
        c.rpc("turn/interrupt", dict(query, turnId=turn["id"]), "TurnInterruptResponse")
        assert c.receive()["params"]["turn"]["status"] == "interrupted"
        server.release.set()


def settings(url, server):
    from test_events import session as experimental

    with experimental(url) as c:
        tid = start(c)
        bad = {"threadId": tid, "model": "unconfigured", "effort": "high"}
        assert c.rpc("thread/settings/update", bad) == -32602
        change = c.send("thread/settings/update", {"threadId": tid, "effort": "low"})
        assert c.receive() == {"id": change, "result": {}}
        updated = c.receive()
        assert updated["method"] == "thread/settings/updated"
        assert updated["params"]["threadSettings"]["effort"] == "low"
        schema = {"type": "object", "properties": {}, "additionalProperties": False}
        request = dict(params(tid, "structured"), outputSchema=schema, clientUserMessageId="my-id")
        c.rpc("turn/start", request, "TurnStartResponse")
        while (frame := c.receive())["method"] != "turn/completed":
            pass
        assert frame["params"]["turn"]["status"] == "completed"
        prompt = server.samples[-1]
        assert prompt["reasoning"]["effort"] == "low"
        assert prompt["text"]["format"]["schema"] == schema
        read = c.rpc("thread/read", {"threadId": tid, "includeTurns": True}, "ThreadReadResponse")
        assert read["thread"]["turns"][0]["items"][0]["clientId"] == "my-id"
        c.turn(tid, "regular", "answer regular")
        assert not server.samples[-1].get("text")


def streaming_search(url):
    from test_events import session as experimental

    with experimental(url) as c:
        request = c.send("thread/search/stream", {"searchTerm": "structured"})
        partial = c.receive()
        assert partial["method"] == "thread/search/partial", partial
        assert partial["params"]["requestId"] == request
        test.validator("ThreadSearchPartialNotification").validate(partial["params"])
        final = c.receive()
        assert final["id"] == request
        assert final["result"]["data"] == partial["params"]["data"]
        assert final["result"]["nextCursor"] is None
        cancel = c.send("thread/search/stream/cancel", {"requestId": request})
        assert c.receive() == {"id": cancel, "result": {}}
        assert c.rpc("thread/search", {"searchTerm": ""}) == -32602


def lifecycle(url):
    headers = {"Authorization": "Bearer " + test.TEST_TOKEN}
    with connect(url, additional_headers=headers) as ws:
        c = test.Session(ws, notifications={"thread/started", "thread/closed"})
        c.rpc("initialize", {
            "clientInfo": {"name": "multi", "version": "1"},
            "capabilities": {"optOutNotificationMethods": ["thread/status/changed"]},
        }, "InitializeResponse")
        tid = start(c)
        event = c.receive()
        assert event["method"] == "thread/started" and event["params"]["thread"]["id"] == tid
        test.validator("ThreadStartedNotification").validate(event["params"])
        c.turn(tid, "muted", "answer muted")
        c.rpc("thread/unsubscribe", {"threadId": tid}, "ThreadUnsubscribeResponse")
        assert c.receive() == {"method": "thread/closed", "params": {"threadId": tid}}


if __name__ == "__main__":
    with test.fixture() as server, TemporaryDirectory() as volume:
        server.RequestHandlerClass = Interleaved
        with test.host(server, volume) as url:
            overlap(url, server)
            active_ephemeral(url, server)
            lifecycle(url)
            forks(url, server)
            capacity(url)
            pipelined_unsubscribe(url)
            pipelined_close(url)
            settings(url, server)
            streaming_search(url)
    print("Concurrent turns, thread routing, history and notification filters passed")
