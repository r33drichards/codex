"""Validate native history responses and notices against the v2 protocol schemas."""

import json
from tempfile import TemporaryDirectory

import test
from test_events import session as experimental_session
from test_resume import session, start


def check_pages(client, params, first, second):
    def turns(**kwargs):
        return client.rpc("thread/turns/list", dict(params, **kwargs), "ThreadTurnsListResponse")

    def items(**kwargs):
        return client.rpc("thread/items/list", dict(params, **kwargs), "ThreadItemsListResponse")

    recent = turns(limit=1)
    summary, = recent["data"]
    assert summary["id"] == second["id"] and summary["itemsView"] == "summary"
    assert [i["type"] for i in summary["items"]] == ["userMessage", "agentMessage"]
    earlier = turns(cursor=recent["nextCursor"], itemsView="full")
    assert earlier["nextCursor"] is None
    assert earlier["data"][0]["id"] == first["id"]
    assert earlier["data"][0]["items"][1:] == first["items"]
    reverse = turns(cursor=earlier["backwardsCursor"], sortDirection="asc", itemsView="notLoaded")
    assert [t["id"] for t in reverse["data"]] == [first["id"], second["id"]]
    assert all(t["itemsView"] == "notLoaded" and not t["items"] for t in reverse["data"])
    assert client.rpc("thread/items/list", dict(params, cursor=recent["nextCursor"])) == -32602

    page = items(limit=1)
    caller, = page["data"]
    assert caller["turnId"] == first["id"] and caller["item"]["type"] == "userMessage"
    following = items(cursor=page["nextCursor"])
    assert following["data"][0]["item"] == first["items"][0]
    anchor = {"type": "item", "itemId": caller["item"]["id"]}
    assert client.rpc("thread/items/list", dict(params, cursor=anchor)) == -32602
    scoped = items(turnId=first["id"], cursor=anchor)
    assert [row["item"] for row in scoped["data"]] == first["items"]
    assert "opaque-reasoning" not in json.dumps(following)
    return reverse["itemsRevision"]


def check_metadata(client, params):
    for bad in ("", "   ", None, "x" * 2049):
        assert client.rpc("thread/name/set", dict(params, name=bad)) == -32602
    client.rpc("thread/name/set", dict(params, name="  Important  "), "ThreadSetNameResponse")
    notice = client.receive()
    assert notice["method"] == "thread/name/updated"
    test.validator("ThreadNameUpdatedNotification").validate(notice["params"])
    assert notice["params"] == dict(params, threadName="Important")
    ids = [params["threadId"]]
    filters = {"includedThreadIds": ids, "searchTerm": "IMPOR", "sourceKinds": ["appServer"]}
    matching = client.rpc("thread/list", filters, "ThreadListResponse")
    assert [row["id"] for row in matching["data"]] == ids
    excluded = dict(filters, excludedThreadIds=ids)
    assert not client.rpc("thread/list", excluded, "ThreadListResponse")["data"]

    def patch(**info):
        return client.rpc("thread/metadata/update", dict(params, gitInfo=info),
                          "ThreadMetadataUpdateResponse")["thread"]["gitInfo"]

    git = patch(branch="main", sha="abc", originUrl="https://user:secret@example.org/sample.git")
    assert git["originUrl"] == "https://example.org/sample.git"
    assert patch(sha=None, branch="work") == {"branch": "work", "originUrl": git["originUrl"]}
    assert client.rpc("thread/metadata/update", dict(params, gitInfo={})) == -32602


def main():
    with test.fixture() as server, TemporaryDirectory() as volume:
        with test.host(server, volume) as url, session(url, notifications={"thread/name/updated"}) as c:
            tid = start(c)
            params = {"threadId": tid}
            first = c.turn(tid, "JSON", "success", calls=("call_json",))
            check_metadata(c, params)
            second = c.turn(tid, "SSE", "streamed", calls=("call_a", "call_b"))
            revision = check_pages(c, params, first, second)
            saved = c.rpc("thread/read", dict(params, includeTurns=True), "ThreadReadResponse")
            assert [t["id"] for t in saved["thread"]["turns"]] == [first["id"], second["id"]]
            assert "opaque-reasoning" not in json.dumps(saved)
            assert c.rpc("thread/read", params, "ThreadReadResponse")["thread"]["turns"] == []
            fork = c.rpc("thread/fork", params, "ThreadForkResponse")["thread"]
            assert fork["forkedFromId"] == tid
        with test.host(server, volume) as url, experimental_session(url) as c:
            stored = c.rpc("thread/read", params, "ThreadReadResponse")["thread"]
            assert stored["name"] == "Important" and stored["gitInfo"]["branch"] == "work"
            resumed = c.rpc("thread/resume", dict(params, excludeTurns=True), "ThreadResumeResponse")
            assert resumed["itemsRevision"] == revision and not resumed["thread"]["turns"]
            query = dict(params, cursor=resumed["turnsBackwardsCursor"], sortDirection="desc")
            page = c.rpc("thread/turns/list", query, "ThreadTurnsListResponse")
            assert page["data"][0]["id"] == second["id"]
            query["cursor"] = resumed["itemsBackwardsCursor"]
            page = c.rpc("thread/items/list", query, "ThreadItemsListResponse")
            assert page["data"][0]["item"] == second["items"][-1]
            # Experimental RPCs are omitted from the stable schema bundle.
            query = dict(params, turnId=first["id"], itemIds=["call_json"])
            request = c.send("thread/items/read", query)
            reply = c.receive()
            assert reply["id"] == request
            test.validator("ThreadItemsListResponse").validate(reply["result"])
            assert reply["result"]["data"][0]["item"] == first["items"][0]
    with test.fixture() as server, test.host(server) as url, session(url) as c:
        tid = start(c, expect_ephemeral=True)
        params = {"threadId": tid}
        completed = c.turn(tid, "JSON", "success", calls=("call_json",))
        summary = c.rpc("thread/read", params, "ThreadReadResponse")["thread"]
        assert summary["ephemeral"] and not summary["turns"]
        full = c.rpc("thread/read", dict(params, includeTurns=True), "ThreadReadResponse")
        (saved,) = full["thread"]["turns"]
        assert saved["id"] == completed["id"] and saved["items"][1:] == completed["items"]
        assert saved["items"][0]["type"] == "userMessage"
    print("Thread history, metadata, pagination and restart checks passed")


if __name__ == "__main__":
    main()
