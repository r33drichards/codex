"""Project, section and attached-thread parity over the packaged socket."""
from tempfile import TemporaryDirectory

import test
from test_events import session


def call(c, method, **params):
    request = c.send(method, params)
    reply = c.receive()
    assert reply.get("id") == request and "result" in reply, reply
    return reply["result"]


def notice(c, method, **params):
    assert c.receive() == {"method": method, "params": params}


def main():
    with test.fixture() as server, TemporaryDirectory() as volume:
        with test.host(server, volume) as url, session(url) as c:
            create = dict(name="Work", roots=[{"path": "/app"}], idempotencyKey="one")
            project = call(c, "project/create", **create)["project"]
            pid = project["id"]
            notice(c, "project/changed", projectId=pid, changeType="created")
            assert call(c, "project/create", **create)["project"] == project
            other = call(c, "project/create", name="Archive", roots=[], idempotencyKey="two")["project"]["id"]
            notice(c, "project/changed", projectId=other, changeType="created")
            call(c, "project/move", projectId=other, beforeProjectId=pid)
            notice(c, "project/changed", projectId=other, changeType="updated")
            call(c, "project/update", projectId=other, metadata={"category": "personal"})
            notice(c, "project/changed", projectId=other, changeType="updated")
            first = call(c, "thread/start", historyMode="paginated", projectId=pid)["thread"]
            assert first["projectId"] == pid
            a = first["id"]
            b = call(c, "thread/start")["thread"]["id"]
            moved = call(c, "thread/metadata/update", threadId=b, projectId=pid)
            assert moved["thread"]["projectId"] == pid
            notice(c, "thread/project/updated", threadId=b, projectId=pid)
            section = call(c, "threadSection/create", name=" Inbox ", appearance={"icon": "book"})["section"]
            sid = section["id"]
            assert section["name"] == "Inbox"
            for tid, before in [(a, None), (b, None), (b, a)]:
                c.rpc("thread/section/move", dict(threadId=tid, sectionId=sid, beforeThreadId=before),
                      "ThreadSectionMoveResponse")
                notice(c, "thread/section/changed", threadId=tid, sectionId=sid)
            assert c.rpc("thread/section/move", dict(threadId=a, sectionId=sid, beforeThreadId=a)) == -32602
            side = call(c, "thread/fork", threadId=a, attachToSource=True,
                        threadSource="tui_side_chat", excludeTurns=True)["thread"]
            assert side["attachedToThreadId"] == a and side["projectId"] == pid
            saved = side["id"]
        with test.host(server, volume) as url, session(url) as c:
            assert call(c, "project/read", projectId=pid)["project"]["recencyAt"] is not None
            order = call(c, "project/list", limit=1)
            assert order["data"][0]["metadata"] == {"category": "personal"}
            assert call(c, "project/list", cursor=order["nextCursor"])["data"][0]["id"] == pid
            assert call(c, "project/list", sortKey="recencyAt")["data"][0]["id"] == pid
            assert call(c, "threadSection/list")["data"][1] == section
            query = dict(projectId=pid, sectionId=sid, sortKey="section_position", limit=1)
            page = call(c, "thread/list", **query)
            assert page["data"][0]["id"] == b and page["data"][0]["section"] == section
            assert call(c, "thread/list", **query, cursor=page["nextCursor"])["data"][0]["id"] == a
            assert call(c, "thread/list", projectId=None)["data"] == []
            assert call(c, "thread/list", attachedToThreadId=a)["data"][0]["id"] == saved
            call(c, "thread/delete", threadId=a)
            kept = call(c, "thread/read", threadId=saved)["thread"]
            assert kept["forkedFromId"] == a and kept["attachedToThreadId"] is None
            changed = call(c, "threadSection/update", sectionId=sid, name="Later", appearance=None)
            assert changed["section"]["appearance"] is None
            assert call(c, "thread/read", threadId=b)["thread"]["section"]["name"] == "Later"
            call(c, "threadSection/delete", sectionId=sid)
            assert call(c, "thread/read", threadId=b)["thread"]["section"] is None
            call(c, "project/delete", projectId=pid)
            notice(c, "project/changed", projectId=pid, changeType="deleted")
            assert {c.receive()["params"]["threadId"] for _ in range(2)} == {saved, b}
            assert len(call(c, "thread/list", projectId=None)["data"]) == 2
    print("Durable project and section ordering, membership and side-chat checks passed")


if __name__ == "__main__":
    main()
