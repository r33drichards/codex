"""Verify private compaction, interruption, restart and automatic pre-turn checks."""

import json
import time
from tempfile import TemporaryDirectory

import test
from test_resume import session, start

LONG = "old model output " * 120 + "end"
SUMMARY = "private checkpoint alpha"
NEXT_SUMMARY = "private checkpoint beta"
METHOD = "thread/compact/start"


class Compactor(test.Mock):
    def respond(self, step):
        server = self.server
        request = server.samples[-1]
        assert request["stream"] and not request["store"]
        compacting = not request["tools"]
        if compacting:
            prompt = request["input"][-1]["content"][0]["text"]
            assert "CONTEXT CHECKPOINT COMPACTION" in prompt
            assert request["parallel_tool_calls"] is False
            if server.action == "cancel-then-respond":
                server.stalled.set()
                assert server.release.wait(10)
            if server.action == "interrupt":
                server.stalled.set()
                assert server.release.wait(10)
                return
            if server.action == "tool":
                output = test.call("rejected", "Never execute this")
            else:
                output = test.message(server.action)
        else:
            output = test.message(server.answer)
        if compacting and server.action == NEXT_SUMMARY:
            self.start(stream=True)
            self.event("response.output_item.done", item=output, output_index=0)
            self.event("response.completed", response={"id": f"resp_{step}", "status": "completed"})
        else:
            self.start()
            self.wfile.write(json.dumps({"id": f"resp_{step}", "output": [output]}).encode())


def notification(client, method, tid):
    notice = client.receive()
    assert SUMMARY not in json.dumps(notice) and NEXT_SUMMARY not in json.dumps(notice)
    assert notice["method"] == method
    params = notice["params"]
    test.validator(test.NOTIFICATIONS[method]).validate(params)
    assert params["threadId"] == tid
    return params


def compact(client, tid, server, action, expected):
    server.action = action
    assert client.rpc(METHOD, {"threadId": tid}, "ThreadCompactStartResponse") == {}
    turn = notification(client, "turn/started", tid)["turn"]
    started = notification(client, "item/started", tid)
    assert started["turnId"] == turn["id"]
    assert started["item"]["type"] == "contextCompaction"
    if action == "interrupt":
        assert server.stalled.wait(5)
        interrupt = {"threadId": tid, "turnId": turn["id"]}
        try:
            assert client.rpc("turn/interrupt", interrupt, "TurnInterruptResponse") == {}
        finally:
            server.release.set()
    if expected == "completed":
        done = notification(client, "item/completed", tid)
        assert done["item"] == started["item"] and done["turnId"] == turn["id"]
    result = notification(client, "turn/completed", tid)["turn"]
    assert result["id"] == turn["id"] and result["status"] == expected
    return result


def resume(client, tid):
    result = client.rpc("thread/resume", {"threadId": tid}, "ThreadResumeResponse")
    assert SUMMARY not in json.dumps(result) and NEXT_SUMMARY not in json.dumps(result)
    return result["thread"]["turns"]


def check_exit_paths(server, volume):
    from test_recovery import recovery

    server.RequestHandlerClass = Compactor
    server.answer = LONG
    with test.host(server, volume) as url, session(url) as observer:
        tid = start(observer)
        observer.turn(tid, "prepare history", LONG)
        for close in (True, False):
            server.action = "interrupt"
            server.stalled.clear()
            server.release.clear()
            try:
                with session(url) as client:
                    resume(client, tid)
                    client.rpc(METHOD, {"threadId": tid}, "ThreadCompactStartResponse")
                    turn = notification(client, "turn/started", tid)["turn"]
                    notification(client, "item/started", tid)
                    assert server.stalled.wait(5)
                    assert recovery(observer, tid)["recovery"]["turnId"] == turn["id"]
                    if not close:
                        # A peer wins journal publication. Local finish() must fail
                        # its stale write, but cannot suppress the terminal event.
                        recovery(observer, tid, "cancel", turnId=turn["id"])
                        params = {"threadId": tid, "turnId": turn["id"]}
                        client.rpc("turn/interrupt", params, "TurnInterruptResponse")
                        done = notification(client, "turn/completed", tid)["turn"]
                        assert done["id"] == turn["id"] and done["status"] == "interrupted"
            finally:
                server.release.set()
            deadline = time.monotonic() + 3
            while recovery(observer, tid)["recovery"] is not None:
                assert time.monotonic() < deadline, "admission not promptly released"
                time.sleep(0.05)


def check_cancelled_publication(server, volume):
    from test_recovery import recovery

    server.RequestHandlerClass = Compactor
    server.answer = LONG
    with test.host(server, volume) as url, session(url) as observer:
        tid = start(observer)
        observer.turn(tid, "preserve history", LONG)
        server.action = "cancel-then-respond"
        server.stalled.clear()
        server.release.clear()
        try:
            with session(url) as client:
                resume(client, tid)
                client.rpc(METHOD, {"threadId": tid}, "ThreadCompactStartResponse")
                turn = notification(client, "turn/started", tid)["turn"]
                notification(client, "item/started", tid)
                assert server.stalled.wait(5)
                recovery(observer, tid, "cancel", turnId=turn["id"])
                # Return a *valid* summary after the peer won, without a local interrupt.
                server.release.set()
                done = notification(client, "turn/completed", tid)["turn"]
                assert done["id"] == turn["id"] and done["status"] == "failed"
        finally:
            server.release.set()
        with session(url) as fresh:
            turns = resume(fresh, tid)
            assert len(turns) == 1 and turns[0]["items"][-1]["text"] == LONG
            assert recovery(fresh, tid)["recovery"] is None


def check(server, volume):
    server.RequestHandlerClass = Compactor
    server.answer = LONG
    with test.host(server, volume) as url, session(url) as client:
        tid = start(client)
        assert client.rpc(METHOD, {"threadId": tid}) == -32602
        client.turn(tid, "first user prompt", LONG)
        compact(client, tid, server, "tool", "failed")
        assert all(r["method"] != "tools/call" for r in server.mcp_requests)
        compact(client, tid, server, "interrupt", "interrupted")
        with session(url) as stale:
            assert len(resume(stale, tid)) == 1
            marker = compact(client, tid, server, SUMMARY, "completed")
            # A stale socket cannot compact the previous model context.
            assert stale.rpc(METHOD, {"threadId": tid}) == -32000
        assert len(server.samples) == 4
        assert all(LONG in json.dumps(req["input"]) for req in server.samples[1:])

    # The public turns remain available. Only the replacement context goes to the model.
    config = {"CODEX_AUTO_COMPACT_BYTES": "1500"}
    with test.host(server, volume, extra_env=config) as url, session(url) as client:
        first, checkpoint = resume(client, tid)
        assert first["items"][-1]["text"] == LONG and checkpoint == marker
        client.turn(tid, "second user prompt", LONG)
        after = json.dumps(server.samples[-1]["input"])
        assert SUMMARY in after and "first user prompt" in after and LONG not in after
        assert "internal_chat_message_metadata_passthrough" not in after

        server.answer = "after automatic compaction"
        server.action = NEXT_SUMMARY
        client.turn(tid, "continue", server.answer)
        assert len(server.samples) == 7
        before, after = (json.dumps(req["input"]) for req in server.samples[-2:])
        assert SUMMARY in before and LONG in before
        assert NEXT_SUMMARY in after and SUMMARY not in after and LONG not in after
        assert "second user prompt" in after and "continue" in after

    with test.host(server, volume) as url, session(url) as client:
        turns = resume(client, tid)
        assert len(turns) == 5 and turns[3]["items"][0]["type"] == "contextCompaction"
        client.turn(tid, "one more turn", server.answer)
        after = json.dumps(server.samples[-1]["input"])
        assert NEXT_SUMMARY in after and LONG not in after


if __name__ == "__main__":
    with test.fixture() as server, TemporaryDirectory() as volume:
        check_cancelled_publication(server, volume)
    with TemporaryDirectory() as volume, test.fixture() as server:
        check(server, volume)
    with TemporaryDirectory() as volume, test.fixture() as server:
        check_exit_paths(server, volume)
    print("Wasmer compaction, failure, cancellation, stale state and restart checks passed")
