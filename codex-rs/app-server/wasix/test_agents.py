"""Exercise model-driven child turns, native collaboration items and cancellation."""

import json
import os
import time
from tempfile import TemporaryFile
from threading import Barrier
from uuid import UUID, uuid4

import test
from test_resume import session, start


def call(call_id, name, **args):
    return {
        "type": "function_call",
        "call_id": call_id,
        "name": name,
        "arguments": json.dumps(args),
    }


class Agents(test.Mock):
    def do_POST(self):
        if self.path != "/responses":
            return super().do_POST()
        assert self.headers["Authorization"] == "Bearer model-test"
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        names = {tool["name"] for tool in request["tools"]}
        history = request["input"]
        outputs = {
            item["call_id"]: item["output"]
            for item in history
            if item.get("type") == "function_call_output"
        }
        if "spawn_agent" in names:
            assert {"wait_agent", "send_input", "close_agent", test.MODEL_TOOL} <= names
            items = self.parent({key: json.loads(value) for key, value in outputs.items()})
        else:
            assert names == {test.MODEL_TOOL}
            assert "parent-only" not in json.dumps(history)
            messages = [
                item["content"][0]["text"] for item in history if item.get("role") == "user"
            ]
            items = self.worker(messages, history, outputs)
        result = {"id": str(uuid4()), "output": [dict(item, id=str(uuid4())) for item in items]}
        try:
            self.start()
            self.wfile.write(json.dumps(result).encode())
        except (BrokenPipeError, ConnectionResetError):
            # Interrupt can close the first worker's connection before we reply.
            assert items[0].get("call_id") in ("late", "blocked")

    def worker(self, messages, history, outputs):
        server = self.server
        if messages == ["stall"]:
            server.stalled.set()
            assert server.release.wait(15)
            # A discarded answer must never get as far as the MCP server.
            return [test.call("late", "must not run")]
        if messages == ["replacement"]:
            server.release.set()
            return [test.message("replaced")]
        assert messages[0] == "echo-task"
        assert server.stalled.wait(5), "The two workers must run concurrently"
        if not outputs:
            return [test.call("echo", "child only")]
        assert "child only" in json.dumps(outputs["echo"])
        if messages == ["echo-task"]:
            return [test.message("child answer")]
        assert messages == ["echo-task", "follow up"] and "child answer" in json.dumps(history)
        return [test.message("followed up")]

    def parent(self, outputs):
        if not outputs:
            return [
                call("a", "spawn_agent", message="stall"),
                call("b", "spawn_agent", message="echo-task"),
                call("bad", "spawn_agent", message="blocked", fork_context=True),
            ]
        a, b = (outputs[key]["agent_id"] for key in ("a", "b"))
        assert UUID(a) != UUID(b) and "error" in outputs["bad"]
        if "timeout" not in outputs:
            return [
                call("timeout", "wait_agent", targets=[a], timeout_ms=10),
                call("ready", "wait_agent", targets=[a, b], timeout_ms=5000),
            ]
        assert outputs["timeout"] == {"status": {}, "timed_out": True}
        assert outputs["ready"]["status"] == {b: {"completed": "child answer"}}
        if "replace" not in outputs:
            return [
                call("replace", "send_input", target=a, message="replacement", interrupt=True),
                call("follow", "send_input", target=b, message="follow up"),
                call("first", "wait_agent", targets=[a], timeout_ms=5000),
                call("second", "wait_agent", targets=[b], timeout_ms=5000),
            ]
        assert UUID(outputs["replace"]["submission_id"]) != UUID(outputs["follow"]["submission_id"])
        assert outputs["first"]["status"] == {a: {"completed": "replaced"}}
        assert outputs["second"]["status"] == {b: {"completed": "followed up"}}
        if "closed" not in outputs:
            return [
                call("closed", "close_agent", target=a),
                call("missing", "wait_agent", targets=[a]),
                call("invalid", "send_input", target=a, message="too late"),
            ]
        assert outputs["closed"]["previous_status"] == {"completed": "replaced"}
        assert outputs["missing"]["status"] == {a: "not_found"} and "error" in outputs["invalid"]
        return [test.message("synthesized")]


class Limits(Agents):
    def worker(self, messages, history, outputs):
        self.server.ready.wait(timeout=5)
        assert self.server.release.wait(15)
        return [test.call("late", "canceled")]

    def parent(self, outputs):
        if not outputs:
            return [call(str(i), "spawn_agent", message=f"child {i}") for i in range(5)]
        ids = [outputs[str(i)]["agent_id"] for i in range(4)]
        assert len(set(ids)) == 4 and "error" in outputs["4"]
        self.server.ready.wait(timeout=5)
        self.server.stalled.set()
        return [call("blocked", "wait_agent", targets=ids)]


def check_parent_interrupt():
    with test.fixture() as server, TemporaryFile() as trace:
        server.RequestHandlerClass = Limits
        server.ready = Barrier(5)
        with (
            test.host(server, extra_env={"CODEX_SUBAGENTS": "1"}, hook_trace=trace) as url,
            session(url) as client,
        ):
            tid = start(client, expect_ephemeral=True)
            client.turn(tid, "parent-only", stall=server.stalled)
            # All workers must exit while the model is still blocking. The
            # parent socket remains live, so every SessionEnd is a child.
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                events = os.pread(trace.fileno(), 65536, 0)
                if events.count(b"hook SessionEnd") == 4:
                    assert events.count(b"hook Interrupt") == 5
                    break
                time.sleep(0.01)
            else:
                raise AssertionError("Child sessions survived the parent interrupt")
            server.release.set()


def main():
    check_parent_interrupt()
    with test.fixture() as server:
        server.RequestHandlerClass = Agents
        with (
            test.host(server, extra_env={"CODEX_SUBAGENTS": "1"}) as url,
            session(url) as client,
        ):
            tid = start(client, expect_ephemeral=True)
            turn = client.turn(tid, "parent-only", "synthesized")
            items = {i["id"]: i for i in turn["items"] if i["type"] == "collabAgentToolCall"}
            assert len(items) == 12
            for key, item in items.items():
                assert item["senderThreadId"] == tid
                assert item["status"] == ("failed" if key in ("invalid", "bad") else "completed")
            assert items["closed"]["receiverThreadIds"] == items["a"]["receiverThreadIds"]
            assert items["first"]["tool"] == "wait" and items["follow"]["tool"] == "sendInput"
            assert "child only" not in json.dumps(turn) and "echo-task" not in json.dumps(turn)
            calls = [r["params"] for r in server.mcp_requests if r["method"] == "tools/call"]
            assert len(calls) == 1 and calls[0]["arguments"] == {"text": "child only"}
    print("Wasmer concurrent subagents, MCP, timeout, interrupt and follow-up checks passed")


if __name__ == "__main__":
    main()
