"""Exercise model-driven child turns, native collaboration items and cancellation."""

import json
import os
import time
from tempfile import TemporaryDirectory, TemporaryFile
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
    parent_prompt = "parent-only"
    expected_model = "fixture"

    def do_POST(self):
        if self.path != "/responses":
            return super().do_POST()
        assert self.headers["Authorization"] == "Bearer model-test"
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        assert request["model"] == self.expected_model, request["model"]
        names = {tool["name"] for tool in request["tools"]}
        history = request["input"]
        outputs = {
            item["call_id"]: item["output"]
            for item in history
            if item.get("type") == "function_call_output"
        }
        messages = [
            item["content"][0]["text"] for item in history if item.get("role") == "user"
        ]
        delegation = {"spawn_agent", "wait_agent", "send_input", "close_agent", test.MODEL_TOOL}
        if messages[0] == self.parent_prompt:
            assert delegation <= names, names
            items = self.parent({key: json.loads(value) for key, value in outputs.items()})
        else:
            if messages[0] == "leaf":
                assert names == {test.MODEL_TOOL}
            else:
                assert delegation <= names <= delegation | {"resume_agent", "list_agents"}, names
            assert self.parent_prompt not in json.dumps(history)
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
                call("bad", "spawn_agent", message="blocked", model="not-in-allowlist"),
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
        if not outputs:
            self.server.ready.wait(timeout=5)
            if messages == ["child 0"]:
                # All eight slots are occupied. The child has a fresh submission
                # quota, but must fail immediately instead of blocking on a slot.
                return [call("overflow", "spawn_agent", message="child 9")]
        else:
            assert "error" in json.loads(outputs["overflow"])
            self.server.stalled.set()
        assert self.server.release.wait(15)
        return [test.call("late", "canceled")]

    def parent(self, outputs):
        if not outputs:
            return [call(str(i), "spawn_agent", message=f"child {i}") for i in range(9)]
        ids = [outputs[str(i)]["agent_id"] for i in range(8)]
        assert len(set(ids)) == 8 and "error" in outputs["8"]
        self.server.ready.wait(timeout=5)
        return [call("blocked", "wait_agent", targets=ids)]


def check_parent_interrupt():
    with test.fixture() as server, TemporaryFile() as trace:
        server.RequestHandlerClass = Limits
        server.ready = Barrier(9)
        with test.host(server, hook_trace=trace) as url, session(url) as client:
            tid = start(client, expect_ephemeral=True)
            client.turn(tid, "parent-only", stall=server.stalled)
            # All workers must exit while the model is still blocking. The
            # parent socket remains live, so every SessionEnd is a child.
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                events = os.pread(trace.fileno(), 65536, 0)
                if events.count(b"hook SessionEnd") == 8:
                    assert events.count(b"hook Interrupt") == 9
                    break
                time.sleep(0.01)
            else:
                raise AssertionError("Child sessions survived the parent interrupt")
            server.release.set()


class Recursive(Agents):
    expected_model = "fixture-tree"

    @staticmethod
    def resume(target, outputs, expected, answer):
        if "again" not in outputs:
            return [
                call("list", "list_agents"),
                call("resume", "resume_agent", target=target),
                call("follow", "send_input", target=target, message="continue"),
                call("again", "wait_agent", targets=[target]),
            ]
        assert outputs["list"]["agent_ids"] == [target]
        assert outputs["again"]["status"] == {target: {"completed": expected}}
        return [test.message(answer)]

    def parent(self, outputs):
        if not outputs:
            return [call("child", "spawn_agent", message="branch")]
        child = outputs["child"]["agent_id"]
        if "wait" not in outputs:
            return [call("wait", "wait_agent", targets=[child])]
        assert outputs["wait"]["status"] == {child: {"completed": "branch result"}}
        if "foreign" not in outputs:
            return [call("foreign", "wait_agent", targets=[self.server.leaf])]
        assert outputs["foreign"]["status"] == {self.server.leaf: "not_found"}
        if self.server.release.is_set():
            return self.resume(child, outputs, "branch resumed", "tree resumed")
        return [test.message("tree complete")]

    def worker(self, messages, history, outputs):
        if messages[0] == "leaf":
            assert "branch" not in json.dumps(history)
            if not outputs:
                return [
                    call("denied", "spawn_agent", message="too deep"),
                    test.call("echo", "leaf only"),
                ]
            assert "unavailable" in outputs["denied"]
            assert "leaf only" in json.dumps(outputs["echo"])
            if messages == ["leaf", "continue"]:
                assert "leaf result" in json.dumps(history)
                return [test.message("leaf resumed")]
            return [test.message("leaf result")]
        assert messages[0] == "branch"
        if not outputs:
            return [call("nested", "spawn_agent", message="leaf")]
        leaf = json.loads(outputs["nested"])["agent_id"]
        self.server.leaf = leaf
        if "wait" not in outputs:
            return [call("wait", "wait_agent", targets=[leaf])]
        assert json.loads(outputs["wait"])["status"] == {leaf: {"completed": "leaf result"}}
        if messages == ["branch", "continue"]:
            results = {key: json.loads(value) for key, value in outputs.items()}
            return self.resume(leaf, results, "leaf resumed", "branch resumed")
        return [test.message("branch result")]


def check_recursive():
    # Exercise inherited thread model selection at both delegation levels.
    env = {"CODEX_AVAILABLE_MODELS": Recursive.expected_model}
    with test.fixture() as server, TemporaryDirectory() as volume:
        server.RequestHandlerClass = Recursive
        with test.host(server, volume, extra_env=env) as url, session(url) as client:
            tid = start(client, model=Recursive.expected_model)
            turn = client.turn(tid, "parent-only", "tree complete")
            assert "leaf" not in json.dumps(turn)
            calls = [r["params"] for r in server.mcp_requests if r["method"] == "tools/call"]
            assert len(calls) == 1 and calls[0]["arguments"] == {"text": "leaf only"}
        server.release.set()
        with test.host(server, volume, extra_env=env) as url, session(url) as client:
            client.rpc("thread/resume", {"threadId": tid}, "ThreadResumeResponse")
            client.turn(tid, "continue", "tree resumed")


class Forked(test.Mock):
    def do_POST(self):
        if self.path != "/responses":
            return super().do_POST()
        assert self.headers["Authorization"] == "Bearer model-test"
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        history = request["input"]
        tools = {tool["name"]: tool for tool in request["tools"]}
        messages = [
            item["content"][0]["text"] for item in history if item.get("role") == "user"
        ]
        outputs = {
            item["call_id"]: item["output"]
            for item in history
            if item.get("type") == "function_call_output"
        }
        if request["model"] == "fixture-fork":
            assert messages[:3] == ["seed", "delegate", "child task"], messages
            assert "prior answer" in json.dumps(history)
            assert "context lookup" in json.dumps(outputs["lookup"])
            assert not any(item.get("call_id") == "spawn" for item in history)
            if messages[-1] == "continue":
                assert "child answer" in json.dumps(history)
                assert "parent answer" not in json.dumps(history)
                items = [test.message("child resumed")]
            elif messages[-1] == "great-grandchild":
                assert messages[-2] == "grandchild"
                assert set(tools) == {test.MODEL_TOOL}
                items = [test.message("delegated")]
            else:
                # Test a third generation, beyond the default depth, and
                # ensure descendant forks preserve the chosen child model.
                assert "spawn_agent" in tools
                direct = messages[-1] == "child task"
                task = "grandchild" if direct else "great-grandchild"
                if "nested" not in outputs:
                    items = [call("nested", "spawn_agent", message=task, fork_context=True)]
                else:
                    target = json.loads(outputs["nested"])["agent_id"]
                    if "joined" not in outputs:
                        items = [call("joined", "wait_agent", targets=[target])]
                    else:
                        status = json.loads(outputs["joined"])["status"]
                        assert status[target]["completed"] == "delegated"
                        items = [test.message("child answer" if direct else "delegated")]
        else:
            assert request["model"] == "fixture"
            spec = tools["spawn_agent"]["parameters"]["properties"]
            assert spec["model"]["enum"] == ["fixture", "fixture-fork"]
            assert spec["fork_context"]["type"] == "boolean"
            if messages == ["seed"]:
                items = [test.message("prior answer")]
            elif "lookup" not in outputs:
                items = [test.call("lookup", "context lookup")]
            elif "spawn" not in outputs:
                items = [call("spawn", "spawn_agent", message="child task",
                              model="fixture-fork", fork_context=True)]
            else:
                child = json.loads(outputs["spawn"])["agent_id"]
                if "wait" not in outputs:
                    items = [call("wait", "wait_agent", targets=[child])]
                elif messages[-1] == "delegate":
                    assert json.loads(outputs["wait"])["status"][child]["completed"] == "child answer"
                    items = [test.message("parent answer")]
                elif "again" not in outputs:
                    items = [
                        call("restore", "resume_agent", target=child),
                        call("next", "send_input", target=child, message="continue"),
                        call("again", "wait_agent", targets=[child]),
                    ]
                else:
                    assert json.loads(outputs["again"])["status"][child]["completed"] == "child resumed"
                    items = [test.message("parent resumed")]
        self.start()
        result = {"id": str(uuid4()), "output": [dict(item, id=str(uuid4())) for item in items]}
        self.wfile.write(json.dumps(result).encode())


def check_forked():
    env = {"CODEX_AVAILABLE_MODELS": "fixture-fork", "CODEX_SUBAGENT_MAX_DEPTH": "3"}
    with test.fixture() as server, TemporaryDirectory() as volume:
        server.RequestHandlerClass = Forked
        with test.host(server, volume, extra_env=env) as url, session(url) as client:
            tid = start(client)
            client.turn(tid, "seed", "prior answer")
            turn = client.turn(tid, "delegate", "parent answer", calls=("lookup",))
            spawn = next(item for item in turn["items"] if item["id"] == "spawn")
            assert spawn["model"] == "fixture-fork"
        with test.host(server, volume, extra_env=env) as url, session(url) as client:
            client.rpc("thread/resume", {"threadId": tid}, "ThreadResumeResponse")
            client.turn(tid, "resume", "parent resumed")


class OptOut(test.Mock):
    def respond(self, step):
        request = self.server.samples[-1]
        names = {tool["name"] for tool in request["tools"]}
        delegation = {"spawn_agent", "wait_agent", "send_input", "close_agent"}
        assert not names.intersection({"resume_agent", "list_agents"})
        if self.server.disabled == "CODEX_SUBAGENTS":
            assert not names.intersection(delegation)
            probe = call("denied", "spawn_agent", message="must not run")
        else:
            assert delegation <= names
            probe = call("denied", "list_agents")
        if step == 1:
            item = probe
        else:
            assert step == 2
            output = request["input"][-1]
            assert output["call_id"] == "denied" and "unavailable" in output["output"]
            item = test.message("disabled")
        self.start()
        self.wfile.write(
            json.dumps({"id": str(uuid4()), "output": [dict(item, id=str(uuid4()))]}).encode()
        )


def check_opt_out():
    for disabled in ("CODEX_SUBAGENTS", "CODEX_PERSISTENT_SUBAGENTS"):
        with test.fixture() as server, TemporaryDirectory() as volume:
            server.RequestHandlerClass = OptOut
            server.disabled = disabled
            with test.host(server, volume, extra_env={disabled: "0"}) as url, session(url) as client:
                client.turn(start(client), "check disabled tool", "disabled")


def main():
    check_parent_interrupt()
    check_recursive()
    check_forked()
    check_opt_out()
    with test.fixture() as server:
        server.RequestHandlerClass = Agents
        with test.host(server) as url, session(url) as client:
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
