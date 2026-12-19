"""Test default QuickJS execution and runtime opt-out in the same WASIX binary."""

import json
import time
from tempfile import TemporaryFile

import test
from test_resume import session, start

# All guest programs are executed inside the app server. The only HTTP fixture
# supplies synthetic model responses and the existing allowlisted echo tool.
PIPE_SCRIPT = """
    const ws = await codex.open();
    const rpc = async (id, method, params) => {
        await ws.send(JSON.stringify({id, method, params}));
        while (true) {
            const frame = JSON.parse(await ws.recv(4000));
            if (frame.id === id) return frame;
        }
    };
    const init = await rpc(1, "initialize", {capabilities: {optOutNotificationMethods: ["thread/started"]}});
    const started = await rpc(2, "thread/start", {});
    const status = await rpc(3, "mcpServerStatus/list", {});
    await ws.close();
    console.log(JSON.stringify({
        agent: init.result.userAgent,
        ephemeral: started.result.thread.ephemeral,
        servers: status.result.data.map(server => server.name),
    }));
"""
SCRIPTS = {
    "pipe": PIPE_SCRIPT,
    "pipe-off": PIPE_SCRIPT,
    "standalone": "const n: number = await Promise.resolve(6); console.log(n * 7)",
    "oversize": " " * (32 * 1024 + 1),
    "interrupt": """
        try {
            await mcp.callTool('host', 'mcp__remote__echo', {text:'pending'});
        } catch {}
        await mcp.callTool('host', 'mcp__remote__echo', {text:'after cancellation'});
    """,
    "disabled": "console.log('unexpected execution')",
    "bridge": """
        const names = mcp.listTools('host').map(tool => tool.name);
        const first = await mcp.callTool('host', names[0], {text:'from js'});
        const reply = await mcp.callTool('host', names[0], {
            text: first.content[0].text.toUpperCase()
        });
        globalThis.testMarker = true;
        console.log(JSON.stringify({
            answer: await Promise.resolve(6 * 7),
            echo: reply.content[0].text,
            names,
            env: Object.keys(globalThis.process?.env ?? {}),
            spawn: typeof globalThis.process?.spawn,
            fetch: typeof fetch,
            fs: typeof fs
        }));
    """,
    "blocked": "await mcp.callTool('host', 'mcp__remote__hidden', {text:'blocked'})",
    "timeout": "for (;;) {}",
    "recovery": "console.log(typeof globalThis.testMarker, 21 * 2)",
}


class QuickJsModel(test.Mock):
    def mcp(self, body):
        if (
            body["method"] == "tools/call"
            and body["params"]["arguments"]["text"] == "pending"
        ):
            self.server.mcp_requests.append(body)
            self.server.stalled.set()
            assert self.server.release.wait(10)
            return
        super().mcp(body)

    def respond(self, step):
        last = self.server.samples[-1]["input"][-1]
        if last.get("type") == "function_call_output":
            item = test.message("done")
        else:
            label = last["content"][0]["text"]
            item = {
                "type": "function_call",
                "name": "run_js",
                "call_id": f"js_{label}",
                "arguments": json.dumps({"code": SCRIPTS[label]}),
            }
        self.start()
        self.wfile.write(
            json.dumps(
                {"id": f"resp-{step}", "output": [dict(item, id=f"item-{step}")]}
            ).encode()
        )


def run(client, tid, server, label):
    index = len(server.samples)
    params = {"threadId": tid, "input": [{"type": "text", "text": label}]}
    turn = client.rpc("turn/start", params, "TurnStartResponse")["turn"]
    nested = []
    host = []
    while True:
        event = client.receive()
        method = event["method"]
        params = event["params"]
        test.validator(test.NOTIFICATIONS[method]).validate(params)
        assert params["threadId"] == tid
        if method == "turn/completed":
            assert (
                params["turn"]["id"] == turn["id"]
                and params["turn"]["status"] == "completed"
            )
            break
        if (
            method in ("item/started", "item/completed")
            and params["item"]["type"] == "dynamicToolCall"
        ):
            assert params["item"]["tool"] == "run_js"
            host.append(params["item"])
        if (
            method in ("item/started", "item/completed")
            and params["item"]["type"] == "mcpToolCall"
        ):
            assert params["turnId"] == turn["id"]
            nested.append((method, params["item"]))

    first, followup = server.samples[index:]
    tools = [tool for tool in first["tools"] if tool["name"] == "run_js"]
    if label == "disabled":
        assert not tools and not host
    else:
        assert [item["status"] for item in host] == [
            "inProgress",
            "failed" if label in ("blocked", "timeout", "oversize", "pipe-off") else "completed",
        ]
        (tool,) = tools
        assert "code" in tool["parameters"]["required"]
    result = followup["input"][-1]
    assert (
        result["type"] == "function_call_output" and result["call_id"] == f"js_{label}"
    )
    if label == "bridge":
        assert len(nested) == 4 and nested[0][1]["id"] != nested[2][1]["id"]
        for i, text in enumerate(("from js", "FROM JS")):
            (begin, started), (end, finished) = nested[2 * i : 2 * i + 2]
            assert (begin, end) == ("item/started", "item/completed")
            assert started["id"] == finished["id"]
            assert (started["status"], finished["status"]) == (
                "inProgress",
                "completed",
            )
            assert finished["server"] == "remote" and finished["tool"] == "echo"
            assert finished["arguments"] == {"text": text}
            assert finished["result"]["content"][0]["text"] == text
        assert [
            item["call_id"]
            for item in followup["input"]
            if item.get("type") == "function_call_output"
        ] == ["js_bridge"]
    else:
        assert not nested

    raw = result["output"]
    assert isinstance(raw, str)
    try:
        payload = json.loads(raw)
    except json.JSONDecodeError:
        payload = raw
    if label in ("disabled", "blocked", "timeout", "oversize", "pipe-off"):
        error = payload.get("error") if isinstance(payload, dict) else payload
        assert isinstance(error, str) and error
        return error
    assert not payload.get("error"), payload.get("error")
    return payload["output"].strip()


def check(server, trace):
    server.RequestHandlerClass = QuickJsModel
    with (
        test.host(server, remove_env=("MCP_URL", "MCP_TOOLS", "MCP_TOKEN")) as url,
        session(url) as client,
    ):
        tid = start(client, expect_ephemeral=True)
        assert run(client, tid, server, "standalone") == "42"
        # The self-pipe is opt-in: no codex global without the flag.
        assert "codex" in run(client, tid, server, "pipe-off")
        assert "32 KiB" in run(client, tid, server, "oversize")
        assert not server.mcp_requests

    with (
        test.host(server, extra_env={"CODEX_QUICKJS": "0"}) as url,
        session(url) as client,
    ):
        tid = start(client, expect_ephemeral=True)
        assert "unavailable" in run(client, tid, server, "disabled").lower()
    with (
        test.host(server, hook_trace=trace) as url,
        session(url) as client,
    ):
        tid = start(client, expect_ephemeral=True)
        status = client.rpc("mcpServerStatus/list", {}, "ListMcpServerStatusResponse")
        (only,) = status["data"]
        assert only["name"] == "remote" and list(only["tools"]) == ["echo"]
        assert json.loads(run(client, tid, server, "bridge")) == {
            "answer": 42,
            "echo": "FROM JS",
            "names": [test.MODEL_TOOL],
            "env": [],
            "spawn": "undefined",
            "fetch": "undefined",
            "fs": "undefined",
        }
        test.hook_checker(trace)(
            "SessionStart",
            "UserPromptSubmit",
            "PreToolUse",
            "PreToolUse",
            "PostToolUse",
            "PreToolUse",
            "PostToolUse",
            "PostToolUse",
            "Stop",
            "AfterAgent",
        )
        run(client, tid, server, "blocked")
        try:
            client.turn(tid, "interrupt", stall=server.stalled)
        finally:
            server.release.set()
        began = time.monotonic()
        error = run(client, tid, server, "timeout")
        assert time.monotonic() - began < 12
        assert any(
            word in error.lower()
            for word in ("timed out", "timeout", "deadline", "interrupt")
        ), error
        assert run(client, tid, server, "recovery") == "undefined 42"

    with (
        test.host(server, extra_env={"CODEX_QUICKJS_PIPE": "1"}) as url,
        session(url) as client,
    ):
        tid = start(client, expect_ephemeral=True)
        # Guest code drives a second app-server connection over the pipe:
        # initialize, start its own thread, and list MCP servers.
        assert json.loads(run(client, tid, server, "pipe")) == {
            "agent": "codex-mcp-wasix/0.1",
            "ephemeral": True,
            "servers": ["remote"],
        }

    calls = [
        request["params"]
        for request in server.mcp_requests
        if request["method"] == "tools/call"
    ]
    assert calls == [
        {"name": "echo", "arguments": {"text": "from js"}},
        {"name": "echo", "arguments": {"text": "FROM JS"}},
        {"name": "echo", "arguments": {"text": "pending"}},
    ]
    trace.seek(0)
    log = trace.read()
    assert b"from js" not in log
    for marker in (test.TEST_TOKEN, "model-test", "mcp-test", "session-test"):
        assert marker.encode() not in log and marker not in json.dumps(server.samples)


if __name__ == "__main__":
    with test.fixture() as server, TemporaryFile() as trace:
        check(server, trace)
    print(
        "Wasmer embedded QuickJS, nested MCP hooks, allowlist, timeout and recovery passed"
    )
