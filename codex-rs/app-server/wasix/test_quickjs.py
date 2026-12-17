"""Exercise the embedded provider in a packaged WASIX app, entirely on loopback."""

import json
import time
from tempfile import TemporaryDirectory

import test
import test_heartbeat as scheduler
from test_resume import session, start


TOOLS = {"run_js", "list_executions", "get_artifact", "list_artifacts", "east__echo"}
POLICY = """
package mcp.wasi
default allow := false
allow if { input.capability in {"run_js", "get_execution", "list_executions", "artifact"} }
allow if { input.capability == "mcp_tools"; input.operation == "list_servers" }
allow if { input.capability == "mcp_tools"; input.operation == "list_tools"; input.server_name == "east" }
allow if {
    input.capability == "mcp_tools"
    input.operation == "mcp_call_tool"
    input.server == "east"
    input.tool == "echo"
}
allow if {
    input.capability == "mcp_proxy"
    input.server == "east"
    input.method in {"tools/list", "tools/call"}
    object.get(input, "name", "echo") == "echo"
}
"""


class QuickJsFixture(test.Mock):
    samples = [
        [
            test.call("disabled", "do not call", "mcp__quickjs__get_execution"),
            {
                "type": "function_call",
                "call_id": "js",
                "name": "mcp__quickjs__run_js",
                "arguments": json.dumps({"code": """
                    const [server] = mcp.servers;
                    const echo = mcp.listTools(server).find(t => t.name === 'echo');
                    const answer = await mcp.callTool(server, echo.name, {text: 'model'});
                    console.log(answer.content[0].text + '-' + total);
                """}),
            },
        ],
        [test.message("done")],
    ]

    def do_DELETE(self):
        assert self.headers["Authorization"] == "Bearer mcp-test"
        assert self.headers["Mcp-Session-Id"] == "session-test"
        self.server.mcp_requests.append({"method": "DELETE"})
        self.send_response(204)
        self.end_headers()


def call(client, tid, tool, **arguments):
    params = {"threadId": tid, "server": "quickjs", "tool": tool, "arguments": arguments}
    result = client.rpc("mcpServer/tool/call", params, "McpServerToolCallResponse")
    assert not result.get("isError"), result
    return result["content"]


def read(client, tid, tool, **arguments):
    return json.loads(call(client, tid, tool, **arguments)[0]["text"])


def local(base):
    return {
        "CODEX_MCP_PROVIDER": "quickjs",
        "MCP_TOOLS": "run_js",
        "MCP_JS_FS": "read",
        "MCP_JS_FETCH": base,
    }


def check_local(server):
    # Mount the Codex volume and set ambient guest options. Neither should be
    # inherited by the embedded engine. This provider has no MCP_URL or token.
    with TemporaryDirectory() as volume, test.host(server, volume, provider=local) as url:
        with session(url) as client:
            tid = start(client)
            code = "console.log(typeof fs, typeof fetch, typeof mcp, typeof process)"
            run = read(client, tid, "run_js", code=code)
            assert run["output"] == "undefined undefined undefined undefined", run
            assert not server.mcp_requests


def managed(base):
    return {
        "CODEX_MCP_PROVIDER": "quickjs",
        "MCP_TOOLS": ",".join(sorted(TOOLS)),
        "MCP_JS_INIT_SCRIPT": "globalThis.base = 6;",
        "MCP_JS_PRE_RUN_SCRIPT": "globalThis.total = base * 7;",
        "MCP_JS_POLICY": POLICY,
        "MCP_JS_SERVERS": json.dumps([{
            "name": "east",
            "transport": "http",
            "url": base + "/mcp",
            "bearer_token": "mcp-test",
        }]),
    }


def check_managed(server):
    with test.host(server, provider=managed) as url, session(url) as client:
        status = client.rpc("mcpServerStatus/list", {}, "ListMcpServerStatusResponse")
        [row] = status["data"]
        assert row["name"] == "quickjs" and set(row["tools"]) == TOOLS, status
        tid = start(client, expect_ephemeral=True)
        code = """
            const result: number = total;
            console.log(result);
            artifact('answer', 'text/plain', String(result));
        """
        run = read(client, tid, "run_js", code=code)
        assert run["output"] == "42", run
        assert call(client, tid, "get_artifact", key="answer")[1]["text"] == "42"
        history = read(client, tid, "list_executions")["executions"]
        assert [row["execution_id"] for row in history] == [run["execution_id"]]
        with session(url) as peer:
            other = start(peer, expect_ephemeral=True)
            assert read(peer, other, "list_executions") == {"executions": []}
            assert read(peer, other, "list_artifacts") == {"artifacts": []}

        for name in ("get_execution", "east__hidden"):
            params = {"threadId": tid, "server": "quickjs", "tool": name}
            assert client.rpc("mcpServer/tool/call", params) == -32602
        denied = read(client, tid, "run_js", code="await mcp.callTool('east','hidden',{})")
        assert "denied" in denied["error"].lower(), denied
        assert call(client, tid, "east__echo", text="direct")[0]["text"] == "direct"
        client.turn(tid, "Run a tool", "done", calls=("js",), tool=("quickjs", "run_js"))

        assert len(server.samples) == 2
        tools = {tool["name"] for tool in server.samples[0]["tools"]}
        assert tools == {"mcp__quickjs__" + name for name in TOOLS}, tools
        outputs = {
            item["call_id"]: json.dumps(item["output"])
            for item in server.samples[-1]["input"]
            if item["type"] == "function_call_output"
        }
        assert "unavailable" in outputs["disabled"] and "model-42" in outputs["js"], outputs
        for value in ("mcp-test", "session-test", test.TEST_TOKEN):
            assert value not in json.dumps([status, server.samples])
        requests = server.mcp_requests
        calls = [r["params"] for r in requests if r["method"] == "tools/call"]
        assert calls == [
            {"name": "echo", "arguments": {"text": text}} for text in ("direct", "model")
        ], calls
        methods = [r["method"] for r in requests]
        assert methods.count("initialize") == methods.count("DELETE"), methods


def check_scheduled(server):
    options = {"heartbeat_token": scheduler.TOKEN, "provider": managed}
    with TemporaryDirectory() as volume, test.host(server, volume, **options) as url:
        with session(url) as client:
            tid = start(client)
            scheduler.heartbeat(
                client, "set", tid, instructions="Run a tool", rrule="FREQ=DAILY",
                startAt=int(time.time()) // 60 * 60,
            )
            assert scheduler.tick(url) == 200
            status = scheduler.heartbeat(client, "get", tid)["lastRun"]
            assert status["status"] == "completed", status
            assert "model-42" in json.dumps(server.samples[-1]["input"])
            # The scheduled worker has its own execution history.
            assert read(client, tid, "list_executions") == {"executions": []}
            assert scheduler.tick(url) == 200
            assert sum(r["method"] == "tools/call" for r in server.mcp_requests) == 1


if __name__ == "__main__":
    with test.fixture(QuickJsFixture) as server:
        check_local(server)
        check_managed(server)
    with test.fixture(QuickJsFixture) as server:
        check_scheduled(server)
    print("Wasmer embedded QuickJS, isolation, model calls, heartbeats and downstream MCP checks passed")
