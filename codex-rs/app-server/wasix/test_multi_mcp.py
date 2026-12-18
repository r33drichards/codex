"""Exercise separate catalogs, credentials and transport sessions in one WASIX app."""

import json
import secrets

import test
from test_resume import session

LEGACY_ENV = ("MCP_URL", "MCP_TOKEN", "MCP_TOOLS")
VERSIONS = {"left": "2025-06-18", "right": "2026-07-28"}
BEARERS = {name: secrets.token_hex(24) for name in VERSIONS}


class Multi(test.Mock):
    def reply(self, value, session_id=None):
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        if session_id:
            self.send_header("Mcp-Session-Id", session_id)
        self.end_headers()
        self.wfile.write(json.dumps(value).encode())

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path == "/responses":
            assert self.headers["Authorization"] == "Bearer model-test"
            assert "Mcp-Session-Id" not in self.headers
            assert all(token not in json.dumps(body) for token in BEARERS.values())
            self.server.samples.append(body)
            if len(self.server.samples) == 1:
                items = [test.call(name, name, f"mcp__{name}__echo") for name in VERSIONS]
            else:
                items = [test.message("both called")]
            output = [dict(item, id=f"item-{i}") for i, item in enumerate(items)]
            return self.reply({"id": f"response-{len(self.server.samples)}", "output": output})

        name = self.path[1:]
        version = VERSIONS[name]
        assert self.headers["Authorization"] == "Bearer " + BEARERS[name]
        method = body["method"]
        modern = name == "right"
        if method != "initialize":
            assert self.headers["MCP-Protocol-Version"] == version
        if modern:
            assert "Mcp-Session-Id" not in self.headers
            assert self.headers["Mcp-Method"] == method
            assert body["params"]["_meta"]["io.modelcontextprotocol/protocolVersion"] == version
        elif method != "initialize":
            assert self.headers["Mcp-Session-Id"] == "left-session"
        if method == "server/discover":
            assert modern
            result = {"supportedVersions": [version], "capabilities": {"tools": {}}}
        elif method == "initialize":
            assert not modern
            result = {"protocolVersion": version, "capabilities": {"tools": {}}}
        elif method == "notifications/initialized":
            self.send_response(202)
            self.end_headers()
            return
        elif method == "tools/list":
            page = body["params"].get("cursor")
            if page:
                assert page == f"next-{name}"
            names = ["echo"] if page else ["secret", "left-only"]
            result = {"tools": [{"name": n, "inputSchema": {"type": "object"}} for n in names]}
            if not page:
                result["nextCursor"] = f"next-{name}"
        else:
            assert method == "tools/call" and body["params"]["name"] == "echo"
            if modern:
                assert self.headers["Mcp-Name"] == "echo"
            text = body["params"]["arguments"]["text"]
            self.server.mcp_requests.append((name, text))
            result = {"content": [{"type": "text", "text": f"{name} got {text}"}]}
        if modern:
            result["resultType"] = "complete"
        self.reply(
            {"jsonrpc": "2.0", "id": body["id"], "result": result},
            "left-session" if method == "initialize" else None,
        )


def check(server, client):
    status = client.rpc("mcpServerStatus/list", {}, "ListMcpServerStatusResponse")
    assert [(s["name"], sorted(s["tools"])) for s in status["data"]] == [
        ("left", ["echo", "left-only"]),
        ("right", ["echo"]),
    ]
    assert all(token not in json.dumps(status) for token in BEARERS.values())
    tid = client.rpc("thread/start", {}, "ThreadStartResponse")["thread"]["id"]
    params = {"threadId": tid, "arguments": {"text": "direct"}}
    for name, tool in (("left", "secret"), ("right", "left-only"), ("missing", "echo")):
        assert client.rpc("mcpServer/tool/call", {**params, "server": name, "tool": tool}) == -32602
    for name in VERSIONS:
        result = client.rpc(
            "mcpServer/tool/call",
            {**params, "server": name, "tool": "echo"},
            "McpServerToolCallResponse",
        )
        assert result["content"][0]["text"] == f"{name} got direct"

    client.rpc(
        "turn/start",
        {"threadId": tid, "input": [{"type": "text", "text": "Use both tools"}]},
        "TurnStartResponse",
    )
    while True:
        message = client.receive()
        if message["method"] == "turn/completed":
            test.validator("TurnCompletedNotification").validate(message["params"])
            turn = message["params"]["turn"]
            assert turn["status"] == "completed"
            calls = [item for item in turn["items"] if item["type"] == "mcpToolCall"]
            assert [(c["server"], c["tool"]) for c in calls] == [
                ("left", "echo"),
                ("right", "echo"),
            ]
            break
    assert server.mcp_requests == [
        ("left", "direct"),
        ("right", "direct"),
        ("left", "left"),
        ("right", "right"),
    ]
    assert len(server.samples) == 2
    tools = {t["name"] for t in server.samples[0]["tools"] if t["name"].startswith("mcp__")}
    assert tools == {"mcp__left__echo", "mcp__left__left_only", "mcp__right__echo"}
    for name in VERSIONS:
        assert f"{name} got {name}" in json.dumps(server.samples[1]["input"])


def main():
    with test.fixture() as server:
        server.RequestHandlerClass = Multi
        servers = {}
        env = {}
        for name, version in VERSIONS.items():
            variable = f"MCP_TOKEN_{name.upper()}"
            env[variable] = BEARERS[name]
            servers[name] = {
                "url": f"http://127.0.0.1:{server.server_port}/{name}",
                "tokenEnv": variable,
                "protocolVersion": version,
                "tools": ["echo", "left-only"] if name == "left" else ["echo"],
            }
        env["MCP_SERVERS"] = json.dumps(servers)
        with test.host(server, extra_env=env, remove_env=LEGACY_ENV) as url, session(url) as client:
            check(server, client)
        for env in ({}, {"MCP_SERVERS": "{}"}):
            with (
                test.host(server, extra_env=env, remove_env=LEGACY_ENV) as url,
                session(url) as client,
            ):
                result = client.rpc("mcpServerStatus/list", {}, "ListMcpServerStatusResponse")
                assert result["data"] == []
    print("Wasmer multi-server MCP routing, session isolation and empty catalog checks passed")


if __name__ == "__main__":
    main()
