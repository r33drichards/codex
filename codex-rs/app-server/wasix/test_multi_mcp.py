"""Exercise separate catalogs, credentials and transport sessions in one WASIX app."""

import json
import secrets
from pathlib import Path
from tempfile import TemporaryDirectory

import test
from websockets.sync.client import connect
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
        if name == "docs":
            version = VERSIONS["left"]
            assert "Authorization" not in self.headers
        else:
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
            result = {"protocolVersion": version, "capabilities": {"tools": {}},
                      "serverInfo": {"name": name, "version": "1.0"}}
        elif method == "notifications/initialized":
            self.send_response(202)
            self.end_headers()
            return
        elif method == "tools/list":
            if name == "right" and getattr(self.server, "outage", False):
                self.send_error(503, "private upstream detail")
                return
            page = body["params"].get("cursor")
            if page:
                assert page == f"next-{name}"
            names = ["echo"] if page else ["secret", "left-only"]
            result = {"tools": [{"name": n, "inputSchema": {"type": "object"}} for n in names]}
            if page:
                result["tools"][0]["_meta"] = {"connector_id": "example"}
            else:
                result["_meta"] = {"catalog": name}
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
    method = "mcpServerStatus/list"
    schema = "ListMcpServerStatusResponse"
    page = client.rpc(method, {"limit": 1}, schema)
    assert page["data"] == status["data"][:1] and page["nextCursor"]
    entry = page["data"][0]
    assert entry["runtimeStatus"] == "connected" and entry["serverInfo"]["name"] == "left"
    assert entry["httpOrigin"] == f"http://127.0.0.1:{server.server_port}"
    assert entry["httpUrl"] is None and entry["pluginId"] is None
    assert entry["serverCapabilities"] == {"tools": {}} and entry["toolListMeta"]["catalog"] == "left"
    page = client.rpc(method, {"cursor": page["nextCursor"]}, schema)
    assert page == {"data": status["data"][1:], "nextCursor": None}
    filtered = client.rpc(
        method, {"serverName": "left", "detail": "toolsAndAuthOnly", "connectorId": "example"}, schema
    )
    assert [list(s["tools"]) for s in filtered["data"]] == [["echo"]]
    assert client.rpc(method, {"cursor": "3"}) == -32602
    assert client.rpc(method, {"environmentId": "local"}) == -32602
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


def reload_servers(client, names):
    # The native reload request omits params, so there is no generated Params schema.
    request_id = client.send("config/mcpServer/reload", {})
    reply = client.receive()
    assert reply.get("id") == request_id and reply["result"] == {}
    test.validator("McpServerRefreshResponse").validate(reply["result"])
    for name in names:
        event = client.receive()
        assert event["method"] == "mcpServer/startupStatus/updated"
        test.validator("McpServerStatusUpdatedNotification").validate(event["params"])
        assert event["params"]["name"] == name and event["params"]["status"] == "ready"


def check_reload(server, env, servers):
    with TemporaryDirectory() as root:
        path = Path(root, "servers.json")
        path.write_text(json.dumps({"left": servers["left"]}))
        plugin = Path(root, "plugins", "docs")
        (plugin / ".codex-plugin").mkdir(parents=True)
        (plugin / ".codex-plugin/plugin.json").write_text('{"name":"docs","version":"1.0.0"}')
        docs = {"url": f"http://127.0.0.1:{server.server_port}/docs", "tools": ["echo"]}
        (plugin / ".mcp.json").write_text(json.dumps({"mcpServers": {"docs": docs}}))
        config = {k: v for k, v in env.items() if k != "MCP_SERVERS"}
        config.update(
            MCP_SERVERS_FILE="/extensions/servers.json",
            CODEX_PLUGIN_MCP="1",
            CODEX_EXTENSION_MANAGEMENT="1",
        )
        with (
            test.host(server, extensions=root, extra_env=config, remove_env=LEGACY_ENV) as url,
            session(url) as client,
        ):
            def inventory():
                reply = client.rpc("mcpServerStatus/list", {}, "ListMcpServerStatusResponse")
                return [(s["name"], s["pluginId"]) for s in reply["data"]]

            previous = [("docs", "docs@wasix"), ("left", None)]
            assert inventory() == previous
            tid = client.rpc("thread/start", {}, "ThreadStartResponse")["thread"]["id"]
            call = {"threadId": tid, "server": "docs", "tool": "echo", "arguments": {"text": "demo"}}
            result = client.rpc("mcpServer/tool/call", call, "McpServerToolCallResponse")
            assert result["content"][0]["text"] == "docs got demo"
            assert client.rpc("config/mcpServer/reload", {"servers": {}}) == -32602
            for invalid in ("{", json.dumps({"docs": servers["left"]})):
                path.write_text(invalid)
                assert client.rpc("config/mcpServer/reload", {}) == -32000
                assert inventory() == previous
            path.write_text(json.dumps({"right": servers["right"]}))
            reload_servers(client, ["docs", "right"])
            assert inventory() == [("docs", "docs@wasix"), ("right", None)]
            client.rpc("plugin/uninstall", {"pluginId": "docs@wasix"}, "PluginUninstallResponse")
            assert client.receive()["method"] == "skills/changed"
            assert inventory() == [("right", None)]
            assert client.rpc("mcpServer/tool/call", call) == -32602


def check_outage(server, env):
    with TemporaryDirectory() as volume:
        queue = Path(volume) / "codex-threads-v1" / "webhook-dead-letter-v1"
        queue.mkdir(parents=True)
        (queue / "pending").touch()
        with test.host(server, volume, extra_env=env, remove_env=LEGACY_ENV) as url:
            headers = {"Authorization": "Bearer " + test.TEST_TOKEN}
            with connect(url, additional_headers=headers) as ws:
                client = test.Session(ws)
                query = {"op": "list", "path": queue.name}
                assert client.rpc("db/query", query) == -32600
                info = {"clientInfo": {"name": "watch", "version": "1"}}
                server.outage = True
                try:
                    client.send("initialize", info)
                    degraded = client.receive()["result"]["degraded"]
                    assert degraded["allowedMethods"] == ["db/query"]
                    message = degraded["mcpError"]
                    assert "server right: tools/list: MCP HTTP error 503" in message
                    assert "private upstream detail" not in message
                    assert all(token not in message for token in BEARERS.values())
                    assert client.rpc("thread/start", {}) == -32600
                    client.send("db/query", query)
                    entries = client.receive()["result"]["entries"]
                    assert [e["path"] for e in entries] == [queue.name + "/pending"]
                finally:
                    server.outage = False
                client.rpc("initialize", info, "InitializeResponse")
                status = client.rpc("mcpServerStatus/list", {}, "ListMcpServerStatusResponse")
                assert len(status["data"]) == 2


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
        check_reload(server, env, servers)
        check_outage(server, env)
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
