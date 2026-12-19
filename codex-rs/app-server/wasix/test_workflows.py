"""Exercise durable management, steering, persistent children and OAuth on loopback."""

import json
from base64 import urlsafe_b64encode
from hashlib import sha256
from tempfile import TemporaryDirectory
from urllib.parse import parse_qs, urlparse
from urllib.request import urlopen
from uuid import uuid4

import test
from test_agents import Agents, call
from test_resume import session, start


class Steer(test.Mock):
    def respond(self, step):
        if step == 1:
            self.server.stalled.set()
            assert self.server.release.wait(15)
        text = self.server.samples[-1]["input"][-1]["content"][0]["text"]
        self.start()
        item = dict(test.message("answer " + text), id=str(uuid4()))
        self.wfile.write(json.dumps({"id": str(uuid4()), "output": [item]}).encode())


def threads():
    with test.fixture() as server, TemporaryDirectory() as volume:
        server.RequestHandlerClass = Steer
        with test.host(server, volume) as url, session(url) as c:
            tid = start(c)
            p = {"threadId": tid, "input": [{"type": "text", "text": "original"}]}
            turn = c.rpc("turn/start", p, "TurnStartResponse")["turn"]["id"]
            assert c.receive()["method"] == "turn/started"
            assert server.stalled.wait(10)
            p["input"][0]["text"] = "redirect"
            assert c.rpc("turn/steer", dict(p, expectedTurnId="wrong")) == -32602
            reply = c.rpc("turn/steer", dict(p, expectedTurnId=turn), "TurnSteerResponse")
            assert reply["turnId"] == turn
            server.release.set()
            while (event := c.receive())["method"] != "turn/completed":
                pass
            done = event["params"]["turn"]
            assert done["status"] == "completed" and done["id"] == turn
            assert done["items"][-1]["text"] == "answer redirect"
            second = c.turn(tid, "second", "answer second")
            assert c.rpc("thread/list", {"searchTerm": "ORIG"}, "ThreadListResponse")["data"][0]["id"] == tid
            rid = c.send("thread/search", {"searchTerm": "redirect"})
            reply = c.receive()
            assert reply["id"] == rid
            hits = reply["result"]
            assert hits["data"][0]["thread"]["id"] == tid
            with session(url) as peer:
                fork = peer.rpc("thread/fork", {"threadId": tid}, "ThreadForkResponse")["thread"]
                assert fork["id"] != tid and len(fork["turns"]) == 2
                page = peer.rpc("thread/list", {"limit": 1}, "ThreadListResponse")
                more = peer.rpc("thread/list", {"cursor": page["nextCursor"]}, "ThreadListResponse")
                assert len(more["data"]) == 1 and more["data"] != page["data"]
            c.rpc("thread/revert", {"threadId": tid, "beforeTurnId": second["id"]}, "ThreadRevertResponse")
            notice = c.receive()
            assert notice["method"] == "thread/reverted" and notice["params"]["threadId"] == tid
            test.validator("ThreadRevertedNotification").validate(notice["params"])
            c.turn(tid, "replacement", "answer replacement")
            assert "second" not in json.dumps(server.samples[-1]["input"])
            c.rpc("thread/archive", {"threadId": tid}, "ThreadArchiveResponse")
            notice = c.receive()
            assert notice["method"] == "thread/archived" and notice["params"]["threadId"] == tid
            test.validator("ThreadArchivedNotification").validate(notice["params"])
        with test.host(server, volume) as url, session(url) as c:
            assert c.rpc("thread/resume", {"threadId": tid}) == -32602
            assert c.rpc("thread/list", {"archived": True}, "ThreadListResponse")["data"][0]["id"] == tid
            c.rpc("thread/unarchive", {"threadId": tid}, "ThreadUnarchiveResponse")
            notice = c.receive()
            assert notice["method"] == "thread/unarchived" and notice["params"]["threadId"] == tid
            test.validator("ThreadUnarchivedNotification").validate(notice["params"])
            saved = c.rpc("thread/resume", {"threadId": tid}, "ThreadResumeResponse")["thread"]
            assert len(saved["turns"]) == 2
            assert "redirect" in json.dumps(saved["turns"][0])
            with session(url) as peer:
                original = peer.rpc("thread/resume", {"threadId": fork["id"]}, "ThreadResumeResponse")
                assert original["thread"]["turns"][1]["id"] == second["id"]
                rid = peer.send("thread/rollback", {"threadId": fork["id"], "numTurns": 1})
                reply = peer.receive()
                assert reply["id"] == rid and len(reply["result"]["thread"]["turns"]) == 1


class Children(Agents):
    def parent(self, outputs):
        if "spawn" not in outputs:
            return [call("spawn", "spawn_agent", message="first")]
        child = outputs["spawn"]["agent_id"]
        if "wait" not in outputs:
            return [call("wait", "wait_agent", targets=[child])]
        if not self.server.release.is_set():
            assert "first answer" in json.dumps(outputs["wait"])
            return [test.message("saved")]
        if "resume" not in outputs:
            return [call("list", "list_agents"), call("resume", "resume_agent", target=child)]
        assert child in outputs["list"]["agent_ids"]
        if "follow" not in outputs:
            return [call("follow", "send_input", target=child, message="again"),
                    call("done", "wait_agent", targets=[child])]
        assert "second answer" in json.dumps(outputs["done"])
        return [test.message("restored")]

    def worker(self, messages, history, outputs):
        if messages == ["first"]:
            return [test.message("first answer")]
        assert messages == ["first", "again"] and "first answer" in json.dumps(history)
        return [test.message("second answer")]


def children():
    env = {"CODEX_SUBAGENTS": "1", "CODEX_PERSISTENT_SUBAGENTS": "1"}
    with test.fixture() as server, TemporaryDirectory() as volume:
        server.RequestHandlerClass = Children
        with test.host(server, volume, extra_env=env) as url, session(url) as c:
            tid = start(c)
            c.turn(tid, "delegate", "saved")
            assert len(c.rpc("thread/list", {}, "ThreadListResponse")["data"]) == 1
        server.release.set()
        with test.host(server, volume, extra_env=env) as url, session(url) as c:
            c.rpc("thread/resume", {"threadId": tid}, "ThreadResumeResponse")
            c.turn(tid, "continue", "restored")


class Resources(test.Mock):
    def do_POST(self):
        if self.path != "/token":
            return super().do_POST()
        form = parse_qs(self.rfile.read(int(self.headers["Content-Length"])).decode())
        if form["grant_type"] == ["authorization_code"]:
            challenge = urlsafe_b64encode(sha256(form["code_verifier"][0].encode()).digest())
            assert challenge.decode().rstrip("=") == self.server.challenge
            assert form["code"] == ["fixture"]
        else:
            assert form["grant_type"] == ["client_credentials"]
            assert form["client_secret"] == ["secret"]
        self.start()
        self.wfile.write(b'{"token_type":"Bearer","access_token":"mcp-test","expires_in":3600}')

    def mcp(self, body):
        if not body["method"].startswith("resources/"):
            return super().mcp(body)
        assert self.headers["Authorization"] == "Bearer mcp-test"
        if body["method"] == "resources/list":
            result = {"resources": [{"name": name, "uri": "demo://" + name} for name in ("ok", "hidden")]}
        else:
            assert body["params"]["uri"] == "demo://ok"
            result = {"contents": [{"uri": "demo://ok", "text": "hello"}]}
        self.start()
        self.wfile.write(json.dumps({"jsonrpc": "2.0", "id": body["id"], "result": result}).encode())


def resources():
    with test.fixture() as server:
        server.RequestHandlerClass = Resources
        base = f"http://127.0.0.1:{server.server_port}"
        oauth = {"tokenUrl": base + "/token", "clientId": "test"}
        servers = {
            "service": {"url": base + "/mcp", "resources": ["demo://ok"],
                        "oauth": dict(oauth, clientSecretEnv="MCP_OAUTH_SECRET_TEST")},
            "user": {"url": base + "/mcp", "resources": ["demo://ok"],
                     "oauth": dict(oauth, authorizationUrl=base + "/authorize",
                                   redirectUri="http://localhost/mcp/oauth/callback")},
        }
        env = {"MCP_SERVERS": json.dumps(servers), "MCP_OAUTH_SECRET_TEST": "secret"}
        with test.host(server, extra_env=env, remove_env=("MCP_URL", "MCP_TOOLS", "MCP_TOKEN")) as url, session(url) as c:
            login = c.rpc("mcpServer/oauth/login", {"name": "user"}, "McpServerOauthLoginResponse")
            query = parse_qs(urlparse(login["authorizationUrl"]).query)
            server.challenge = query["code_challenge"][0]
            callback = url.replace("ws:", "http:") + "mcp/oauth/callback?code=fixture&state=" + query["state"][0]
            with urlopen(callback, timeout=5) as response:
                assert response.status == 200
            event = c.receive()
            assert event["method"] == "mcpServer/oauthLogin/completed" and event["params"]["success"]
            status = c.rpc("mcpServerStatus/list", {}, "ListMcpServerStatusResponse")
            assert len(status["data"]) == 2
            for entry in status["data"]:
                assert entry["authStatus"] == "oAuth" and len(entry["resources"]) == 1
                params = {"server": entry["name"], "uri": "demo://ok"}
                reply = c.rpc("mcpServer/resource/read", params, "McpResourceReadResponse")
                assert reply["contents"][0]["text"] == "hello"
                assert c.rpc("mcpServer/resource/read", dict(params, uri="demo://hidden")) == -32602


if __name__ == "__main__":
    threads()
    children()
    resources()
    print("Thread management, steering, durable children and OAuth resource checks passed")
