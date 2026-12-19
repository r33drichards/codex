"""Test the native server request envelopes against an MCP streaming fixture."""

import json
from queue import Queue

import jsonschema
import test
from test_resume import session

PROMPT = "mcpServer/elicitation/request"
RESOLVED = "serverRequest/resolved"


class Eliciting(test.Mock):
    def mcp(self, body):
        if body.get("method") == "initialize":
            assert body["params"]["capabilities"]["elicitation"] == {"form": {}}
        if "method" not in body:
            assert self.headers["Authorization"] == "Bearer mcp-test"
            assert self.headers["Mcp-Session-Id"] == "session-test"
            assert self.headers["MCP-Protocol-Version"] == "2025-06-18"
            self.server.answers.put(body)
            self.send_response(202)
            self.end_headers()
            return
        if body["method"] != "tools/call" or body["params"]["arguments"]["text"] != "form":
            return super().mcp(body)
        self.server.mcp_requests.append(body)
        self.start(stream=True)
        # Request IDs in opposite directions may be equal.
        form = {
            "jsonrpc": "2.0",
            "method": "elicitation/create",
            "id": body["id"],
            "params": {
                "mode": "form",
                "message": "Select a city",
                "_meta": {"codex_approval_kind": "mcp_tool_call"},
                "requestedSchema": {"type": "object", "properties": {"city": {"type": "string"}}},
            },
        }
        self.wfile.write(f"data: {json.dumps(form)}\n\n".encode())
        self.wfile.flush()
        answer = self.server.answers.get(timeout=10)
        assert answer == {
            "jsonrpc": "2.0",
            "id": body["id"],
            "result": {"action": "accept", "content": {"city": "Boston"}},
        }, answer
        result = {"content": [{"type": "text", "text": "form submitted"}]}
        done = {"jsonrpc": "2.0", "id": body["id"], "result": result}
        self.wfile.write(f"data: {json.dumps(done)}\n\n".encode())


def schema(name, value):
    path = test.SCHEMA / f"McpServerElicitationRequest{name}.json"
    jsonschema.Draft7Validator(json.loads(path.read_text())).validate(value)


def exchange(client, thread, args, action=None, *, turn=None):
    if turn is None:
        request = client.send("mcpServer/tool/call", {
            "threadId": thread, "server": "remote", "tool": "echo", "arguments": args,
        })
    prompts = set()
    count = 0
    result = None
    # Notification delivery can interleave with the call's final response.
    while result is None or prompts:
        msg = client.receive()
        method = msg.get("method")
        params = msg.get("params", {})
        if method == PROMPT:
            schema("Params", params)
            assert params["threadId"] == thread and params["turnId"] == turn
            assert params["serverName"] == "remote" and params["mode"] == "form"
            assert msg["id"] not in prompts
            prompts.add(msg["id"])
            count += 1
            if count == 1:
                assert params["_meta"] == {
                    "codex_approval_kind": "mcp_tool_call", "tool_name": "echo", "tool_params": args,
                }
                if action is None:
                    continue  # exercise timeout
                reply = {"action": action, "content": None}
            else:
                assert params["_meta"] is None and params["message"] == "Select a city"
                reply = {"action": "accept", "content": {"city": "Boston"}}
            schema("Response", reply)
            client.ws.send(json.dumps({"id": msg["id"], "result": reply}))
            # A second answer with the same id must not affect another call.
            client.ws.send(json.dumps({"id": msg["id"], "result": {"action": "accept"}}))
        elif method == RESOLVED:
            test.validator("ServerRequestResolvedNotification").validate(params)
            assert params["threadId"] == thread
            prompts.remove(params["requestId"])
        elif turn is None:
            assert msg["id"] == request, msg
            result = msg
        elif method == "turn/completed":
            assert params["turn"]["id"] == turn and params["turn"]["status"] == "completed"
            result = params["turn"]
    assert count == (2 if args["text"] == "form" else 1)
    return result


def interleaved(client, first):
    """Two workers share a connection but each answer authorizes one call."""
    second = client.rpc("thread/start", {}, "ThreadStartResponse")["thread"]["id"]
    requests = {}
    for tid, text in ((first, "denied"), (second, "allowed")):
        request = client.send("mcpServer/tool/call", {
            "threadId": tid, "server": "remote", "tool": "echo", "arguments": {"text": text},
        })
        requests[request] = tid

    prompts = {}
    for _ in requests:
        msg = client.receive()
        assert msg["method"] == PROMPT
        prompts[msg["id"]] = msg["params"]["threadId"]
    assert set(prompts.values()) == {first, second}
    for request_id, tid in reversed(prompts.items()):
        action = "accept" if tid == second else "decline"
        client.ws.send(json.dumps({"id": request_id, "result": {"action": action}}))
    while prompts or requests:
        msg = client.receive()
        if msg.get("method") == RESOLVED:
            p = msg["params"]
            assert prompts.pop(p["requestId"]) == p["threadId"]
        elif requests.pop(msg["id"]) == first:
            assert msg["error"]["code"] == -32000
        else:
            assert msg["result"]["content"][0]["text"] == "allowed"


def main():
    env = {
        "CODEX_MCP_APPROVALS": "1",
        "CODEX_MCP_ELICITATION": "1",
        "CODEX_MCP_APPROVAL_TIMEOUT_SECONDS": "3",
    }
    with test.fixture() as server:
        server.RequestHandlerClass = Eliciting
        server.answers = Queue()
        with test.host(server, extra_env=env) as url, session(url) as client:
            thread = client.rpc("thread/start", {}, "ThreadStartResponse")["thread"]["id"]
            for action in ("decline", "cancel", None):
                failure = exchange(client, thread, {"text": "blocked"}, action)
                assert failure["error"]["code"] == -32000
            success = exchange(client, thread, {"text": "form"}, "accept")
            assert success["result"]["content"][0]["text"] == "form submitted"
            turn = client.rpc(
                "turn/start",
                {"threadId": thread, "input": [{"type": "text", "text": "test"}]},
                "TurnStartResponse",
            )
            exchange(client, thread, {"text": "from model"}, "accept", turn=turn["turn"]["id"])
            interleaved(client, thread)
            calls = [r for r in server.mcp_requests if r["method"] == "tools/call"]
            assert [r["params"]["arguments"]["text"] for r in calls] == ["form", "from model", "allowed"]


if __name__ == "__main__":
    main()
