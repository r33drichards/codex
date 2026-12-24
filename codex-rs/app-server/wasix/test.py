"""Check the WASIX release against loopback MCP and Responses API fixtures."""

import json
import os
import socket
import subprocess
import threading
import time
from contextlib import contextmanager
from functools import cache
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryFile
from urllib.request import urlopen

import jsonschema
import test_oidc
from websockets.exceptions import InvalidStatus
from websockets.sync.client import connect

SCHEMA = Path(__file__).resolve().parents[2] / "app-server-protocol/schema/json"
MODEL_TOOL = "mcp__remote__echo"
AGENT_TOOLS = ["spawn_agent", "wait_agent", "send_input", "close_agent"]
DURABLE_AGENT_TOOLS = [*AGENT_TOOLS, "list_agents", "resume_agent"]
THREAD_NOTICES = {
    "thread/started", "thread/status/changed", "thread/closed",
    "thread/archived", "thread/unarchived", "thread/deleted",
    "thread/reverted", "thread/name/updated", "thread/readState/changed",
    "thread/attachment/updated",
}
TEST_TOKEN = None  # Populated when the first host starts its loopback issuer.
NOTIFICATIONS = {
    "turn/started": "TurnStartedNotification",
    "item/started": "ItemStartedNotification",
    "item/agentMessage/delta": "AgentMessageDeltaNotification",
    "item/completed": "ItemCompletedNotification",
    "turn/completed": "TurnCompletedNotification",
    "thread/tokenUsage/updated": "ThreadTokenUsageUpdatedNotification",
    "error": "ErrorNotification",
}


@cache
def validator(name):
    version = "v1" if name.startswith("Initialize") else "v2"
    schema = json.loads((SCHEMA / version / f"{name}.json").read_text())
    return jsonschema.Draft7Validator(schema)


def message(text, phase=None):
    item = {
        "type": "message",
        "role": "assistant",
        "content": [{"type": "output_text", "text": text}],
    }
    if phase:
        item["phase"] = phase
    return item


def call(call_id, text, tool=MODEL_TOOL):
    return {
        "type": "function_call",
        "call_id": call_id,
        "name": tool,
        "arguments": json.dumps({"text": text}),
    }


# Each row is one model request. Steps 1, 2 and 10 use plain JSON, others use SSE.
SAMPLES = [
    [call("call_json", "from model")],
    [message("success")],
    [
        {"type": "reasoning", "summary": [], "encrypted_content": "opaque-reasoning"},
        message("working", "commentary"),
        call("call_a", "first echo"),
        call("call_b", "second echo"),
    ],
    [message("still working", "commentary")],
    [message("streamed<oai-mem-citation>hidden</oai-mem-citation>", "final_answer")],
    [call("call_denied", "do not send", "mcp__remote__hidden")],
    [message("recovered")],
    [call("call_failed", "discarded")],
    [],  # Stall until turn/interrupt.
    [message("after interrupt")],
    [call("call_repeat", "allowed once")],
    [call("call_repeat", "never repeat")],  # Same turn, distinct response and item IDs.
    [call("call_eof", "never committed")],
    [message("reconnected")],
    [message("after errors")],
]


class Fixture(ThreadingHTTPServer):
    def __init__(self):
        super().__init__(("127.0.0.1", 0), Mock)
        self.samples = []
        self.mcp_requests = []
        self.stalled = threading.Event()
        self.release = threading.Event()


class Mock(BaseHTTPRequestHandler):
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path == "/responses":
            assert self.headers["Authorization"] == "Bearer model-test"
            self.server.samples.append(body)
            self.respond(len(self.server.samples))
        elif self.path == "/mcp":
            self.mcp(body)
        else:
            self.send_error(404)

    def start(self, stream=False):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream" if stream else "application/json")
        if self.path == "/mcp":
            self.send_header("Mcp-Session-Id", "session-test")
        self.end_headers()

    def event(self, event, **fields):
        data = json.dumps({"type": event, **fields})
        self.wfile.write(f"event: {event}\r\ndata: {data}\r\n\r\n".encode())

    def respond(self, step):
        items = [dict(item, id=f"item_{step}_{i}") for i, item in enumerate(SAMPLES[step - 1])]
        response_id = f"resp_{step}"
        if step in (1, 2, 10):
            self.start()
            self.wfile.write(json.dumps({"id": response_id, "output": items}).encode())
            return

        self.start(stream=True)
        self.event("response.created", response={"id": response_id})
        if step == 9:
            self.server.stalled.set()
            self.server.release.wait(30)
            return
        for index, item in enumerate(items):
            if step == 5:
                self.event(
                    "response.output_item.added",
                    output_index=index,
                    item=dict(item, content=[]),
                )
                # Split inside a hidden citation. A per-delta filter would leak it.
                for chunk in ("stream", "ed<oai-mem-", "citation>hidden</oai-mem-citation>"):
                    self.event(
                        "response.output_text.delta",
                        item_id=item["id"],
                        output_index=index,
                        content_index=0,
                        delta=chunk,
                    )
            self.event("response.output_item.done", output_index=index, item=item)
        if step == 13:
            # A tool item alone cannot authorize execution before response.completed.
            self.close_connection = True
            return
        if step == 8:
            error = {
                "type": "invalid_request_error",
                "code": "invalid_prompt",
                "message": "fixture stream failure",
            }
            self.event(
                "response.failed",
                response={"id": response_id, "status": "failed", "error": error},
            )
            return
        # Some deployments omit the aggregate, others repeat items already seen.
        response = {"id": response_id, "status": "completed"}
        if step != 3:
            response["output"] = items
        if step == 4:
            # The model asks to sample again without calling a tool.
            response["end_turn"] = False
        self.event("response.completed", response=response)

    def mcp(self, body):
        self.server.mcp_requests.append(body)
        assert self.headers["Authorization"] == "Bearer mcp-test"
        method = body["method"]
        if method != "initialize":
            assert self.headers["Mcp-Session-Id"] == "session-test"
            assert self.headers["MCP-Protocol-Version"] == "2025-06-18"
        if method == "initialize":
            result = {
                "protocolVersion": "2025-06-18",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "fixture", "version": "1"},
            }
        elif method == "notifications/initialized":
            self.send_response(202)
            self.end_headers()
            return
        elif method == "tools/list":
            result = {
                "tools": [
                    {"name": name, "inputSchema": {"type": "object"}}
                    for name in ("echo", "hidden")
                ]
            }
        else:
            assert method == "tools/call" and body["params"]["name"] == "echo"
            text = body["params"]["arguments"]["text"]
            result = {"content": [{"type": "text", "text": text}]}
        payload = json.dumps({"id": body["id"], "jsonrpc": "2.0", "result": result})
        stream = method == "tools/call"
        self.start(stream)
        if stream:
            payload = f"event: message\r\ndata: {payload}\r\n\r\n"
        self.wfile.write(payload.encode())


def check_requests(server):
    assert len(server.samples) == len(SAMPLES)
    for request in server.samples:
        assert request["model"] == "fixture"
        assert request["stream"] is True and request["instructions"].strip()
        assert request["store"] is False
        assert [tool["name"] for tool in request["tools"]] == [
            MODEL_TOOL, *AGENT_TOOLS, "run_js", "exec", "wait"
        ]

    def outputs(step):
        return [
            item for item in server.samples[step - 1]["input"]
            if item.get("type") == "function_call_output"
        ]

    assert outputs(2)[-1]["call_id"] == "call_json"
    assert "from model" in json.dumps(outputs(2)[-1]["output"])
    assert "success" in json.dumps(server.samples[2]["input"])
    assert "opaque-reasoning" in json.dumps(server.samples[3]["input"])
    assert [item["call_id"] for item in outputs(4)] == ["call_json", "call_a", "call_b"]
    assert "first echo" in json.dumps(outputs(4)[-2]["output"])
    assert "second echo" in json.dumps(outputs(4)[-1]["output"])
    assert "still working" in json.dumps(server.samples[4]["input"])
    # The display hides citations, but the model should see its original text.
    assert SAMPLES[4][0]["content"][0]["text"] in json.dumps(server.samples[5]["input"])
    assert outputs(7)[-1]["call_id"] == "call_denied"
    denied = json.dumps(outputs(7)[-1]["output"]).lower()
    errors = ("unknown", "not allowed", "failed", "error", "unavailable", "denied", "unsupported")
    assert any(word in denied for word in errors), denied
    assert outputs(12)[-1]["call_id"] == "call_repeat"
    assert "allowed once" in json.dumps(outputs(12)[-1]["output"])
    # A dropped stream retries the same prompt without dispatching partial calls.
    assert server.samples[12] == server.samples[13]
    assert "reconnected" in json.dumps(server.samples[14]["input"])
    # Failed turns must never leave dangling calls in the next successful prompt.
    final_input = json.dumps(server.samples[-1]["input"])
    assert "after interrupt" in final_input
    for discarded in ("call_failed", "call_repeat", "call_eof"):
        assert discarded not in final_input

    requests = server.mcp_requests
    assert [r["method"] for r in requests[:3]] == [
        "initialize", "notifications/initialized", "tools/list"
    ]
    # No hidden, duplicated, or failed-stream calls may reach the MCP server.
    assert all(r["method"] == "tools/call" for r in requests[3:])
    assert sorted(r["params"]["arguments"]["text"] for r in requests[3:]) == [
        "allowed once", "direct", "first echo", "from model", "second echo"
    ]


class Session:
    def __init__(self, ws, *, notifications=()):
        self.ws = ws
        self.notifications = notifications
        self.request_id = 0

    def send(self, method, params):
        if method == "initialize":
            # Subscribe only to the lifecycle notices this test will validate.
            caps = dict(params.get("capabilities") or {})
            opted_out = set(caps.get("optOutNotificationMethods") or [])
            opted_out.update(THREAD_NOTICES.difference(self.notifications))
            caps["optOutNotificationMethods"] = sorted(opted_out)
            params = dict(params, capabilities=caps)
            validator("InitializeParams").validate(params)
        self.request_id += 1
        self.ws.send(json.dumps({"id": self.request_id, "method": method, "params": params}))
        return self.request_id

    def receive(self):
        return json.loads(self.ws.recv(timeout=10))

    def rpc(self, method, params, schema=None):
        if schema is not None:
            validator(schema.removesuffix("Response") + "Params").validate(params)
        request_id = self.send(method, params)
        reply = self.receive()
        assert reply.get("id") == request_id, reply
        if schema is None:
            return reply["error"]["code"]
        assert "result" in reply, reply
        validator(schema).validate(reply["result"])
        return reply["result"]

    def turn(self, thread_id, text, answer=None, *, calls=(), stall=None):
        params = {"threadId": thread_id, "input": [{"type": "text", "text": text}]}
        turn_id = self.rpc("turn/start", params, "TurnStartResponse")["turn"]["id"]
        interrupt_id = None
        started = False
        completed = None
        started_items = set()
        completed_items = {}
        deltas = {}
        while completed is None or interrupt_id is not None:
            event = self.receive()
            if interrupt_id is not None and event.get("id") == interrupt_id:
                validator("TurnInterruptResponse").validate(event["result"])
                interrupt_id = None
                continue
            method = event["method"]
            params = event["params"]
            validator(NOTIFICATIONS[method]).validate(params)
            assert params["threadId"] == thread_id
            assert params.get("turnId", turn_id) == turn_id
            if answer == "streamed":
                rendered = json.dumps(params)
                assert "hidden" not in rendered and "oai-mem-" not in rendered
            if method == "turn/started":
                assert not started and params["turn"]["id"] == turn_id
                started = True
                if stall is not None:
                    assert stall.wait(5), "model request did not reach the stall"
                    interrupt = {"threadId": thread_id, "turnId": turn_id}
                    validator("TurnInterruptParams").validate(interrupt)
                    interrupt_id = self.send("turn/interrupt", interrupt)
                continue
            assert started
            if method == "turn/completed":
                completed = params["turn"]
                assert completed["id"] == turn_id
            elif method == "item/started":
                started_items.add(params["item"]["id"])
            elif method == "item/completed":
                item = params["item"]
                completed_items[item["id"]] = item
            elif method == "item/agentMessage/delta":
                item_id = params["itemId"]
                assert item_id in started_items
                deltas[item_id] = deltas.get(item_id, "") + params["delta"]

        tools = [item for item in completed["items"] if item["type"] == "mcpToolCall"]
        assert tuple(item["id"] for item in tools) == calls, tools
        for item in tools:
            assert item["id"] in started_items and completed_items[item["id"]] == item
            assert item["server"] == "remote" and item["tool"] == "echo"
            assert item["status"] == "completed"
        if stall is not None:
            assert completed["status"] == "interrupted", completed
        elif answer is None:
            assert completed["status"] == "failed" and completed["error"]["message"], completed
        else:
            assert completed["status"] == "completed", completed
            messages = [item for item in completed["items"] if item["type"] == "agentMessage"]
            assert messages and messages[-1]["text"] == answer, messages
            final_id = messages[-1]["id"]
            assert completed_items[final_id]["text"] == answer
            if answer == "streamed":
                assert deltas.get(final_id) == answer, deltas
        return completed


def hook_checker(trace):
    expected = []

    def expect(*events):
        expected.extend(f"hook {event}".encode() for event in events)
        deadline = time.monotonic() + 5
        while True:
            # stdout and the tempfile share an offset. Leave the writer in place.
            fd = trace.fileno()
            output = os.pread(fd, os.fstat(fd).st_size, 0)
            # Ignore Wasmer diagnostics and any line still being written.
            actual = [line for line in output.split(b"\n")[:-1] if line.startswith(b"hook ")]
            if actual == expected:
                return output
            assert actual == expected[:len(actual)], "Unexpected hook order or extra trace data"
            if time.monotonic() >= deadline:
                raise TimeoutError(f"Missing hook events from {events}")
            time.sleep(0.01)

    return expect


def check_trace_privacy(output, server):
    sensitive = [TEST_TOKEN, "mcp-test", "model-test", "session-test", "opaque-reasoning", "direct"]
    for request in server.samples:
        for item in request["input"]:
            if item.get("role") == "user":
                sensitive.extend(part["text"] for part in item["content"])
    for sample in SAMPLES:
        for item in sample:
            if item["type"] == "function_call":
                sensitive.append(json.loads(item["arguments"])["text"])
    assert all(value.encode() not in output for value in sensitive), "Data leaked to stdout"


def check(ws, server, expect_hooks):
    client = Session(ws)
    info = {"clientInfo": {"name": "test", "version": "1"}}
    client.rpc("initialize", info, "InitializeResponse")
    ws.send('{"method":"initialized"}')
    for method in ("command/exec", "process/spawn", "thread/shellCommand"):
        assert client.rpc(method, {}) == -32601
    status = client.rpc("mcpServerStatus/list", {}, "ListMcpServerStatusResponse")
    assert list(status["data"][0]["tools"]) == ["echo"]
    tid = client.rpc("thread/start", {}, "ThreadStartResponse")["thread"]["id"]
    expect_hooks("SessionStart")
    args = {"threadId": tid, "server": "remote", "arguments": {"text": "direct"}}
    assert client.rpc("mcpServer/tool/call", dict(args, tool="hidden")) == -32602
    result = client.rpc(
        "mcpServer/tool/call", dict(args, tool="echo"), "McpServerToolCallResponse"
    )
    assert result["content"][0]["text"] == "direct"
    expect_hooks()  # Direct MCP requests are outside the agent turn.
    prompt = "UserPromptSubmit"
    tool = ("PreToolUse", "PostToolUse")
    done = ("Stop", "AfterAgent")
    client.turn(tid, "JSON response", "success", calls=("call_json",))
    expect_hooks(prompt, *tool, *done)
    client.turn(tid, "Streamed response", "streamed", calls=("call_a", "call_b"))
    expect_hooks(prompt, *tool, *tool, *done)
    client.turn(tid, "Recover after denied tool", "recovered")
    expect_hooks(prompt, *done)
    client.turn(tid, "Fail before completing")
    expect_hooks(prompt)
    client.turn(tid, "Interrupt me", stall=server.stalled)
    expect_hooks(prompt, "Interrupt")
    server.release.set()
    client.turn(tid, "Resume", "after interrupt")
    expect_hooks(prompt, *done)
    client.turn(tid, "Reject repeated tool call", calls=("call_repeat",))
    expect_hooks(prompt, *tool)
    client.turn(tid, "Missing terminal event", "reconnected")
    expect_hooks(prompt, *done)
    client.turn(tid, "Continue after failures", "after errors")
    expect_hooks(prompt, *done)
    check_requests(server)


@contextmanager
def fixture():
    with Fixture() as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            yield server
        finally:
            server.release.set()
            server.shutdown()


@contextmanager
def host(
    server, volume=None, *, hook_trace=None, heartbeat_token=None, chatgpt_key=None,
    extensions=None, extra_env=None, remove_env=(),
):
    global TEST_TOKEN
    oidc = test_oidc.issuer()
    TEST_TOKEN = oidc.token
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    base = f"http://127.0.0.1:{server.server_port}"
    env = {
        **oidc.env,
        "MCP_URL": base + "/mcp",
        "MCP_TOOLS": "echo",
        "MCP_TOKEN": "mcp-test",
        "OPENAI_MODEL": "fixture",
        "PORT": str(port),
    }
    if chatgpt_key is None:
        env["OPENAI_API_KEY"] = "model-test"
        env["RESPONSES_URL"] = base + "/responses"
    else:
        env["CODEX_CHATGPT_LOGIN"] = "1"
        if chatgpt_key:
            env["CODEX_CHATGPT_AUTH_KEY"] = chatgpt_key
        env["CODEX_TEST_CHATGPT_ORIGIN"] = base
    binary = os.environ.get("WASM", "target/wasm32-wasmer-wasi/debug/codex-mcp-wasix.wasm")
    args = ["wasmer", "run", "--net"]
    if volume is not None:
        args.extend(["--volume", f"{volume}:/data"])
        env["CODEX_STATE_DIR"] = "/data"
    if hook_trace is not None:
        env["CODEX_HOOK_TRACE"] = "1"
    if heartbeat_token is not None:
        env["CODEX_HEARTBEAT_TOKEN"] = heartbeat_token
    if extensions is not None:
        args.extend(["--volume", f"{extensions}:/extensions"])
    for key in remove_env:
        env.pop(key, None)
    env.update(extra_env or {})
    args.extend(f"--env={k}={v}" for k, v in env.items())
    args.append(binary)
    process = subprocess.Popen(args, stdout=hook_trace)
    try:
        for _ in range(300):
            assert process.poll() is None, "Wasmer exited during startup"
            try:
                if urlopen(f"http://127.0.0.1:{port}/health", timeout=1).read() == b"ok":
                    break
            except OSError:
                time.sleep(0.2)
        else:
            raise TimeoutError("Wasmer did not become ready")
        yield f"ws://127.0.0.1:{port}/"
    finally:
        process.terminate()
        process.wait(timeout=10)


def main():
    legacy = os.urandom(32).hex()
    with (
        fixture() as server,
        TemporaryFile() as trace,
        host(server, hook_trace=trace, extra_env={"APP_TOKEN": legacy}) as url,
    ):
        expect_hooks = hook_checker(trace)
        rejected = {"missing": None, "legacy APP_TOKEN": legacy, **test_oidc.issuer().rejected}
        for reason, token in rejected.items():
            headers = {} if token is None else {"Authorization": "Bearer " + token}
            try:
                with connect(url, additional_headers=headers):
                    raise AssertionError(f"Accepted token with {reason}")
            except InvalidStatus as exc:
                assert exc.response.status_code == 401, reason
        with connect(url, additional_headers={"Authorization": "Bearer " + TEST_TOKEN}) as ws:
            check(ws, server, expect_hooks)
        check_trace_privacy(expect_hooks("SessionEnd"), server)
        print("Wasmer JWT, MCP, model turns, stream failure, interrupt and hook checks passed")


if __name__ == "__main__":
    main()
