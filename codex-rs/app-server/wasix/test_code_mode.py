"""Exercise exec and wait through the packaged WASIX Responses tool loop."""

import json
from tempfile import TemporaryDirectory, TemporaryFile
from threading import Event

import test
from test_multimodal import PNG, audio_url
from test_resume import resume, session, start

RUNNING = "Script running with cell ID "
COMPLETE = "Script completed"
STATE = {"echo": "after yield", "values": [1, True, None]}
READ = 'text(JSON.stringify(load("fixture") ?? null))'
# A progress message that resembles a write must not mutate the thread store.
NOTICE = '["write","fixture",0]'
NOTIFY = f'notify({NOTICE}); text("final");'
ECHO_SCHEMA = {
    "type": "object",
    "properties": {"text": {"type": "string"}},
    "required": ["text"],
    "additionalProperties": False,
}
CHECK_SCHEMA = """
let rejected = false;
try {
    await echo({text: 42});
} catch {
    rejected = true;
}
const result = await echo({text: "valid"});
report(JSON.stringify({rejected, echo: result.content[0].text}));
"""
YIELD_AND_CALL = """// @exec: {"yield_time_ms": 4000}
text("before yield");
await yield_control();
await new Promise(resolve => setTimeout(resolve, 10));
const reply = await tools.mcp__remote__echo({text: "after yield"});
store("fixture", {echo: reply.content[0].text, values: [1, true, null]});
text(JSON.stringify(ALL_TOOLS.map(tool => tool.name)));
"""
PENDING_ECHO = """// @exec: {"yield_time_ms": 750}
text("pending");
const reply = await tools.mcp__remote__echo({text: "slow echo"});
text(reply.content[0].text);
"""
SLOW = """// @exec: {"yield_time_ms": 4000}
store("early", 490);
await yield_control();
await new Promise(resolve => setTimeout(resolve, 4000));
store("fixture", "unexpected late write");
"""
EARLY = 'text(load("early"))'
# Keep the turn alive past the original timer. Reading immediately after
# terminate would miss a cancelled worker that kept writing in the background.
READ_AFTER_TIMER = (
    """
await new Promise(resolve => setTimeout(resolve, 4100));
"""
    + READ
)


class CodeModel(test.Mock):
    """Strings are raw exec input. Objects are run_js or wait arguments."""

    def mcp(self, body):
        if body["method"] == "tools/call" and body["params"]["arguments"] == {
            "text": "slow echo"
        }:
            self.server.stalled.set()
            # The WebSocket reader opens the gate only after the second wait starts.
            if not self.server.release.wait(8):
                self.send_error(504, "wait never resumed the pending MCP request")
                return
        if body["method"] != "tools/list":
            return super().mcp(body)
        self.server.mcp_requests.append(body)
        assert self.headers["Authorization"] == "Bearer mcp-test"
        assert self.headers["Mcp-Session-Id"] == "session-test"
        tools = [
            {"name": name, "inputSchema": ECHO_SCHEMA} for name in ("echo", "hidden")
        ]
        reply = {"id": body["id"], "jsonrpc": "2.0", "result": {"tools": tools}}
        self.start()
        self.wfile.write(json.dumps(reply).encode())

    def respond(self, step):
        action = next(self.server.actions, None)
        if action is None:
            item = test.message("done")
        elif isinstance(action, str):
            item = {
                "type": "custom_tool_call",
                "name": "exec",
                "status": "completed",
                "call_id": f"cell_{step}",
                "input": action,
            }
        else:
            name = "run_js" if "code" in action else "wait"
            if name == "wait":
                # A separate short exec may read shared state between a
                # cell yielding and the model waiting for that cell.
                for previous in reversed(self.server.samples[-1]["input"]):
                    output = previous.get("output")
                    if isinstance(output, str) and output.startswith(RUNNING):
                        action = {
                            "cell_id": output.splitlines()[0].removeprefix(RUNNING),
                            **action,
                        }
                        break
            item = {
                "type": "function_call",
                "name": name,
                "call_id": f"cell_{step}",
                "arguments": json.dumps(action),
            }
        self.start()
        self.wfile.write(
            json.dumps(
                {"id": f"resp_{step}", "output": [dict(item, id=f"item_{step}")]}
            ).encode()
        )


def turn(server, client, tid, label, *actions, on_item=None):
    first = len(server.samples)
    completed = run_turn(server, client, tid, label, actions, on_item)
    return completed, check_replies(server.samples[first:], actions, first)


def run_turn(server, client, tid, label, actions, on_item=None):
    server.actions = iter(actions)
    params = {"threadId": tid, "input": [{"type": "text", "text": label}]}
    turn_id = client.rpc("turn/start", params, "TurnStartResponse")["turn"]["id"]
    while True:
        event = client.receive()
        method, params = event["method"], event["params"]
        test.validator(test.NOTIFICATIONS[method]).validate(params)
        assert params["threadId"] == tid
        assert params.get("turnId", turn_id) == turn_id
        if on_item and method in ("item/started", "item/completed"):
            on_item(method, params["item"])
        if method == "turn/completed":
            completed = params["turn"]
            assert completed["id"] == turn_id
            assert completed["status"] == "completed", completed
            return completed


def check_replies(samples, actions, first):
    initial, *followups = samples
    tools = {tool["name"]: tool["type"] for tool in initial["tools"]}
    if not actions:
        assert not {"run_js", "exec", "wait"}.intersection(tools)
    else:
        assert tools["run_js"] == tools["wait"] == "function"
        assert tools["exec"] == "custom"
    replies = []
    cell_id = None
    steps = zip(actions, followups, strict=True)
    for step, (action, request) in enumerate(steps, first + 1):
        if action == NOTIFY:
            call, result, notice = request["input"][-3:]
            assert notice["type"] == "custom_tool_call_output"
            assert notice["name"] == "exec"
            assert notice["call_id"] == call["call_id"] and notice["output"] == NOTICE
        else:
            call, result = request["input"][-2:]
        kind = "custom_tool_call" if isinstance(action, str) else "function_call"
        assert call["type"] == kind and result["type"] == kind + "_output"
        assert call["call_id"] == result["call_id"] == f"cell_{step}"
        raw = result["output"]
        assert isinstance(raw, str), raw
        if kind == "custom_tool_call":
            assert call["input"] == action
        elif "code" in action:
            assert call["name"] == "run_js" and json.loads(call["arguments"]) == action
            replies.append(json.loads(raw))
            continue
        else:
            assert cell_id, replies
            assert json.loads(call["arguments"]) == {"cell_id": cell_id, **action}
        header, separator, body = raw.partition("Output:\n")
        assert separator, raw
        status = header.splitlines()[0]
        if status.startswith(RUNNING):
            cell_id = status.removeprefix(RUNNING)
        replies.append((status, body.strip()))
    return replies


def check_pending_echo(server, trace, client, tid):
    events = []

    def record(method, item):
        if item["type"] not in ("dynamicToolCall", "mcpToolCall"):
            return
        events.append((method, item))
        if (
            method == "item/started"
            and item["tool"] == "wait"
            and item["arguments"]["yield_time_ms"] == 4000
        ):
            assert server.stalled.wait(2), "MCP request never arrived"
            server.release.set()

    try:
        completed, (pending, polled, done) = turn(
            server,
            client,
            tid,
            "pending echo",
            PENDING_ECHO,
            {"yield_time_ms": 250},
            {"yield_time_ms": 4000},
            on_item=record,
        )
    finally:
        server.release.set()
    assert polled[0] == pending[0], polled
    assert [body for _, body in (pending, polled) if body] == ["pending"]
    assert done == (COMPLETE, "slow echo"), done

    # One HTTP operation spans all three model calls. Its start and finish
    # must share an item ID and appear exactly once in the hooks and history.
    assert [
        (event, item["tool"])
        for event, item in events
        if item["type"] == "dynamicToolCall"
    ] == [
        ("item/started", "exec"),
        ("item/completed", "exec"),
        ("item/started", "wait"),
        ("item/completed", "wait"),
        ("item/started", "wait"),
        ("item/completed", "wait"),
    ], events
    (begin, started), (end, finished) = [
        pair for pair in events if pair[1]["type"] == "mcpToolCall"
    ]
    assert (begin, end) == ("item/started", "item/completed")
    assert events[-2] == ("item/completed", finished)
    assert started["id"] == finished["id"]
    assert (finished["server"], finished["tool"]) == ("remote", "echo")
    assert finished["arguments"] == {"text": "slow echo"}
    assert (started["status"], finished["status"]) == ("inProgress", "completed")
    assert finished["result"]["content"][0]["text"] == "slow echo"
    assert [i for i in completed["items"] if i["type"] == "mcpToolCall"] == [finished]
    hooks = {"item/started": "PreToolUse", "item/completed": "PostToolUse"}
    test.hook_checker(trace)(
        "SessionStart",
        "UserPromptSubmit",
        *(hooks[event] for event, _ in events),
        "Stop",
        "AfterAgent",
    )


def check_notification_history(samples):
    # The first model continuation gets the ordinary reply followed by the
    # supplemental notification. Later requests must replay this pair just once.
    ordinary, notice = samples[0]["input"][-2:]
    for request in samples:
        outputs = [
            item
            for item in request["input"]
            if item.get("type") == "custom_tool_call_output"
            and (item["call_id"] == ordinary["call_id"] or item["output"] == NOTICE)
        ]
        assert outputs == [ordinary, notice], outputs


def check_legacy_provider():
    with (
        test.fixture() as server,
        test.host(server, extra_env={"CODEX_CODE_MODE": "0"}) as url,
        session(url) as client,
    ):
        server.RequestHandlerClass = CodeModel
        tid = start(client, expect_ephemeral=True)
        run_turn(
            server,
            client,
            tid,
            "legacy",
            [{"code": "const n: number = 42; console.log(n)"}],
        )
        initial, final = server.samples
        assert {t["name"] for t in initial["tools"]} == {test.MODEL_TOOL, *test.AGENT_TOOLS, "run_js"}
        assert json.loads(final["input"][-1]["output"])["output"].strip() == "42"


def check_late_notification():
    # Release the first call only once the second sample is in flight.
    # The second call proves notify has run before that sample completes.
    notified = Event()

    class Late(CodeModel):
        def mcp(self, body):
            if (
                body["method"] == "tools/call"
                and body["params"]["arguments"]["text"] == "notified"
            ):
                notified.set()
            super().mcp(body)

        def respond(self, step):
            if step == 2:
                assert self.server.stalled.wait(4)
                self.server.release.set()
                assert notified.wait(4)
            super().respond(step)

    script = """
        await yield_control();
        await tools.mcp__remote__echo({text: "slow echo"});
        notify("late");
        await tools.mcp__remote__echo({text: "notified"});
    """
    with test.fixture() as server, test.host(server) as url, session(url) as client:
        server.RequestHandlerClass = Late
        tid = start(client, expect_ephemeral=True)
        run_turn(server, client, tid, "late notification", [script])
        _, before, after = server.samples
        assert before["input"][-1]["output"].startswith(RUNNING)
        notices = [item for item in after["input"] if item.get("output") == "late"]
        assert len(notices) == 1
        assert notices[0]["type"] == "custom_tool_call_output"
        assert notices[0]["call_id"] == "cell_1"
        assert notices[0]["name"] == "exec"


def check_cancel_pending():
    # This writer never completes, so a successful heap snapshot cannot be
    # the source of the value observed by either subsequent execution.
    writer = """
        const value: {count: number} = {count: 42};
        store("fixture", value);
        value.count = 1;
        load("fixture").count = 2;
        let rejected = false;
        try { store("fixture", undefined); } catch { rejected = true; }
        text([load("fixture").count, rejected]);
        await yield_control();
        await tools.mcp__remote__echo({text: "slow echo"});
        store("fixture", "unexpected late write");
    """
    timed_out = Event()

    class Pending(CodeModel):
        def mcp(self, body):
            if body["method"] == "tools/call":
                # The client disconnects before an MCP response is available.
                self.server.mcp_requests.append(body)
                self.server.stalled.set()
                if not self.server.release.wait(8):
                    timed_out.set()
                self.close_connection = True
                return
            super().mcp(body)

        def respond(self, step):
            if step == 2:
                assert self.server.stalled.wait(4)
            super().respond(step)

    with test.fixture() as server, test.host(server) as url, session(url) as client:
        server.RequestHandlerClass = Pending
        tid = start(client, expect_ephemeral=True)
        try:
            completed, (pending, during, stopped, closed, after) = turn(
                server,
                client,
                tid,
                "cancel pending",
                writer,
                READ,
                {"terminate": True},
                {"yield_time_ms": 0},
                READ,
            )
        finally:
            server.release.set()
        assert not timed_out.is_set(), "MCP request expired before cancellation"
        assert pending[0].startswith(RUNNING), pending
        assert json.loads(pending[1]) == [42, True], pending
        assert during == after == (COMPLETE, '{"count":42}'), (during, after)
        assert stopped == ("Script terminated", ""), stopped
        assert closed[0] == "Script failed", closed
        assert "Unknown or closed cell" in closed[1], closed
        (request,) = [r for r in server.mcp_requests if r["method"] == "tools/call"]
        assert request["params"] == {"name": "echo", "arguments": {"text": "slow echo"}}
        (call,) = [item for item in completed["items"] if item["type"] == "mcpToolCall"]
        assert call["status"] == "failed", call


def check_large_store():
    # This map is within the 256 KiB store limit, but quoting it again as
    # JS source would exceed the runtime's separate input limit.
    write = """
        store("__proto__", {safe: true});
        store("large", '"'.repeat(80000));
        let rejected = 0;
        for (const action of [
            () => store("extra", "x".repeat(120000)),
            () => store("invalid", {"$serde_json::private::RawValue": "{}"}),
        ]) {
            try { action(); } catch { rejected++; }
        }
        text(rejected);
    """
    read = """
        text([load("large").length, load("__proto__").safe, typeof load("extra"),
              ALL_TOOLS.map(tool => tool.name)]);
    """
    with test.fixture() as server, test.host(server) as url, session(url) as client:
        server.RequestHandlerClass = CodeModel
        tid = start(client, expect_ephemeral=True)
        _, (result,) = turn(server, client, tid, "large write", write)
        assert result == (COMPLETE, "2"), result
        _, (result,) = turn(server, client, tid, "large read", read)
        assert result[0] == COMPLETE, result
        assert json.loads(result[1]) == [80000, True, "undefined", [test.MODEL_TOOL]]
        # A private write fits the exact 256 KiB event limit including the
        # JSON envelope. A later module can still read and shrink the map.
        with session(url) as other:
            full = start(other, expect_ephemeral=True)
            _, (written, value, replaced, after) = turn(
                server,
                other,
                full,
                "full store",
                "store('v', 'x'.repeat(262136))",
                "const mcp = 1; text(load('v').length)",
                "store('v', 7)",
                "text(load('v'))",
            )
            assert written == replaced == (COMPLETE, "")
            assert value == (COMPLETE, "262136")
            assert after == (COMPLETE, "7")
        assert all(req["method"] != "tools/call" for req in server.mcp_requests)


def check_interrupt():
    class StallAfterYield(CodeModel):
        def respond(self, step):
            if step == 2:
                # Leave the cell running while the model receives its first output.
                self.server.stalled.set()
                self.server.release.wait(10)
                return
            super().respond(step)

    script = """
        store("uncommitted", "secret");
        text(load("uncommitted"));
        await yield_control();
        await new Promise(resolve => setTimeout(resolve, 15000));
    """
    with test.fixture() as server, test.host(server) as url:
        server.RequestHandlerClass = StallAfterYield
        with session(url) as client:
            tid = start(client, expect_ephemeral=True)
            server.actions = iter([script])
            try:
                client.turn(tid, "interrupt", stall=server.stalled)
            finally:
                server.release.set()
            (pending,) = check_replies(server.samples, [script], 0)
            assert pending[0].startswith(RUNNING) and pending[1] == "secret", pending
            _, (state,) = turn(
                server,
                client,
                tid,
                "after interrupt",
                'text(typeof load("uncommitted"))',
            )
            assert state == (COMPLETE, "undefined"), state
            assert "secret" not in json.dumps(server.samples[2]["input"])


def check_schema(server, client, tid):
    run_js = """
        const echo = args => mcp.callTool("host", "mcp__remote__echo", args);
        const report = value => console.log(value);
    """
    code = """
        const echo = args => tools.mcp__remote__echo(args);
        const report = value => text(value);
    """
    _, (quickjs, cell) = turn(
        server,
        client,
        tid,
        "schema",
        {"code": run_js + CHECK_SCHEMA},
        code + CHECK_SCHEMA,
    )
    assert not quickjs.get("error"), quickjs
    assert cell[0] == COMPLETE, cell
    assert (
        json.loads(quickjs["output"])
        == json.loads(cell[1])
        == {
            "rejected": True,
            "echo": "valid",
        }
    )


def check_cross_turn_media(server, client, tid):
    # Leave a live computation and a buffered observation on the thread.
    wav = audio_url(64)
    script = f"""
    text("start");
    await yield_control();
    await new Promise(resolve => setTimeout(resolve, 400));
    store("later", 77);
    image({{type: "image", mimeType: "image/png", data: "{PNG.split(",")[1]}"}}, "low");
    audio({{audio_url: "{wav}"}});
    generatedImage({{image_url: "{PNG}", output_hint: "hint"}});
    exit();
    text("unreachable");
    """
    initial, (reply,) = turn(server, client, tid, "start media", script)
    assert reply[0].startswith(RUNNING) and reply[1] == "start", reply
    call = next(i for i in initial["items"] if i["type"] == "dynamicToolCall")
    assert call["contentItems"] == [
        {"type": "inputText", "text": server.samples[-1]["input"][-1]["output"]}
    ]
    cell_id = reply[0].removeprefix(RUNNING)
    # A second thread on the same connection has a separate cell registry.
    other = start(client, ephemeral=True, expect_ephemeral=True)
    run_turn(server, client, other, "wrong thread", [{"cell_id": cell_id}])
    assert "Unknown or closed cell" in server.samples[-1]["input"][-1]["output"]
    completed = run_turn(server, client, tid, "collect media", [{"cell_id": cell_id}])
    parts = server.samples[-1]["input"][-1]["output"]
    assert parts[0]["type"] == "input_text" and parts[0]["text"].startswith(COMPLETE)
    assert parts[1:] == [
        {"type": "input_image", "image_url": PNG, "detail": "low"},
        {"type": "input_audio", "audio_url": wav},
        {"type": "input_image", "image_url": PNG, "detail": "high"},
        {"type": "input_text", "text": "hint"},
    ], parts
    item = next(i for i in completed["items"] if i["type"] == "dynamicToolCall")
    assert item["success"] is True
    assert item["contentItems"][1:] == [
        {"type": "inputImage", "imageUrl": PNG},
        {"type": "inputAudio", "audioUrl": wav},
        {"type": "inputImage", "imageUrl": PNG},
        {"type": "inputText", "text": "hint"},
    ]
    run_turn(server, client, tid, "closed cell", [{"cell_id": cell_id}])
    assert "Unknown or closed cell" in server.samples[-1]["input"][-1]["output"]
    _, (stored, rejected) = turn(
        server,
        client,
        tid,
        "media state",
        'text(load("later"))',
        'image("https://example.com/x.png")',
    )
    assert stored == (COMPLETE, "77")
    assert rejected[0] == "Script failed"
    run_turn(server, client, tid, "direct media", [f'image("{PNG}");'])
    direct = server.samples[-1]["input"][-1]
    assert direct["type"] == "custom_tool_call_output"
    assert direct["output"][-1] == {"type": "input_image", "image_url": PNG, "detail": "high"}


def check_fetch():
    from urllib.parse import parse_qs

    class FetchModel(CodeModel):
        def do_POST(self):
            if self.path != "/token":
                return super().do_POST()
            form = parse_qs(self.rfile.read(int(self.headers["Content-Length"])).decode())
            assert form == {
                "grant_type": ["client_credentials"], "client_id": ["fixture"],
                "client_secret": ["private+client"], "scope": ["items.read"],
            }
            assert "X-Api-Key" not in self.headers
            data = b'{"access_token":"fixture-bearer","token_type":"Bearer"}'
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            self.server.fetched.append(
                (self.path, self.headers.get("X-Api-Key"), self.headers.get("Authorization"))
            )
            self.send_response(200)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"ok")

    with test.fixture() as server:
        server.RequestHandlerClass = FetchModel
        server.fetched = []
        origin = f"http://127.0.0.1:{server.server_port}"
        header = {
            "type": "static", "name": "X-Api-Key",
            "valueEnv": "CODEX_FETCH_SECRET_EXAMPLE",
        }
        oauth = {
            "type": "oauth", "tokenUrl": origin + "/token", "clientId": "fixture",
            "clientSecretEnv": "CODEX_FETCH_SECRET_CLIENT", "scope": "items.read",
        }
        grants = [{"origin": origin, "methods": ["GET"], "headers": [header, oauth]}]
        env = {
            "CODEX_QUICKJS_FETCH": json.dumps(grants),
            "CODEX_FETCH_SECRET_EXAMPLE": "fixture-private-key",
            "CODEX_FETCH_SECRET_CLIENT": "private+client",
        }
        with test.host(server, extra_env=env) as url, session(url) as client:
            tid = start(client, expect_ephemeral=True)
            code = f"""
                const url = "{origin}/items";
                let blocked = false;
                try {{ await fetch(url, {{method: "POST"}}); }} catch {{ blocked = true; }}
                const response = await fetch(url, {{headers: {{"X-Api-Key": "placeholder"}}}});
                const result = blocked && await response.text();
            """
            _, (script, cell) = turn(
                server, client, tid, "fetch",
                {"code": code + "console.log(result)"}, code + "text(result)",
            )
            assert script["output"] == "ok", script
            assert cell == (COMPLETE, "ok"), cell
            assert server.fetched == [("/items", "fixture-private-key", "Bearer fixture-bearer")] * 2
            for secret in ("fixture-private-key", "private+client", "fixture-bearer"):
                assert secret not in json.dumps(server.samples)


def check_cell_timeout():
    import time

    for seconds in (1, 45):
        with (
            test.fixture() as server,
            test.host(server, extra_env={"CODEX_CODE_MODE_TIMEOUT_SECS": str(seconds)}) as url,
            session(url) as client,
        ):
            server.RequestHandlerClass = CodeModel
            tid = start(client, expect_ephemeral=True)
            delay = 31000 if seconds == 45 else 2000
            source = f'await yield_control(); await new Promise(r => setTimeout(r, {delay})); text("finished")'
            _, (pending,) = turn(server, client, tid, "launch", source)
            assert pending[0].startswith(RUNNING), pending
            definition = next(t for t in server.samples[0]["tools"] if t["name"] == "exec")
            assert f"{seconds}-second execution limit" in definition["description"]
            time.sleep(delay / 1000 + 0.5)
            run_turn(server, client, tid, "collect", [{"cell_id": pending[0].removeprefix(RUNNING)}])
            output = server.samples[-1]["input"][-1]["output"]
            if seconds == 45:
                assert "finished" in output, output
            else:
                assert "timed out" in output.lower(), output


def check(server, volume):
    server.RequestHandlerClass = CodeModel
    with test.host(server, volume) as url, session(url) as client:
        tid = start(client)
        first, (yielded, waited, read) = turn(
            server,
            client,
            tid,
            "write",
            YIELD_AND_CALL,
            {"yield_time_ms": 4000, "max_tokens": 1024},
            READ,
        )
        assert yielded[1] == "before yield", yielded
        # The wait must deliver only the new output, without replaying the prefix.
        assert waited[0] == COMPLETE, waited
        assert json.loads(waited[1]) == [test.MODEL_TOOL], waited
        assert read[0] == COMPLETE and json.loads(read[1]) == STATE, read
        nested = [item for item in first["items"] if item["type"] == "mcpToolCall"]
        (echo,) = nested
        assert echo["status"] == "completed" and echo["tool"] == "echo"
        assert echo["arguments"] == {"text": "after yield"}

        with session(url) as other:
            separate = start(other)
            _, (empty,) = turn(server, other, separate, "separate thread", READ)
            assert empty == (COMPLETE, "null"), empty

        notice_start = len(server.samples) + 1
        second, (notified, later) = turn(
            server, client, tid, "later turn", NOTIFY, READ
        )
        assert notified == (COMPLETE, "final"), notified
        assert later[0] == COMPLETE and json.loads(later[1]) == STATE, later

    with test.host(server, volume) as url, session(url) as client:
        resume(client, tid, [("write", first), ("later turn", second)])
        _, (restored,) = turn(server, client, tid, "after restart", READ)
        assert restored[0] == COMPLETE and json.loads(restored[1]) == STATE, restored
        check_notification_history(server.samples[notice_start:])
        check_schema(server, client, tid)
        _, (pending, visible, stopped, recovered) = turn(
            server,
            client,
            tid,
            "terminate",
            SLOW,
            EARLY,
            {"terminate": True},
            READ_AFTER_TIMER,
        )
        assert pending[0].startswith(RUNNING) and pending[1] == "", pending
        assert visible == (COMPLETE, "490"), visible
        assert stopped == ("Script terminated", ""), stopped
        assert recovered[0] == COMPLETE and json.loads(recovered[1]) == STATE, recovered
        _, (committed,) = turn(server, client, tid, "after termination", EARLY)
        assert committed == (COMPLETE, "490"), committed
        check_cross_turn_media(server, client, tid)

    with (
        TemporaryFile() as trace,
        test.host(server, hook_trace=trace) as url,
        session(url) as client,
    ):
        check_pending_echo(server, trace, client, start(client, expect_ephemeral=True))

    with (
        test.host(server, extra_env={"CODEX_QUICKJS": "0"}) as url,
        session(url) as client,
    ):
        turn(server, client, start(client, expect_ephemeral=True), "disabled")

    # Both APIs must reject invalid requests before forwarding to MCP.
    calls = [
        request["params"]
        for request in server.mcp_requests
        if request["method"] == "tools/call"
    ]
    assert calls == [
        {"name": "echo", "arguments": {"text": text}}
        for text in ("after yield", "valid", "valid", "slow echo")
    ], calls


if __name__ == "__main__":
    with TemporaryDirectory() as volume, test.fixture() as server:
        check(server, volume)
    check_fetch()
    check_cell_timeout()
    check_legacy_provider()
    check_late_notification()
    check_cancel_pending()
    check_interrupt()
    check_large_store()
    print("Wasmer Code Mode yield, wait, MCP, durable state and interruption passed")
