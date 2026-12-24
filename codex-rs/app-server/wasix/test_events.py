"""Exercise live MCP events and unsolicited turns under Wasmer over loopback."""

import base64
import hashlib
import hmac
import json
import time
from contextlib import contextmanager
from pathlib import Path
from queue import Empty, Queue
from tempfile import TemporaryDirectory
from threading import Event
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import test
from test_resume import start
from websockets.exceptions import ConnectionClosedError
from websockets.sync.client import connect

START = "mcpServer/event/stream/start"
STOP = "mcpServer/event/stream/stop"
SUB = {"subscriptionId": "updates"}
TAG = "io.modelcontextprotocol/subscriptionId"
MODERN = "2026-07-28"
FILTER = {"name": "issue.updated", "arguments": {"project": "private-filter"}}


class Stream:
    def __init__(self, body):
        assert body["params"] == FILTER
        self.id = body["id"]
        self.outbox = Queue()
        self.cancelled = Event()

    def notify(self, kind, *, tag=None, **fields):
        self.outbox.put(
            {
                "jsonrpc": "2.0",
                "method": "notifications/events/" + kind,
                "params": {
                    "_meta": {TAG: self.id if tag is None else tag, "provider": "private-metadata"},
                    **fields,
                },
            }
        )

    def send_event(self, event_id, **kwargs):
        self.notify(
            "event",
            name=FILTER["name"],
            data={"issue": 42},
            eventId=event_id,
            timestamp="2026-09-01T12:00:00Z",
            **kwargs,
        )


class Events(test.Mock):
    def respond(self, step):
        self.start()
        item = dict(test.message(f"event {step}"), id=f"answer_{step}")
        self.wfile.write(json.dumps({"id": f"response_{step}", "output": [item]}).encode())

    def mcp(self, body):
        assert self.headers["Authorization"] == "Bearer mcp-test"
        if self.headers["MCP-Protocol-Version"] == MODERN:
            assert self.headers["Mcp-Method"] == body["method"]
            meta = body["params"].pop("_meta")
            assert meta["io.modelcontextprotocol/protocolVersion"] == MODERN
            if body["method"] == "server/discover":
                self.start()
                result = {"resultType": "complete", "supportedVersions": [MODERN]}
                reply = {"jsonrpc": "2.0", "id": body["id"], "result": result}
                self.wfile.write(json.dumps(reply).encode())
                return
            if body["method"] == "events/stream":
                assert self.headers["Mcp-Name"] == FILTER["name"]
        else:
            if body["method"] not in ("events/stream", "notifications/cancelled"):
                return super().mcp(body)
            assert self.headers["Mcp-Session-Id"] == "session-test"
            assert self.headers["MCP-Protocol-Version"] == "2025-06-18"
        assert "text/event-stream" in self.headers["Accept"]
        if body["method"] == "notifications/cancelled":
            stream = self.server.active[body["params"]["requestId"]]
            stream.cancelled.set()
            stream.outbox.put(None)
            self.send_response(202)
            self.end_headers()
            return
        stream = Stream(body)
        self.server.active[stream.id] = stream
        if self.server.unavailable:
            self.server.unavailable = False
            self.send_response(503)
            self.end_headers()
            return
        self.start(stream=True)
        self.server.opened.put(stream)
        while True:
            try:
                body = stream.outbox.get(timeout=30)
            except Empty:
                return
            if body is None:
                return
            frame = f": keepalive\r\nevent: message\r\ndata: {json.dumps(body)}\r\n\r\n"
            self.wfile.write(frame.encode())
            if body["method"].endswith("/terminated"):
                return


@contextmanager
def instance(server, volume=None, *, automatic=False):
    server.RequestHandlerClass = Events
    server.opened, server.active = Queue(), {}
    server.unavailable = automatic
    config = {"url": f"http://127.0.0.1:{server.server_port}/mcp", "tokenEnv": "MCP_TOKEN_EVENTS"}
    servers = {
        "issues": {
            **config,
            "events": True,
            "wake_on_event": True,
            "subscriptions": [FILTER, {"name": "paused", "enabled": False}] if automatic else [],
        },
        "observe": {**config, "protocolVersion": MODERN, "events": True, "subscriptions": [FILTER]},
        "blocked": config,
    }
    options = {"MCP_SERVERS": json.dumps(servers), "MCP_TOKEN_EVENTS": "mcp-test"}
    with test.host(
        server,
        volume,
        extra_env=options,
        remove_env=("MCP_URL", "MCP_TOOLS", "MCP_TOKEN"),
    ) as url:
        yield url


@contextmanager
def session(url, *, experimental=True):
    with connect(url, additional_headers={"Authorization": "Bearer " + test.TEST_TOKEN}) as ws:
        client = test.Session(ws)
        params = {
            "clientInfo": {"name": "event-test", "version": "1"},
            "capabilities": {"experimentalApi": experimental},
        }
        client.rpc("initialize", params, "InitializeResponse")
        ws.send('{"method":"initialized"}')
        yield client


def notice(client, kind, stream):
    event = client.receive()
    assert event["method"] == "mcpServer/event/stream/notification", event
    params = event["params"]
    test.validator("McpServerEventStreamNotification").validate(params)
    assert params["subscriptionId"] == SUB["subscriptionId"]
    raw = params["notification"]
    assert raw["method"] == "notifications/events/" + kind
    assert raw["params"]["_meta"][TAG] == stream.id


def ack(client, request_id):
    assert client.receive() == {"id": request_id, "result": {}}


def wake(client, server, tid, event_id, step):
    started = client.receive()
    assert started["method"] == "turn/started" and started["params"]["threadId"] == tid
    while True:
        message = client.receive()
        method = message["method"]
        assert method in test.NOTIFICATIONS, message
        test.validator(test.NOTIFICATIONS[method]).validate(message["params"])
        if method == "turn/completed":
            turn = message["params"]["turn"]
            assert turn["status"] == "completed" and turn["items"][-1]["text"] == f"event {step}"
            break
    assert len(server.samples) == step
    prompt = server.samples[-1]
    for secret in ("private-filter", "private-metadata", "mcp-test", TAG):
        assert secret not in json.dumps(prompt)
    item = prompt["input"][-1]
    assert item["type"] == "function_call_output" and not item.get("call_id")
    assert item["name"] == "event" and item["namespace"] == "mcp"
    assert json.loads(item["output"]) == {
        "server": "issues",
        "name": "issue.updated",
        "eventId": event_id,
        "timestamp": "2026-09-01T12:00:00Z",
        "data": {"issue": 42},
    }


def explicit():
    with test.fixture() as server, instance(server) as url:
        with session(url, experimental=False) as client:
            tid = start(client, expect_ephemeral=True)
            assert client.rpc(START, {**FILTER, **SUB, "threadId": tid, "server": "issues"}) < 0
        with session(url) as client:
            params = {**FILTER, **SUB, "threadId": tid, "server": "issues"}
            assert client.rpc(START, params) < 0
            tid = start(client, expect_ephemeral=True)
            params["threadId"] = tid
            assert client.rpc(START, dict(params, server="blocked")) < 0
            request = client.send(START, params)
            stream = server.opened.get(timeout=10)
            stream.notify("active", tag="wrong-subscription")
            stream.send_event("before-activation")
            notice(client, "event", stream)
            assert client.rpc(START, params) < 0
            stream.notify("active")
            notice(client, "active", stream)
            ack(client, request)
            stream.notify("heartbeat")
            stream.notify("event", name="wrong-event", data={})
            stream.send_event("first", tag="wrong-subscription")
            stream.send_event("first")
            for kind in ("heartbeat", "event", "event"):
                notice(client, kind, stream)
            wake(client, server, tid, "first", 1)
            stream.send_event("first")
            notice(client, "event", stream)
            ack(client, client.send(STOP, SUB))
            assert stream.cancelled.wait(5)

            # A reused ID cannot receive queued notifications from a stopped generation.
            request = client.send(START, dict(params, server="observe"))
            stream = server.opened.get(timeout=10)
            stream.notify("active")
            notice(client, "active", stream)
            ack(client, request)
            stream.send_event("no-wake")
            stream.notify("terminated")
            notice(client, "event", stream)
            notice(client, "terminated", stream)
            assert len(server.samples) == 1

            request = client.send(START, params)
            stream = server.opened.get(timeout=10)
            stop = client.send(STOP, SUB)
            error = client.receive()
            assert error["id"] == request and "error" in error
            ack(client, stop)
            assert stream.cancelled.wait(5)


def automatic():
    with (
        TemporaryDirectory() as volume,
        test.fixture() as server,
        instance(server, volume, automatic=True) as url,
    ):
        with session(url, experimental=False) as client:
            tid = start(client)
            first = server.opened.get(timeout=10)
            assert len(server.active) == 2  # Automatic startup retried a 503.
            first.notify("active")
            first.send_event("first")
            wake(client, server, tid, "first", 1)
            first.outbox.put(None)
            retry = server.opened.get(timeout=10)
            assert retry.id != first.id
            retry.send_event("inactive")
            retry.notify("active")
            retry.send_event("first")
            retry.send_event("second")
            wake(client, server, tid, "second", 2)
        assert retry.cancelled.wait(5)
        with session(url) as client:
            resumed = client.rpc("thread/resume", {"threadId": tid}, "ThreadResumeResponse")
            assert len(resumed["thread"]["turns"]) == 2
            last = server.opened.get(timeout=10)
            last.notify("active")
            last.send_event("resumed")
            wake(client, server, tid, "resumed", 3)

            # Both delivery orders share the wake cache, while the explicit
            # subscription still receives its own copy of each notification.
            request = client.send(START, {**FILTER, **SUB, "threadId": tid, "server": "issues"})
            overlap = server.opened.get(timeout=10)
            overlap.notify("active")
            notice(client, "active", overlap)
            ack(client, request)
            overlap.send_event("resumed")
            overlap.send_event("explicit")
            notice(client, "event", overlap)
            notice(client, "event", overlap)
            wake(client, server, tid, "explicit", 4)
            last.send_event("explicit")
            last.send_event("automatic")
            wake(client, server, tid, "automatic", 5)
            ack(client, client.send(STOP, SUB))
            assert overlap.cancelled.wait(5)

            # Another subscriber sees the same stored revision until the
            # first client commits. A stale event cannot invoke the model.
            with session(url, experimental=False) as sibling:
                sibling.rpc("thread/resume", {"threadId": tid}, "ThreadResumeResponse")
                stale = server.opened.get(timeout=10)
                stale.notify("active")
                last.send_event("winner")
                wake(client, server, tid, "winner", 6)
                stale.send_event("stale")
                try:
                    unexpected = sibling.receive()
                    raise AssertionError(f"Expected a stale socket close, got {unexpected}")
                except ConnectionClosedError as closed:
                    assert closed.rcvd is not None and closed.rcvd.code == 1013
                    assert closed.rcvd.reason == "Thread changed or busy. Reconnect and resume."
                assert len(server.samples) == 6
            assert stale.cancelled.wait(5)
            last.notify("terminated")
            try:
                server.opened.get(timeout=1.5)
                raise AssertionError("An explicitly terminated subscription reconnected")
            except Empty:
                pass


def webhook_restart():
    secret = b"0123456789abcdef" * 2
    replies = Queue()
    local_tools = {*test.DURABLE_AGENT_TOOLS, "run_js", "exec", "wait"}

    class BusyThread(Events):
        def respond(self, step):
            if step == 1:
                self.server.stalled.set()
                self.server.release.wait(30)
                return
            super().respond(step)
            replies.put(step)

    def wait_for_commit(url, tid, count):
        # A busy thread can park the job until the next 60-second sweep.
        # Allow time for the sweep and reply, then check the durable commit.
        assert replies.get(timeout=80) == count + 1
        with session(url) as client:
            params = {"threadId": tid, "includeTurns": True}
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                thread = client.rpc("thread/read", params, "ThreadReadResponse")["thread"]
                turns = thread["turns"]
                if len(turns) >= count:
                    assert len(turns) == count and turns[-1]["status"] == "completed"
                    assert turns[-1]["items"][-1]["text"] == f"event {count + 1}"
                    return turns[-1]["id"]
                time.sleep(0.1)
        raise AssertionError("Webhook turn did not commit")

    def post(url, message, *, signed=True, sent_at=None):
        raw = json.dumps(message).encode()
        webhook_id = message.get("eventId", "challenge-0")
        timestamp = str(int(time.time()) if sent_at is None else sent_at)
        payload = f"{webhook_id}.{timestamp}.".encode() + raw
        signature = base64.b64encode(hmac.digest(secret, payload, hashlib.sha256)).decode()
        headers = {
            "content-type": "application/json",
            "webhook-id": webhook_id,
            "webhook-timestamp": timestamp,
            "webhook-signature": f"v1,{signature if signed else 'invalid'}",
            "x-mcp-subscription-id": "fixture",
        }
        endpoint = url.replace("ws://", "http://", 1) + "mcp-events/webhook"
        try:
            with urlopen(Request(endpoint, raw, headers), timeout=65) as response:
                return response.status, response.read()
        except HTTPError as error:
            return error.code, error.read()

    with test.fixture() as server, TemporaryDirectory() as volume:
        server.RequestHandlerClass = BusyThread
        with test.host(server, volume) as url, session(url) as client:
            tid = start(client, reasoningEffort="persistent")
            assert post(url, {"type": "verification", "challenge": "hello"})[0] == 404
        env = {
            "CODEX_EVENTS_WEBHOOK_SECRET": "whsec_" + base64.b64encode(secret).decode(),
            "CODEX_EVENTS_WEBHOOK_THREAD": tid,
            "CODEX_EVENTS_WEBHOOK_NAME": "message.created",
            "CODEX_EVENTS_WEBHOOK_SOURCE": "fixture",
            "CODEX_EVENTS_WEBHOOK_FILTER": json.dumps({"chat_id": "chat1", "sender_id": "sender1"}),
            "CODEX_EVENTS_WEBHOOK_DEDUPE_FIELD": "message_id",
        }
        event = {
            "eventId": "delivery-1", "name": "message.created",
            "timestamp": "2026-12-18T00:00:00Z", "cursor": None,
            "data": {"chat_id": "chat1", "sender_id": "sender1", "message_id": "msg1", "text": "hello"},
        }
        with test.host(server, volume, extra_env=env) as url:
            code, body = post(url, {"type": "verification", "challenge": "hello"})
            assert code == 200 and json.loads(body) == {"challenge": "hello"}
            assert post(url, event, signed=False)[0] == 401
            assert post(url, event, sent_at=1)[0] == 401
            wrong = {**event, "data": {**event["data"], "sender_id": "intruder"}}
            assert post(url, wrong)[0] == 403
            assert not server.samples
            # A busy thread cannot run the delivery yet. Both the original
            # and its duplicate must be acknowledged before the interrupt.
            with session(url) as client:
                client.rpc("thread/resume", {"threadId": tid}, "ThreadResumeResponse")
                params = {"threadId": tid, "input": [{"type": "text", "text": "busy"}]}
                turn = client.rpc("turn/start", params, "TurnStartResponse")["turn"]
                assert client.receive()["method"] == "turn/started"
                try:
                    assert server.stalled.wait(10)
                    assert post(url, event)[0] == 204
                    assert post(url, {**event, "eventId": "in-flight-duplicate"})[0] == 204
                    jobs = Path(volume, "codex-threads-v1", "webhook-jobs-v1")
                    (job,) = jobs.glob("*/record")
                    assert json.loads(job.read_bytes())["event"] == event
                    assert len(server.samples) == 1
                    ids = {"threadId": tid, "turnId": turn["id"]}
                    client.rpc("turn/interrupt", ids, "TurnInterruptResponse")
                    assert client.receive()["params"]["turn"]["status"] == "interrupted"
                finally:
                    server.release.set()
            # The worker retries without another producer delivery.
            assert wait_for_commit(url, tid, 1) == job.parent.name
            assert len(server.samples) == 2
            request = server.samples[-1]
            assert json.loads(request["input"][-1]["output"])["eventId"] == event["eventId"]
            assert {tool["name"] for tool in request["tools"]} == local_tools
            assert request["reasoning"]["effort"] == "disabled"
            assert "<persistent_mode>" in request["instructions"]
        with test.host(server, volume, extra_env=env) as url:
            assert post(url, {**event, "eventId": "delivery-2"})[0] == 204
            assert len(server.samples) == 2
            with session(url) as client:
                thread = client.rpc("thread/resume", {"threadId": tid}, "ThreadResumeResponse")["thread"]
                assert len(thread["turns"]) == 1
        opted_in = {**env, "CODEX_EVENTS_WEBHOOK_ENABLE_TOOLS": "1"}
        with test.host(server, volume, extra_env=opted_in) as url:
            second = {**event, "eventId": "delivery-3", "data": {**event["data"], "message_id": "msg2"}}
            assert post(url, second)[0] == 204
            assert wait_for_commit(url, tid, 2) != job.parent.name
            assert len(server.samples) == 3
            assert {tool["name"] for tool in server.samples[-1]["tools"]} == local_tools | {
                "mcp__remote__echo"
            }
            assert not any(r["method"] == "tools/call" for r in server.mcp_requests)

        # A local delegation on a webhook without remote tools must not
        # reopen MCP connections from the deployment configuration.
        from test_agents import call

        child_tools = Queue()

        class Delegating(Events):
            def respond(self, step):
                sample = self.server.samples[step - 1]
                last = sample["input"][-1]
                if last.get("role") == "user":
                    child_tools.put({tool["name"] for tool in sample["tools"]})
                    return super().respond(step)
                if last.get("call_id") == "delegate":
                    child = json.loads(last["output"])["agent_id"]
                    item = call("collect", "wait_agent", targets=[child])
                elif last.get("call_id") == "collect":
                    super().respond(4)
                    replies.put(4)
                    return
                else:
                    item = call("delegate", "spawn_agent", message="Report available tools")
                self.start()
                payload = {"id": f"resp_{step}", "output": [dict(item, id=f"item_{step}")]}
                self.wfile.write(json.dumps(payload).encode())

        server.RequestHandlerClass = Delegating
        with test.host(server, volume, extra_env=env) as url:
            third = {**event, "eventId": "delivery-4", "data": {**event["data"], "message_id": "msg3"}}
            assert post(url, third)[0] == 204
            assert child_tools.get(timeout=10) == set(test.DURABLE_AGENT_TOOLS)
            wait_for_commit(url, tid, 3)


    check_consumed_long_turn(post, opted_in, event)


def check_consumed_long_turn(post, config, event):
    """A queued child triggers one effect across the former 32-sample limit and a restart."""
    from test_recovery import recovery

    channel = "irc.fixture.#room"
    first = {**event, "data": {**event["data"], "channel_id": channel}}
    second = {**first, "eventId": "queued-limit",
              "data": {**first["data"], "message_id": "queued-limit", "text": "follow-up action"}}
    third = {**first, "eventId": "after-limit",
             "data": {**first["data"], "message_id": "after-limit", "text": "independent"}}
    consumed = Event()

    class LongTurn(test.Mock):
        def respond(self, step):
            prompt = json.dumps(self.server.samples[-1]["input"])
            if step == 1:
                self.server.stalled.set()
                assert self.server.release.wait(10)
            if step == 2:
                assert "queued-limit" in prompt
                consumed.set()
            if step <= 32:
                item = test.call(f"limit-call-{step}", "child-effect" if step == 2 else "loop")
            else:
                item = test.message("next turn")
            self.start()
            data = {"id": f"response_{step}", "output": [dict(item, id=f"msg_{step}")]}
            self.wfile.write(json.dumps(data).encode())

    with test.fixture() as server, TemporaryDirectory() as volume:
        server.RequestHandlerClass = LongTurn
        with test.host(server, volume) as url, session(url) as client:
            tid = start(client)
        env = {**config, "CODEX_EVENTS_WEBHOOK_THREAD": tid, "CODEX_EVENTS_WEBHOOK_SOURCE": "weechat",
               "CODEX_EVENTS_WEBHOOK_FILTER": json.dumps({"channel_id": channel}),
               "CODEX_EVENTS_WEBHOOK_OPERATOR_FILTER": json.dumps({"sender_id": "sender1"})}
        store = Path(volume, "codex-threads-v1")
        with test.host(server, volume, extra_env=env) as url, session(url) as observer:
            observer.rpc("thread/resume", {"threadId": tid}, "ThreadResumeResponse")
            assert post(url, first)[0] == 204
            assert server.stalled.wait(10)
            try:
                assert post(url, second)[0] == 204
            finally:
                server.release.set()
            assert consumed.wait(10)
            deadline = time.monotonic() + 30
            while recovery(observer, tid)["recovery"] is not None:
                assert time.monotonic() < deadline
                time.sleep(0.1)
            records = list((store / "webhook-dead-letter-v1").glob("*/record"))
            assert not records, records
            assert len(server.samples) == 33
            params = {"threadId": tid, "includeTurns": True}
            thread = observer.rpc("thread/read", params, "ThreadReadResponse")["thread"]
            assert [turn["status"] for turn in thread["turns"]] == ["completed"]
        # A different replica or a duplicate delivery must not resurrect either job.
        with test.host(server, volume, extra_env=env) as url, session(url) as observer:
            observer.rpc("thread/resume", {"threadId": tid}, "ThreadResumeResponse")
            for message in (first, second, third):
                assert post(url, message)[0] == 204
            deadline = time.monotonic() + 15
            while list((store / "webhook-jobs-v1").glob("*/record")):
                assert time.monotonic() < deadline
                time.sleep(0.1)
            assert len(server.samples) == 34
            assert "after-limit" in json.dumps(server.samples[-1]["input"])
            assert sum("child-effect" in json.dumps(r) for r in server.mcp_requests) == 1
            assert recovery(observer, tid)["recovery"] is None
            print("Consumed follow-up retirement and independent queue drain passed")


if __name__ == "__main__":
    webhook_restart()
    explicit()
    automatic()
    print(
        "Wasmer MCP event activation, cancellation, retry, wake deduplication and stale socket checks passed"
    )
