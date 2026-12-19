"""Verify persisted Codex turns across two Wasmer Edge versions with a stateless fixture."""

import json
import re
import secrets
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from functools import partial
from threading import Barrier
from uuid import UUID

from websockets.sync.client import connect

JWT_PATTERN = re.compile(r"[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+")


class _Failure(RuntimeError):
    """Only static diagnostics may escape the WebSocket session."""


def _require(condition, message):
    if not condition:
        raise _Failure(message)


@contextmanager
def _session(origin, version, token):
    host = re.fullmatch(r"https://([a-zA-Z0-9.-]+\.wasmer\.app)/?", origin)
    _require(host and version, "Expected a Wasmer Edge origin and version")
    headers = {"Authorization": "Bearer " + token, "Cache-Control": "no-cache"}
    try:
        with connect(
            f"wss://{host[1]}/", additional_headers=headers, open_timeout=45, close_timeout=5
        ) as ws:
            _require(
                ws.response.headers.get("X-Edge-App-Version-Id") == version,
                "Missing or unexpected WebSocket version",
            )
            client = _Client(ws)
            client.rpc(
                "initialize",
                {
                    "clientInfo": {"name": "edge-volume-smoke", "version": "1"},
                    "capabilities": {
                        "optOutNotificationMethods": [
                            "thread/started",
                            "thread/status/changed",
                            "thread/closed",
                        ]
                    },
                },
            )
            ws.send('{"method":"initialized"}')
            yield client
    except _Failure:
        raise
    except Exception as exc:  # noqa: BLE001 - transport errors can expose credentials
        raise _Failure(f"Persistence WebSocket failed ({type(exc).__name__})") from None


class _Client:
    def __init__(self, ws):
        self.ws = ws
        self.sequence = 0

    def rpc(self, method, params, *, expected_error=None, racing=False):
        self.sequence += 1
        self.ws.send(json.dumps({"id": self.sequence, "method": method, "params": params}))
        reply = json.loads(self.ws.recv(timeout=110))
        _require(reply.get("id") == self.sequence, "Mismatched WebSocket reply")
        # Both sockets opened the same empty thread. A fast winner can publish
        # before its peer even starts inference. Only accept the stale-write
        # rejection here, and still verify the sole winner by reading it back.
        if racing and method == "turn/start" and "result" not in reply and reply.get("error") == {
            "code": -32000,
            "message": "Thread changed, full or busy. Reconnect and resume.",
        }:
            return None
        if expected_error is not None:
            _require(
                "result" not in reply and reply.get("error", {}).get("code") == expected_error,
                "Expected an unknown-thread error for an ephemeral thread",
            )
            return
        _require("result" in reply and "error" not in reply, method + " failed")
        return reply["result"]

    def start(self, *, ephemeral=False):
        result = self.rpc("thread/start", {"ephemeral": True} if ephemeral else {})
        thread = result["thread"]
        _require(result["model"] == "fixture", "Unexpected model on start")
        _require(
            thread["ephemeral"] is ephemeral and thread["turns"] == [],
            "Unexpected initial thread state",
        )
        self.thread_id = thread["id"]
        _require(str(UUID(self.thread_id)) == self.thread_id, "Invalid thread ID")
        return self.thread_id

    def resume(self, thread_id, turns, *, exclude=False):
        params = {"threadId": thread_id}
        if exclude:
            params["excludeTurns"] = True
        result = self.rpc("thread/resume", params)
        thread = result["thread"]
        _require(result["model"] == "fixture", "Unexpected model on resume")
        _require(thread["id"] == thread_id and thread["ephemeral"] is False, "Wrong thread")
        _require(thread["turns"] == ([] if exclude else turns), "Restored turns differ")
        self.thread_id = thread_id

    def turn(self, text, answer, *, racing=False):
        params = {"threadId": self.thread_id, "input": [{"type": "text", "text": text}]}
        accepted = self.rpc("turn/start", params, racing=racing)
        if accepted is None and racing:
            return None
        turn_id = accepted["turn"]["id"]
        started = False
        while True:
            event = json.loads(self.ws.recv(timeout=110))
            data = event["params"]
            _require(data["threadId"] == self.thread_id, "Thread changed during turn")
            if event["method"] == "turn/started":
                _require(not started and data["turn"]["id"] == turn_id, "Unexpected turn start")
                started = True
            elif event["method"] == "turn/completed":
                turn = data["turn"]
                _require(started and turn["id"] == turn_id, "Unexpected turn completion")
                break

        if racing and turn["status"] == "failed":
            _require(
                "could not be committed" in turn["error"]["message"], "Expected commit failure"
            )
        else:
            _require(turn["status"] == "completed", "Model turn failed")
        # Even the losing writer must have finished inference before its commit failed.
        items = turn["items"]
        _require(
            len(items) == 1 and items[0]["type"] == "agentMessage" and items[0]["text"] == answer,
            "Fixture answer mismatch",
        )
        # The WASIX transcript prepends the original user input to the public completion.
        user = {
            "id": "user-" + turn_id,
            "type": "userMessage",
            "clientId": None,
            "content": [{"type": "text", "text": text, "text_elements": []}],
        }
        return {**turn, "items": [user, *items]}


def seed(origin, version, token):
    """Write a nonce on the original version and verify both persistence modes."""
    session = partial(_session, origin, version, token)
    nonce = secrets.token_hex(16)
    with session() as client:
        ephemeral = client.start(ephemeral=True)
    with session() as client:
        thread = client.start()
        first = client.turn("Remember " + nonce, "Stored " + nonce)
    with session() as client:
        client.rpc("thread/resume", {"threadId": ephemeral}, expected_error=-32602)
        client.resume(thread, [first])
    return {
        "version": version,
        "thread": thread,
        "ephemeral": ephemeral,
        "first": first,
        "nonce": nonce,
    }


def _recall(session, thread, first, nonce, *, exclude=False, ephemeral=None):
    with session() as client:
        if ephemeral:
            client.rpc("thread/resume", {"threadId": ephemeral}, expected_error=-32602)
        client.resume(thread, [first], exclude=exclude)
        # The stateless fixture can only answer from the original model input.
        second = client.turn("Recall the value", nonce)
        _require(second["id"] != first["id"], "Turn ID repeated")
    with session() as client:
        client.resume(thread, [first, second])


def _race(session):
    gate = Barrier(2, timeout=25)

    def write(client):
        nonce = secrets.token_hex(16)
        gate.wait()
        turn = client.turn("Remember " + nonce, "Stored " + nonce, racing=True)
        return turn, nonce

    with session() as a, session() as b:
        thread = a.start()
        b.resume(thread, [])
        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(write, [a, b]))
    accepted = [(turn, nonce) for turn, nonce in outcomes if turn is not None]
    winners = [(turn, nonce) for turn, nonce in accepted if turn["status"] == "completed"]
    _require(len(winners) == 1, "Expected exactly one committed writer")
    _require(len({turn["id"] for turn, _ in accepted}) == len(accepted), "Writers shared a turn ID")
    winner, nonce = winners[0]
    with session() as client:
        client.resume(thread, [winner])
    _recall(session, thread, winner, nonce, exclude=True)


def check(origin, version, token, state):
    """Verify recall after rollout and ensure concurrent writers cannot overwrite a turn."""
    _require(version != state["version"], "Expected a new version after rollout")
    session = partial(_session, origin, version, token)
    _recall(session, state["thread"], state["first"], state["nonce"], ephemeral=state["ephemeral"])
    _race(session)
