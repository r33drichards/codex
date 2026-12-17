"""Exercise the packaged synthetic provider and WASIX server over loopback."""

import json
import os
import secrets
import socket
import subprocess
import time
from contextlib import closing, contextmanager
from http.client import HTTPConnection
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from uuid import uuid4

import test
from test_heartbeat import TOKEN, heartbeat, tick
from test_resume import resume, session, start

RECALL = "Recall the value"


@contextmanager
def provider():
    binary = os.environ.get("FIXTURE_WASM", "fixture/target/durable-fixture.webc")
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    process = subprocess.Popen(
        ["wasmer", "run", "--offline", "--net", f"--env=PORT={port}", binary]
    )
    try:
        for _ in range(300):
            assert process.poll() is None, "Provider exited during startup"
            try:
                with closing(HTTPConnection("127.0.0.1", port, timeout=1)) as conn:
                    conn.request("GET", "/health")
                    response = conn.getresponse()
                    assert response.status == 200 and response.read() == b"ok"
                    break
            except OSError:
                time.sleep(0.2)
        else:
            raise TimeoutError("Provider did not become ready")
        yield SimpleNamespace(server_port=port)
    finally:
        process.terminate()
        process.wait(timeout=10)


def message(role, text):
    kind = "input_text" if role == "user" else "output_text"
    return {"type": "message", "role": role, "content": [{"type": kind, "text": text}]}


def heartbeat_contract(server):
    nonce = secrets.token_hex(16)
    tid = str(uuid4())
    envelope = (
        f"<heartbeat>\n  <automation_id>{tid}</automation_id>\n"
        "  <current_time_iso>2028-02-29T04:05:06Z</current_time_iso>\n"
        f"  <instructions>\n{RECALL}\n  </instructions>\n</heartbeat>\n"
    )
    seed = [message("user", "Remember " + nonce), message("assistant", "Stored " + nonce)]
    first = message("user", envelope)
    reply = message("assistant", nonce)
    second = message("user", envelope.replace("04:05:06", "04:06:06"))

    def request(history, status=200):
        body = json.dumps({"model": "fixture", "input": history})
        with closing(HTTPConnection("127.0.0.1", server.server_port, timeout=5)) as conn:
            conn.request("POST", "/responses", body, {"Content-Type": "application/json"})
            response = conn.getresponse()
            assert response.status == status, response.status
            if status == 200:
                data = json.load(response)
                assert data["output"][0]["content"] == [{"type": "output_text", "text": nonce}]
                assert data["id"] == f"resp_fixture_{len(history) // 2 + 1}"
            else:
                assert not response.read()

    request(seed + [first])
    request(seed + [first, reply, second])
    request(seed + [first, reply] * 63 + [second])
    for invalid in (
        envelope.rstrip("\n"),
        envelope + "\n",
        envelope + "extra",
        envelope.replace(RECALL, "different instruction"),
        envelope.replace(tid, "bad-id"),
        envelope.replace(tid, tid.replace("-", "")),
        envelope.replace("2028-02-29", "2027-02-29"),
        envelope.replace("04:05:06", "24:05:06"),
        envelope.replace("06Z", "06+00:00"),
        envelope.replace("06Z", "06.001Z"),
    ):
        request(seed + [message("user", invalid)], 422)
    for invalid in (
        [first],
        [seed[0], reply, first],
        seed + [first, reply],
        seed + [first, message("assistant", "other"), second],
        seed + [first, reply, message("user", envelope.replace(tid, str(uuid4())))],
        seed + [first, reply] * 64 + [second],
        [message("user", "durable-first"), message("assistant", "durable-first-ok"), first],
        [message("user", "Remember invalid"), message("assistant", "Stored invalid"), first],
    ):
        request(invalid, 422)


def remember(url, scheduled=False):
    with session(url) as client:
        status = client.rpc("mcpServerStatus/list", {}, "ListMcpServerStatusResponse")
        assert status["data"][0]["tools"] == {}
        tid = start(client)
        nonce = secrets.token_hex(16)
        prompt = "Remember " + nonce
        first = client.turn(tid, prompt, "Stored " + nonce)
        if scheduled:
            heartbeat(client, "set", tid, instructions=RECALL, rrule="FREQ=DAILY")
        return tid, nonce, (prompt, first)


def main():
    with TemporaryDirectory() as volume:
        with provider() as server, test.host(server, volume, heartbeat_token=TOKEN) as url:
            heartbeat_contract(server)
            tid, nonce, first = remember(url, scheduled=True)
            plain_id, plain_nonce, original = remember(url)

        # Both processes restart before recall. Only the shared volume survives.
        with provider() as server, test.host(server, volume, heartbeat_token=TOKEN) as url:
            assert tick(url) == 200
            with session(url) as client:
                result = client.rpc("thread/resume", {"threadId": tid}, "ThreadResumeResponse")
                initial, scheduled = result["thread"]["turns"]
                assert initial["id"] == first[1]["id"]
                run = heartbeat(client, "get", tid)["lastRun"]
                assert run["status"] == scheduled["status"] == "completed"
                assert run["turnId"] == scheduled["id"]
                prompt, answer = scheduled["items"]
                assert f"<automation_id>{tid}</automation_id>" in prompt["content"][0]["text"]
                assert answer["type"] == "agentMessage" and answer["text"] == nonce
            with session(url) as client:
                resume(client, plain_id, [original])
                recalled = client.turn(plain_id, RECALL, plain_nonce)
            with session(url) as client:
                resume(client, plain_id, [original, (RECALL, recalled)])
    print("Packaged fixture heartbeat and ordinary recall passed across Wasmer restarts")


if __name__ == "__main__":
    main()
