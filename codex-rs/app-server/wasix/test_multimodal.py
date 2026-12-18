"""Verify v2 media input, request validation and durable replay in Wasmer."""

import json
import wave
from base64 import b64encode
from io import BytesIO
from tempfile import TemporaryDirectory, TemporaryFile

import test
from test_resume import session, start

PNG = (
    "data:image/png;base64,"
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
)
IMAGE = "https://media.example.invalid/sample.png"


def audio_url(size):
    buffer = BytesIO()
    with wave.open(buffer, "wb") as wav:
        wav.setnchannels(1)
        wav.setsampwidth(2)
        wav.setframerate(16000)
        wav.writeframes(bytes(size))
    return "data:audio/wav;base64," + b64encode(buffer.getvalue()).decode()


class MediaModel(test.Mock):
    def respond(self, step):
        self.start()
        output = [dict(test.message("ok"), id=f"item-{step}")]
        self.wfile.write(json.dumps({"id": f"resp-{step}", "output": output}).encode())


def submit(client, tid, parts):
    params = {"threadId": tid, "input": parts}
    turn = client.rpc("turn/start", params, "TurnStartResponse")["turn"]
    while True:
        event = client.receive()
        method = event["method"]
        test.validator(test.NOTIFICATIONS[method]).validate(event["params"])
        assert event["params"]["threadId"] == tid
        if method == "turn/completed":
            completed = event["params"]["turn"]
            assert completed["id"] == turn["id"] and completed["status"] == "completed"
            assert completed["items"][-1]["text"] == "ok"
            break


def invalid_inputs(client, tid):
    for part in (
        {"type": "localImage", "path": "/private.png"},
        {"type": "localAudio", "path": "/private.wav"},
        {"type": "image", "url": "file:///private.png"},
        {"type": "image", "url": "http://127.0.0.1/test.png"},
        {"type": "image", "url": "https://user:private@example.invalid/test.png"},
        {"type": "image", "url": "data:image/png;base64,not-base64!"},
        {"type": "image", "url": PNG.replace("png", "jpeg")},
        {"type": "image", "url": IMAGE, "detail": "bad"},
        {"type": "audio", "url": PNG},
        {"type": "image", "url": IMAGE, "fileId": "file-1"},
        {"type": "image", "fileId": "../private"},
        {"type": "audio", "url": audio_url(2 * 1024 * 1024)},
    ):
        params = {"threadId": tid, "input": [{"type": "text", "text": "inspect"}, part]}
        request = client.send("turn/start", params)
        reply = client.receive()
        assert reply["id"] == request and reply["error"]["code"] == -32602
        assert "private" not in json.dumps(reply) and "base64" not in json.dumps(reply)
    repeated = [{"type": "image", "fileId": "file-1"}] * 9
    assert client.rpc("turn/start", {"threadId": tid, "input": repeated}) == -32602


def check(server, volume, trace):
    server.RequestHandlerClass = MediaModel
    wav = audio_url(210000)  # Above the usual 256 KiB frame limit after encoding.
    parts = [
        {"type": "image", "url": PNG},
        {"type": "text", "text": "inspect", "text_elements": []},
        {"type": "audio", "url": wav},
        {"type": "image", "url": IMAGE, "detail": "low"},
        {"type": "image", "fileId": "file-photo", "detail": "original"},
        {"type": "audio", "fileId": "file-clip"},
    ]
    model = [
        {"type": "input_image", "image_url": PNG, "detail": "high"},
        {"type": "input_text", "text": "inspect"},
        {"type": "input_audio", "audio_url": wav},
        {"type": "input_image", "image_url": IMAGE, "detail": "low"},
        {"type": "input_image", "file_id": "file-photo", "detail": "original"},
        {"type": "input_audio", "file_id": "file-clip"},
    ]
    with test.host(server, volume, hook_trace=trace) as url, session(url) as client:
        tid = start(client)
        invalid_inputs(client, tid)
        assert not server.samples
        submit(client, tid, parts)
        assert server.samples[0]["input"][-1]["content"] == model
    with test.host(server, volume, hook_trace=trace) as url, session(url) as client:
        resumed = client.rpc("thread/resume", {"threadId": tid}, "ThreadResumeResponse")
        assert resumed["thread"]["turns"][0]["items"][0]["content"] == parts
        submit(client, tid, [{"type": "image", "url": PNG}])
        inputs = [m["content"] for m in server.samples[-1]["input"] if m.get("role") == "user"]
        assert inputs == [model, [model[0]]]
    trace.seek(0)
    for destination in (trace.read(), json.dumps(server.mcp_requests).encode()):
        assert all(value not in destination for value in (b"base64", b"file-clip", IMAGE.encode()))


if __name__ == "__main__":
    with test.fixture() as server, TemporaryDirectory() as volume, TemporaryFile() as trace:
        check(server, volume, trace)
    print("Wasmer multimodal validation, image-only turn, audio and durable replay passed")
