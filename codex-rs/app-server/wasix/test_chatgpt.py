"""Exercise the loopback-auth example under Wasmer with simulated OAuth."""

import json
import os
import secrets
import subprocess
import sys
import time
from base64 import urlsafe_b64encode
from pathlib import Path
from tempfile import TemporaryDirectory, TemporaryFile
from threading import Event
from unittest.mock import patch
from urllib.parse import parse_qsl
from uuid import UUID

import chatgpt_login
import test
from test_events import session as experimental_session
from test_heartbeat import TOKEN, heartbeat, tick
from test_resume import session, start
from websockets.sync.client import connect

AUTH_KEY = secrets.token_hex(32)
CLIENT_ID = "app_EMoamEEZ73f0CkXaXp7hrann"
DEVICE = {"type": "chatgptDeviceCode"}
EMAIL = "fixture@example.invalid"
ACCOUNT = "fixture-workspace"
CODE = "fixture-code+&="
VERIFIER = "fixture-pkce-verifier"


def encode(value):
    return urlsafe_b64encode(json.dumps(value).encode()).decode().rstrip("=")


JWT_HEADER = encode({"typ": "JWT", "alg": "RS256"})


def tokens(version, account=ACCOUNT):
    claims = {
        "email": EMAIL if account == ACCOUNT else "second@example.invalid",
        "exp": int(time.time()) + 3600,
        "https://api.openai.com/auth": {
            "chatgpt_account_id": account,
            "chatgpt_user_id": "fixture-user" if account == ACCOUNT else "second-user",
            "chatgpt_plan_type": "plus",
        },
    }

    def jwt(kind):
        payload = encode(dict(claims, jti=f"{kind}-{version}"))
        return f"{JWT_HEADER}.{payload}.c2ln"

    return {
        "id_token": jwt("id"),
        "access_token": jwt("access"),
        "refresh_token": f"fixture-refresh-{version}",
    }


def check_private(value):
    data = value if isinstance(value, bytes) else json.dumps(value).encode()
    for secret in (
        AUTH_KEY,
        TOKEN,
        test.TEST_TOKEN,
        "mcp-test",
        "fixture-device-",
        "FIXTURE-",
        CODE,
        VERIFIER,
        JWT_HEADER,
        "fixture-refresh-",
    ):
        assert secret is None or secret.encode() not in data, "Private fixture data leaked"


class ChatGPT(test.Mock):
    def do_GET(self):
        assert self.path == "/backend-api/wham/accounts/check"
        assert self.headers["Authorization"] == "Bearer " + self.server.tokens["access_token"]
        account = getattr(self.server, "expected", ACCOUNT)
        assert self.headers["ChatGPT-Account-ID"] == account
        assert "X-OpenAI-Account-Routing-Override" not in self.headers
        self.server.discoveries.append(len(self.server.grants))
        return self.reply(
            200,
            accounts=[
                {
                    "id": account,
                    "account_routing_override": "us_cr",
                    "workspace_backend_origin": "NO_CONSTRAINT",
                }
            ],
        )

    def reply(self, status, **fields):
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(fields).encode())

    def do_POST(self):
        server = self.server
        raw = self.rfile.read(int(self.headers["Content-Length"]))
        form = self.headers.get_content_type() == "application/x-www-form-urlencoded"
        body = dict(parse_qsl(raw.decode())) if form else json.loads(raw)
        if self.path in ("/mcp", "/backend-api/codex/responses"):
            check_private(body)
            check_private({k: v for k, v in self.headers.items() if k.lower() != "authorization"})
            if self.path == "/mcp":
                assert "ChatGPT-Account-ID" not in self.headers
                assert "X-OpenAI-Account-Routing-Override" not in self.headers
                return self.mcp(body)  # Also checks the distinct MCP bearer.
            assert self.headers["Authorization"] == "Bearer " + server.tokens["access_token"]
            assert self.headers["ChatGPT-Account-ID"] == ACCOUNT
            assert self.headers["X-OpenAI-Account-Routing-Override"] == "us_cr"
            assert list(body)[:2] == ["model", "stream"]
            assert body["stream"] and not body["store"]
            if body["model"] == "gpt-6.3-astra":
                assert self.headers["x-openai-internal-codex-responses-lite"] == "true"
                assert self.headers["thread-id"] == body["prompt_cache_key"]
                assert "tools" not in body and "instructions" not in body
                assert not body["parallel_tool_calls"] and body["reasoning"]["context"] == "all_turns"
                tools, instructions = body["input"][:2]
                assert tools["type"] == "additional_tools"
                assert tools["tools"][0]["name"] == "functions"
                assert tools["tools"][0]["tools"][0]["name"] == test.MODEL_TOOL
                assert instructions["role"] == "developer"
            else:
                assert body["model"] == "fixture"
                assert "x-openai-internal-codex-responses-lite" not in self.headers
            server.samples.append(body)
            # Reject the first request, then replay the shared JSON tool and SSE fixtures.
            # Reject all later attempts to exercise retry limits and interruption.
            step = len(server.samples) - 1
            if step == 0 or step > 5:
                return self.reply(401, error={"message": VERIFIER})
            if step in (1, 2):
                # A streaming ChatGPT response can arrive without an SSE media type.
                # The generic API-key fixture still exercises single-document JSON.
                self.send_response(200)
                self.end_headers()
                item = dict(test.SAMPLES[step - 1][0], id=f"item_{step}_0")
                if step == 1 and body["model"] == "gpt-6.3-astra":
                    item["namespace"] = "functions"
                self.event("response.output_item.done", output_index=0, item=item)
                self.event("response.completed", response={"id": f"resp_{step}", "status": "completed"})
                return
            return self.respond(step)

        assert "Authorization" not in self.headers and "ChatGPT-Account-ID" not in self.headers
        if self.path == "/api/accounts/deviceauth/usercode":
            assert body == {"client_id": CLIENT_ID}
            server.attempt += 1
            server.pending.clear()
            server.device = {
                "device_auth_id": f"fixture-device-{server.attempt}",
                "user_code": f"FIXTURE-{server.attempt}",
            }
            return self.reply(200, interval="1", **server.device)
        if self.path == "/api/accounts/deviceauth/token":
            assert body == server.device
            if not server.approved.is_set():
                server.pending.set()
                return self.reply(403 if server.attempt == 1 else 404)
            return self.reply(
                200, authorization_code=CODE, code_verifier=VERIFIER, code_challenge="challenge"
            )
        assert body["client_id"] == CLIENT_ID
        if self.path == "/oauth/token":
            if body["grant_type"] == "authorization_code":
                assert form and not server.grants
                assert body["code"] == CODE and body["code_verifier"] == VERIFIER
                assert body["redirect_uri"] == server.origin + "/deviceauth/callback"
                server.grants.append("authorization_code")
            else:
                assert not form and body["grant_type"] == "refresh_token"
                assert body["refresh_token"] == server.tokens["refresh_token"]
                if server.refresh_error:
                    return self.reply(server.refresh_error, error="invalid_grant", detail=VERIFIER)
                server.grants.append(body["refresh_reason"])
            server.tokens = tokens(len(server.grants))
            if server.delay_refresh:
                # The issuer already rotated the grant, but the server has no reply yet.
                assert server.grants[-1] == "unauthorized_recovery"
                server.delay_refresh = False
                server.stalled.set()
                assert server.release.wait(20)
            return self.reply(200, **server.tokens)
        if self.path == "/oauth/revoke":
            assert not form and body["token_type_hint"] == "refresh_token"
            assert body["token"] == server.tokens["refresh_token"]
            server.revoked.set()
            return self.reply(200)
        self.send_error(404)


def notification(client, method, schema, **expected):
    event = client.receive()
    check_private(event)
    assert event["method"] == method, event
    test.validator(schema).validate(event["params"])
    for key, value in expected.items():
        assert event["params"][key] == value, event


def read(client, signed_in, refresh=False):
    result = client.rpc("account/read", {"refreshToken": refresh}, "GetAccountResponse")
    check_private(result)
    assert result["requiresOpenaiAuth"]
    account = result["account"]
    if signed_in:
        assert account["type"] == "chatgpt" and account["email"] == EMAIL
        assert account["planType"] == "plus"
    else:
        assert account is None


def login(server, client, url):
    read(client, False)
    assert client.rpc("account/login/start", {"type": "apiKey", "apiKey": "unused"}) == -32602
    assert client.rpc("account/login/cancel", {}) == -32600
    with session(url) as peer:
        for canceler in (client, peer, None):
            result = client.rpc("account/login/start", DEVICE, "LoginAccountResponse")
            login_id = result["loginId"]
            assert str(UUID(login_id)) == login_id and result["type"] == DEVICE["type"]
            assert result["verificationUrl"] == server.origin + "/codex/device"
            assert result["userCode"] == server.device["user_code"]
            assert server.pending.wait(5)
            read(client, False)  # The connection stays responsive while authorization is pending.
            cancel = {"loginId": login_id}
            if canceler is None:
                server.approved.set()
            else:
                reply = canceler.rpc("account/login/cancel", cancel, "CancelLoginAccountResponse")
                assert reply["status"] == "canceled"
            notification(
                client,
                "account/login/completed",
                "AccountLoginCompletedNotification",
                loginId=login_id,
                success=canceler is None,
            )
            if canceler is not None:
                reply = client.rpc("account/login/cancel", cancel, "CancelLoginAccountResponse")
                assert reply["status"] == "notFound" and not server.grants
                # A fresh session must not pick up credentials from a canceled login.
                with session(url) as other:
                    read(other, False)
    notification(
        client, "account/updated", "AccountUpdatedNotification", authMode="chatgpt", planType="plus"
    )
    read(client, True)
    assert server.grants == ["authorization_code"]
    read(client, True, refresh=True)
    assert server.grants == ["authorization_code", "forced"]


def check(server, volume, trace):
    server.RequestHandlerClass = ChatGPT
    server.origin = f"http://127.0.0.1:{server.server_port}"
    server.pending, server.approved, server.revoked = Event(), Event(), Event()
    server.attempt = 0
    server.delay_refresh = False
    server.refresh_error = None
    server.grants = []
    server.discoveries = []
    with test.host(server) as url, session(url) as client:
        assert client.rpc("account/login/start", DEVICE) == -32601

    options = {"chatgpt_key": AUTH_KEY, "heartbeat_token": TOKEN, "hook_trace": trace}
    with test.host(server, volume, **options) as url, session(url) as client:
        login(server, client, url)
        tid = start(client)
        client.turn(tid, "Use echo", "success", calls=("call_json",))
        rejected, retry, follow_up = server.samples
        assert rejected == retry and follow_up != retry
        assert server.grants == ["authorization_code", "forced", "unauthorized_recovery"]
        heartbeat(client, "set", tid, instructions="Check echo again", rrule="FREQ=DAILY")

    for path in Path(volume).rglob("*"):
        if path.is_file():
            check_private(path.read_bytes())

    # An unreadable account must fail closed without overwriting the valid record.
    with (
        test.host(server, volume, chatgpt_key=secrets.token_hex(32)) as url,
        session(url) as client,
    ):
        assert client.rpc("account/read", {}) == -32000

    with test.host(server, volume, **options) as url:
        assert tick(url) == 200  # Must restore the rotated credentials without a WebSocket.
        assert len(server.samples) == 6 and len(server.grants) == 3
        assert server.discoveries == [1, 2, 3, 3]  # New grants and a cold restart.
        assert "Check echo again" in json.dumps(server.samples[3]["input"])
        with session(url) as client:
            read(client, True)
            history = client.rpc("thread/resume", {"threadId": tid}, "ThreadResumeResponse")
            check_private(history)
            first, scheduled = history["thread"]["turns"]
            assert first["items"][-1]["text"] == "success"
            assert scheduled["items"][-1]["text"] == "streamed"
            check_private(client.turn(tid, "Reject both attempts"))
            assert len(server.samples) == 8 and server.samples[-2] == server.samples[-1]
            assert len(server.grants) == 4 and server.grants[-1] == "unauthorized_recovery"
            server.delay_refresh = True
            try:
                check_private(client.turn(tid, "Interrupt during refresh", stall=server.stalled))
            finally:
                server.release.set()
            # The issuer accepts only the latest grant. Interrupting the model request
            # must not discard the rotated token or trigger a second model request.
            read(client, True, refresh=True)
            assert server.grants[4:] == ["unauthorized_recovery", "forced"]
            assert len(server.samples) == 9
            request = client.send("account/logout", {})
            reply = client.receive()
            assert reply == {"id": request, "result": {}} and server.revoked.wait(5)
            notification(
                client,
                "account/updated",
                "AccountUpdatedNotification",
                authMode=None,
                planType=None,
            )
            read(client, False)

    with test.host(server, volume, **options) as url, session(url) as client:
        read(client, False)
        params = {"threadId": start(client), "input": [{"type": "text", "text": "signed out"}]}
        assert client.rpc("turn/start", params) == -32000
        assert len(server.samples) == 9
    trace.seek(0)
    check_private(trace.read())

    # The same managed login can use Responses Lite and replay tool outputs.
    server.grants.clear()
    server.samples.clear()
    server.approved.clear()
    server.delay_refresh = False
    with (
        test.host(server, chatgpt_key="", extra_env={"OPENAI_MODEL": "gpt-6.3-astra"}) as url,
        session(url) as client,
    ):
        login(server, client, url)
        tid = start(client, expect_ephemeral=True, reasoningEffort="high")
        client.turn(tid, "Use echo", "success", calls=("call_json",))
        rejected, retry, follow_up = server.samples
        assert rejected == retry
        assert all(sample["reasoning"]["effort"] == "high" for sample in server.samples)
        assert retry["prompt_cache_key"] == tid
        assert follow_up["input"][:2] == retry["input"][:2]
        assert follow_up["input"][-1]["type"] == "function_call_output"

    # With no volume or key, all sockets share only the current process's login.
    server.grants.clear()
    server.approved.clear()
    with test.host(server, chatgpt_key="") as url, session(url) as client:
        login(server, client, url)
        with session(url) as peer:
            server.refresh_error = 503
            assert peer.rpc("account/read", {"refreshToken": True}) == -32000
            read(client, True)
            server.refresh_error = 400
            read(peer, False, refresh=True)
            read(client, False)

    # Exercise the private terminal helper without an MCP connection or a real login.
    server.grants.clear()
    server.approved.clear()
    server.refresh_error = None
    displayed = []

    def approve(verification, user_code):
        assert verification == server.origin + "/codex/device"
        assert user_code == server.device["user_code"]
        displayed.append(True)
        server.approved.set()

    headers = {"Authorization": "Bearer " + test.TEST_TOKEN}
    with (
        test.host(server, chatgpt_key="", remove_env=("MCP_URL", "MCP_TOOLS", "MCP_TOKEN")) as url,
        patch.object(chatgpt_login, "DEVICE_URL", server.origin + "/codex/device"),
    ):
        for _ in range(2):
            with connect(chatgpt_login.endpoint(url), additional_headers=headers) as ws:
                assert chatgpt_login.login(ws, approve)
        assert displayed == [True]
        assert server.grants == ["authorization_code"]


class Saved(ChatGPT):
    def do_POST(self):
        if self.path not in ("/oauth/token", "/oauth/revoke", "/backend-api/codex/responses"):
            return super().do_POST()
        server = self.server
        raw = self.rfile.read(int(self.headers["Content-Length"]))
        if self.path == "/oauth/token":
            if self.headers.get_content_type() == "application/x-www-form-urlencoded":
                assert dict(parse_qsl(raw.decode()))["code"] == CODE
            else:
                assert json.loads(raw)["refresh_token"] == server.tokens["refresh_token"]
            server.grants.append(server.expected)
            server.tokens = tokens(len(server.grants), server.expected)
            server.logins[server.expected] = server.tokens
            return self.reply(200, **server.tokens)
        if self.path == "/oauth/revoke":
            server.revocations.append(json.loads(raw)["token"])
            return self.reply(200)
        assert self.headers["Authorization"] == "Bearer " + server.tokens["access_token"]
        assert self.headers["ChatGPT-Account-ID"] == server.expected
        check_private(raw)
        self.start(stream=True)
        item = dict(test.message(server.expected), id="item_0")
        self.event("response.output_item.done", output_index=0, item=item)
        self.event("response.completed", response={"id": "resp_0", "status": "completed"})


def check_saved(server, volume):
    server.RequestHandlerClass = Saved
    server.grants, server.logins, server.revocations = [], {}, []
    server.expected = ACCOUNT
    server.approved.set()
    opts = {"chatgpt_key": AUTH_KEY, "extra_env": {"CODEX_CHATGPT_SAVED_ACCOUNTS": "1"}}

    def request(client, method, params):
        rid = client.send(method, params)
        reply = client.receive()
        assert reply.get("id") == rid and "result" in reply
        if method != "accountSession/add":
            check_private(reply)
        return reply["result"]

    def completed(client, result, success=True):
        notification(
            client, "account/login/completed", "AccountLoginCompletedNotification",
            loginId=result["loginId"], success=success,
        )

    def changed(client):
        notification(client, "account/updated", "AccountUpdatedNotification", authMode="chatgpt")

    with test.host(server, volume, **opts) as url, experimental_session(url) as client:
        with session(url) as peer:
            assert peer.rpc("accountSession/list", {}) == -32601
        assert client.rpc("accountSession/add", {}) == -32000
        completed(client, client.rpc("account/login/start", DEVICE, "LoginAccountResponse"))
        changed(client)
        primary = server.tokens
        assert client.rpc("accountSession/add", {"switchToAddedAccount": True}) == -32602
        completed(client, request(client, "accountSession/add", {}), success=False)
        server.logins[ACCOUNT] = primary
        server.expected = "second-workspace"
        added = request(client, "accountSession/add", {})
        assert added["userCode"] == server.device["user_code"]
        completed(client, added)
        listing = request(client, "accountSession/list", {})
        first, second = listing["sessions"]
        assert listing["activeSessionId"] == first["sessionId"]
        assert client.rpc("accountSession/add", {}) == -32000
        second_params = {"sessionId": second["sessionId"], "accountId": "second-workspace"}
        first_params = {"sessionId": first["sessionId"], "accountId": ACCOUNT}
        assert client.rpc("accountSession/switch", dict(second_params, accountId=ACCOUNT)) == -32000
        with experimental_session(url) as peer:
            first_thread = start(peer)
            assert peer.rpc("accountSession/switch", second_params) == -32000
            switched = request(client, "accountSession/switch", second_params)
            assert switched["activeSessionId"] == second["sessionId"]
            changed(client)
            assert client.rpc("thread/resume", {"threadId": first_thread}) < 0
            secondary_thread = start(client)
            client.turn(secondary_thread, "Which account?", server.expected)
            # A peer with the original thread keeps its original billing and storage.
            server.expected, server.tokens = ACCOUNT, primary
            peer.turn(first_thread, "Which account?", ACCOUNT)

    for path in Path(volume).rglob("*"):
        if path.is_file():
            check_private(path.read_bytes())
    server.expected = "second-workspace"
    server.tokens = server.logins[server.expected]
    with test.host(server, volume, **opts) as url, experimental_session(url) as client:
        user = client.rpc("account/read", {"refreshToken": True}, "GetAccountResponse")
        assert user["userId"] == "second-user"
        with experimental_session(url) as peer:
            peer.rpc("thread/resume", {"threadId": secondary_thread}, "ThreadResumeResponse")
            peer.turn(secondary_thread, "Still selected?", server.expected)
        server.expected, server.tokens = ACCOUNT, primary
        request(client, "accountSession/switch", first_params)
        changed(client)
        client.rpc("thread/resume", {"threadId": first_thread}, "ThreadResumeResponse")
        client.turn(first_thread, "Switched back?", ACCOUNT)
        request(client, "account/logout", {})
        notification(client, "account/updated", "AccountUpdatedNotification", authMode=None)
        assert request(client, "accountSession/list", {})["sessions"] == []
        assert set(server.revocations) == {grant["refresh_token"] for grant in server.logins.values()}


def check_release():
    # Run the exact artifact destined for Edge. No network or credentials needed.
    env = {
        "OIDC_ISSUER": "https://example.invalid/realms/test",
        "OIDC_AUDIENCE": "codex",
        "OIDC_SUBJECT": "owner",
        "OPENAI_MODEL": "fixture",
        "MCP_URL": "https://example.invalid/mcp",
        "CODEX_CHATGPT_LOGIN": "1",
    }
    for key, value, diagnostic in (
        ("CODEX_TEST_CHATGPT_ORIGIN", "http://127.0.0.1:8080", "endpoint overrides are disabled"),
        ("CODEX_CHATGPT_HTTPS_PROXY", "https://user@example.invalid", "invalid ChatGPT proxy"),
        ("CODEX_CHATGPT_PROXY_CA_PEM", "unused", "ChatGPT proxy CA requires"),
        ("OIDC_ISSUER", None, "OIDC_ISSUER"),
        ("OIDC_AUDIENCE", None, "OIDC_AUDIENCE"),
        ("OIDC_SUBJECT", None, "OIDC_SUBJECT"),
        ("OPENAI_API_KEY", "fixture", "unset OPENAI_API_KEY"),
        ("RESPONSES_URL", "https://example.invalid", "unset RESPONSES_URL"),
        ("MCP_TOKEN", TOKEN, "separate MCP_TOKEN"),
        ("CODEX_STATE_DIR", "/tmp", "set CODEX_CHATGPT_AUTH_KEY"),
    ):
        options = {**env, key: value}
        if value is None:
            del options[key]
            options["APP_TOKEN"] = secrets.token_hex(32)
        if key == "MCP_TOKEN":
            options["CODEX_HEARTBEAT_TOKEN"] = TOKEN
        args = [
            "wasmer",
            "run",
            *(f"--env={k}={v}" for k, v in options.items()),
            os.environ["WASM"],
        ]
        result = subprocess.run(args, check=False, capture_output=True, timeout=45)
        check_private(result.stderr + result.stdout)
        assert result.returncode != 0 and diagnostic.encode() in result.stderr, key
    print("Release rejects login endpoint overrides, conflicting providers and unsafe credentials")


def main():
    if sys.argv[1:] == ["--check-release"]:
        return check_release()
    with TemporaryDirectory() as volume, test.fixture() as server, TemporaryFile() as trace:
        check(server, volume, trace)
        with TemporaryDirectory() as saved_volume:
            check_saved(server, saved_volume)
    print("ChatGPT device login, refresh, restart, heartbeat, account switching and logout checks passed")


if __name__ == "__main__":
    main()
