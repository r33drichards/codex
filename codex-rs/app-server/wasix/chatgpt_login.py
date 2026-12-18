"""Sign in to one trusted WASIX app from a private terminal."""

import argparse
import json
import os
import re
import sys
import time
from getpass import getpass
from urllib.parse import urlsplit
from uuid import UUID

from websockets.exceptions import WebSocketException
from websockets.sync.client import connect

DEVICE_URL = "https://auth.openai.com/codex/device"


def endpoint(url):
    address = urlsplit(url)
    if (
        not address.hostname
        or address.username is not None
        or address.password is not None
        or address.path not in ("", "/")
        or address.query
        or address.fragment
        or any(c.isspace() or ord(c) < 32 for c in url)
        or not (
            address.scheme == "wss"
            or (address.scheme == "ws" and address.hostname in ("127.0.0.1", "::1", "localhost"))
        )
    ):
        raise ValueError("Use a trusted wss://host/ or ws://127.0.0.1:port/ endpoint")
    return url


def rpc(socket, number, method, params):
    socket.send(json.dumps({"id": number, "method": method, "params": params}))
    deadline = time.monotonic() + 90
    while True:
        reply = json.loads(socket.recv(timeout=max(0, deadline - time.monotonic())))
        if reply.get("id") == number:
            if "result" not in reply:
                raise ValueError("Account operation failed")
            return reply["result"]


def signed_in(socket, number):
    account = rpc(socket, number, "account/read", {}).get("account")
    return bool(account and account["type"] == "chatgpt")


def login(socket, display):
    rpc(socket, 1, "initialize", {"clientInfo": {"name": "wasix-login", "version": "1"}})
    socket.send('{"method":"initialized"}')
    if signed_in(socket, 2):
        return True

    challenge = rpc(socket, 3, "account/login/start", {"type": "chatgptDeviceCode"})
    if (
        challenge["type"] != "chatgptDeviceCode"
        or challenge["verificationUrl"] != DEVICE_URL
        or not re.fullmatch(r"[A-Za-z0-9-]{4,32}", challenge["userCode"])
    ):
        raise ValueError("Unexpected device challenge")
    login_id = str(UUID(challenge["loginId"]))
    display(DEVICE_URL, challenge["userCode"])
    deadline = time.monotonic() + 16 * 60
    while True:
        event = json.loads(socket.recv(timeout=max(0, deadline - time.monotonic())))
        if (
            event.get("method") == "account/login/completed"
            and event["params"].get("loginId") == login_id
        ):
            return event["params"].get("success") is True and signed_in(socket, 4)


def show_challenge(url, code):
    print(f"Open {url} and enter {code} privately. Never share this code.")
    print("Waiting for confirmation. Press Ctrl+C to stop.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("url", type=endpoint, help="WebSocket URL of your private app")
    args = parser.parse_args()
    if not sys.stdout.isatty() or not sys.stdin.isatty():
        sys.exit("Use an interactive private terminal to protect the device code.")
    try:
        token = os.environ.get("CODEX_JWT") or getpass("OIDC access JWT for the private app: ")
        with connect(
            args.url,
            additional_headers={"Authorization": "Bearer " + token},
            open_timeout=20,
        ) as socket:
            if login(socket, show_challenge):
                print("ChatGPT sign-in confirmed by the server.")
                return
    except KeyboardInterrupt:
        sys.exit("Sign-in interrupted. Check account/read before retrying.")
    except (OSError, ValueError, WebSocketException, KeyError, AttributeError, TypeError, EOFError):
        # Socket and JSON errors can contain sensitive server data.
        sys.exit("Could not confirm sign-in. Check the app address, JWT and login settings.")
    sys.exit("Login was not completed.")


if __name__ == "__main__":
    main()
