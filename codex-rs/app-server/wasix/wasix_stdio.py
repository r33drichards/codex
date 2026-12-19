"""Bridge a local SDK's newline-delimited app-server protocol to one WASIX socket."""

import json
import os
import sys
import threading
from urllib.parse import urlsplit

from websockets.sync.client import connect


def endpoint(url):
    parts = urlsplit(url)
    loopback = parts.scheme == "ws" and parts.hostname in ("localhost", "127.0.0.1", "::1")
    if not (parts.scheme == "wss" or loopback) or parts.username is not None or not parts.hostname:
        raise ValueError("Expected wss or loopback ws")
    return url


def forward_input(socket):
    try:
        # Read on a separate raw descriptor so an idle stdin cannot delay
        # notifications or keep the process alive after a server disconnect.
        with os.fdopen(os.dup(0), "rb") as source:
            while line := source.readline(4 * 1024 * 1024 + 1):
                if not line.endswith(b"\n"):
                    break
                socket.send(line[:-1].decode("utf-8"))
    except Exception:
        # Keep diagnostics free of headers and message bodies.
        print("WASIX input closed", file=sys.stderr)
    finally:
        socket.close()


def main():
    url = endpoint(os.environ["CODEX_WASIX_URL"])
    token = os.environ.pop("CODEX_WASIX_JWT")
    if not token or any(c.isspace() for c in token):
        raise ValueError("Invalid token")
    with connect(
        url,
        additional_headers={"Authorization": f"Bearer {token}"},
        max_size=32 * 1024 * 1024,
    ) as socket:
        threading.Thread(target=forward_input, args=(socket,), daemon=True).start()
        for message in socket:
            # A WebSocket frame can span multiple lines. Preserve one JSON
            # value per SDK record in both directions.
            print(json.dumps(json.loads(message), separators=(",", ":")), flush=True)


if __name__ == "__main__":
    try:
        main()
    except Exception:
        sys.exit("WASIX connection failed. Check CODEX_WASIX_URL and CODEX_WASIX_JWT.")
