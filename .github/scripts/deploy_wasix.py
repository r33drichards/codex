#!/usr/bin/env python3
"""Stage the WASIX test app on Wasmer Edge, then activate a healthy version."""

import json
import os
import re
import subprocess
import tempfile
import time
from pathlib import Path
from urllib.error import URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

APP_ID = "da_K53IxtPUkwkl"
LIVE_URL = "https://codex-wasix-test-21bdc670.wasmer.app"


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def wait_for_version(origin, version, timeout=180):
    url = urlsplit(origin)
    if (
        url.scheme != "https"
        or not re.fullmatch(r"[a-zA-Z0-9.-]+\.wasmer\.app", url.netloc)
        or url.path not in ("", "/")
        or url.query
        or url.fragment
    ):
        raise SystemExit("Unexpected Wasmer deployment URL")
    health = Request(origin.rstrip("/") + "/health", headers={"Cache-Control": "no-cache"})
    client = build_opener(NoRedirect)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with client.open(health, timeout=10) as response:
                if (
                    response.status == 200
                    and response.headers.get("X-Edge-App-Version-Id") == version
                    and response.read(3) == b"ok"
                ):
                    print(f"Verified {version} at {health.full_url}")
                    return
        except (URLError, TimeoutError, ConnectionError):
            pass
        time.sleep(5)
    raise SystemExit(f"Health check for {version} failed at {health.full_url}")


def stage():
    args = [
        "wasmer",
        "deploy",
        "--path",
        str(Path("app.edge.yaml").resolve()),
        "--non-interactive",
        "--no-default",
        # The CLI reachability wait fails for non-default staged versions
        # (first main deploy, run 50133929636); wait_for_version below
        # performs the health check instead.
        "--no-wait",
        "--no-persist-id",
        "--quiet",
        "--format",
        "json",
    ]
    # Prefer a Wasmer-managed APP_TOKEN. The test app also supports a
    # dedicated GitHub secret when Wasmer's secrets service is unavailable.
    token = os.environ.pop("WASMER_APP_TOKEN", "")
    if token and not re.fullmatch(r"[A-Za-z0-9_-]{32,128}", token):
        raise SystemExit("Use a random 32–128 character URL-safe WASMER_APP_TOKEN")
    if token and token == os.environ["WASMER_TOKEN"]:
        raise SystemExit("The app token must be distinct from the Wasmer deployment token")

    with tempfile.TemporaryDirectory() as directory:
        if token:
            env_file = Path(directory) / "runtime.env"
            env_file.write_text(f"APP_TOKEN={token}\n", encoding="ascii")
            args.extend(["--env-file", str(env_file)])
        # The CLI's deployment JSON contains the runtime configuration.
        # Keep it out of Actions logs, outputs and build artifacts.
        result = subprocess.run(args, stdout=subprocess.PIPE, check=True)
        release = json.loads(result.stdout)
    if (release.get("app") or {}).get("id") != APP_ID:
        raise SystemExit("Wasmer returned a version for an unexpected app")
    version = release["id"]
    if not re.fullmatch(r"dav_[A-Za-z0-9]+", version):
        raise SystemExit("Unexpected Wasmer version ID")
    return version, release["url"]


def active_version():
    result = subprocess.run(
        ["wasmer", "app", "get", APP_ID],
        stdout=subprocess.PIPE, text=True, check=True,
    )
    match = re.search(r"active_version:\s*\n\s*id: (dav_[A-Za-z0-9]+)", result.stdout)
    return match.group(1) if match else None


def main():
    if not os.environ.get("WASMER_TOKEN"):
        raise SystemExit("Configure the WASMER_TOKEN Actions secret in the wasmer-edge environment")
    previous = active_version()
    version, _preview = stage()
    # Wasmer returns the live domain as the release URL even for a
    # --no-default staged version, so the staged version cannot be
    # health-checked before activation (run 50140731145: /health kept
    # serving the previous version ID). Activate, verify the live
    # domain serves the new version, and roll back on failure.
    print(f"Activating staged version {version} (previous: {previous})")
    subprocess.run(["wasmer", "app", "version", "activate", version], check=True)
    try:
        wait_for_version(LIVE_URL, version)
    except SystemExit:
        if previous and previous != version:
            print(f"Rolling back to {previous}")
            subprocess.run(
                ["wasmer", "app", "version", "activate", previous], check=True
            )
            wait_for_version(LIVE_URL, previous)
        raise


if __name__ == "__main__":
    main()
