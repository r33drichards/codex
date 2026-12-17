#!/usr/bin/env python3
"""Verify durable Codex turns across a Wasmer Edge rollout."""

import json
import os
import re
import secrets
import subprocess
import tempfile
import time
from pathlib import Path
from urllib.error import URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener

import yaml

import wasix_persistence

APP_ID = "da_neGIvtaUJM4v"
APP_NAME = "codex-store-f8330fbf7c"
LIVE_URL = f"https://{APP_NAME}.wasmer.app"
FIXTURE = "https://codex-store-fx-f8330fbf7c.wasmer.app"
MANIFEST = Path(__file__).resolve().parents[2] / "codex-rs/app-server/wasix/app.durable.edge.yaml"


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def wait_for_version(version, timeout=180):
    client = build_opener(NoRedirect)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        health = Request(
            f"{LIVE_URL}/health?smoke={secrets.token_hex(12)}",
            headers={"Cache-Control": "no-cache"},
        )
        try:
            with client.open(health, timeout=10) as response:
                if (
                    response.status == 200
                    and response.headers.get("X-Edge-App-Version-Id") == version
                    and response.read(3) == b"ok"
                ):
                    print(f"Verified {version} at {LIVE_URL}/health")
                    return
        except (URLError, TimeoutError, ConnectionError):
            pass
        time.sleep(5)
    raise RuntimeError(f"Health check for {version} failed")


def validate_config(config):
    # Removing or renaming a volume can destroy it, even when staging a release.
    if (
        config.get("app_id") != APP_ID
        or config.get("name") != APP_NAME
        or config.get("owner") != "r33drichards"
    ):
        raise RuntimeError("Unexpected Wasmer app")
    env = config["env"]
    if (
        config.get("volumes") != [{"name": "threads", "mount": "/data"}]
        or config.get("locality") != {"regions": ["fr-roub1"]}
        or env.get("CODEX_STATE_DIR") != "/data"
    ):
        raise RuntimeError("Unexpected Wasmer volume, mount or region")
    if (
        env.get("MCP_URL") != FIXTURE + "/mcp"
        or env.get("RESPONSES_URL") != FIXTURE + "/responses"
        or env.get("OPENAI_MODEL") != "fixture"
        or env.get("OPENAI_API_KEY") != "synthetic-test-only"
    ):
        raise RuntimeError("Unexpected persistence fixture")


def wasmer(*args):
    # Both streams can include private app configuration. Never log them.
    result = subprocess.run(
        ["wasmer", *args], capture_output=True, timeout=240, check=True
    )
    return result.stdout


def active_release():
    app = json.loads(wasmer("app", "get", APP_ID, "--format", "json"))
    if app["id"] != APP_ID or app["url"].rstrip("/") != LIVE_URL:
        raise RuntimeError("Unexpected Wasmer app")
    release = app["active_version"]
    version = release["id"]
    if not re.fullmatch(r"dav_[A-Za-z0-9]+", version):
        raise RuntimeError("Unexpected Wasmer version ID")
    # Preserve this test app's existing bearer. It is separate from the
    # deployment credential and the read-only demo's GitHub secret.
    try:
        config = yaml.safe_load(release["user_yaml_config"])
    except yaml.YAMLError:
        raise RuntimeError("Invalid active app configuration") from None
    validate_config(config)
    token = config["env"].get("APP_TOKEN", "")
    if not re.fullmatch(r"[A-Za-z0-9_-]{32,128}", token) or token == os.environ["WASMER_TOKEN"]:
        raise RuntimeError("Expected a dedicated durable app bearer")
    return version, token


def stage(token):
    # A distinct generation forces a new version even on a rerun of the same WASM.
    with tempfile.TemporaryDirectory() as directory:
        env_file = Path(directory) / "runtime.env"
        env_file.write_text(
            f"APP_TOKEN={token}\nSTORAGE_SMOKE_GENERATION={secrets.token_hex(16)}\n",
            encoding="ascii",
        )
        release = json.loads(wasmer(
            "deploy", "--path", str(MANIFEST), "--non-interactive", "--no-default",
            "--no-wait", "--no-persist-id", "--quiet", "--format", "json",
            "--env-file", str(env_file),
        ))
    if release["app"]["id"] != APP_ID:
        raise RuntimeError("Wasmer staged an unexpected app")
    version = release["id"]
    if not re.fullmatch(r"dav_[A-Za-z0-9]+", version):
        raise RuntimeError("Unexpected staged version ID")
    return version


def activate(version):
    wasmer("app", "version", "activate", version)
    wait_for_version(version)


def main():
    if not os.environ.get("WASMER_TOKEN"):
        raise RuntimeError("Configure WASMER_TOKEN in the wasmer-edge environment")
    manifest = yaml.safe_load(MANIFEST.read_text())
    validate_config(manifest)
    if manifest.get("package") != "." or "APP_TOKEN" in manifest["env"]:
        raise RuntimeError("Expected local package and separate app bearer")

    previous, token = active_release()
    wait_for_version(previous)
    state = wasix_persistence.seed(LIVE_URL, previous, token)
    print(f"Verified durable write, reconnect and ephemeral rejection on {previous}")

    version = stage(token)
    if version == previous or active_release()[0] != previous:
        raise RuntimeError("Expected a new staged version and an unchanged live version")

    # A non-default release has no separate reachable URL. Activation can
    # succeed remotely even when the CLI times out, so protect that step too.
    print(f"Activating {version} over {previous}")
    try:
        activate(version)
        wasix_persistence.check(LIVE_URL, version, token, state)
    except Exception:
        print(f"Rollout failed. Restoring {previous}")
        activate(previous)
        raise
    print(f"Passed {previous} → {version} recall, concurrent commit and excludeTurns checks")


if __name__ == "__main__":
    main()
