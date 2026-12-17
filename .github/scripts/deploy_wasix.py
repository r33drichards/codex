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
        not isinstance(config, dict)
        or config.get("app_id") != APP_ID
        or config.get("name") != APP_NAME
        or config.get("owner") != "r33drichards"
    ):
        raise RuntimeError("Unexpected Wasmer app")
    env = config.get("env")
    if (
        not isinstance(env, dict)
        or config.get("volumes") != [{"name": "threads", "mount": "/data"}]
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


def heartbeat_job(token=None):
    fetch = {
        "path": "/internal/heartbeat",
        "method": "POST",
        "expect": {"status_codes": [200]},
    }
    if token is not None:
        fetch["headers"] = [{"name": "Authorization", "value": f"Bearer {token}"}]
    return {
        "name": "heartbeat",
        "trigger": "1m",
        "retries": 0,
        "timeout": "240s",
        "action": {"fetch": fetch},
    }


def candidate_manifest():
    config = yaml.safe_load(MANIFEST.read_text())
    validate_config(config)
    private_keys = {"APP_TOKEN", "CODEX_HEARTBEAT_TOKEN"}
    if config.get("package") != "." or private_keys.intersection(config["env"]):
        raise RuntimeError("Expected local package and separate runtime tokens")
    # Compare canonical YAML so false and 0, for example, cannot compare equal.
    if yaml.safe_dump(config.get("jobs")) != yaml.safe_dump([heartbeat_job()]):
        raise RuntimeError("Unexpected heartbeat job configuration")
    return config


def wasmer(*args):
    # Both streams can include private app configuration. Never log them.
    result = subprocess.run(
        ["wasmer", *args], capture_output=True, timeout=240, check=True
    )
    return result.stdout


def active_release():
    raw = wasmer("app", "get", APP_ID, "--format", "json")
    try:
        app = json.loads(raw)
        release = app["active_version"]
        version = release["id"]
        config = yaml.safe_load(release["user_yaml_config"])
    except Exception:
        # A parser diagnostic can include the source line with a private header.
        raise RuntimeError("Invalid active app configuration") from None
    if app.get("id") != APP_ID or app.get("url") not in (LIVE_URL, LIVE_URL + "/"):
        raise RuntimeError("Unexpected Wasmer app")
    if not isinstance(version, str) or not re.fullmatch(r"dav_[A-Za-z0-9]+", version):
        raise RuntimeError("Unexpected Wasmer version ID")
    # The previous version may predate the scheduled job.
    validate_config(config)
    token = config["env"].get("APP_TOKEN", "")
    if (
        not isinstance(token, str)
        or not re.fullmatch(r"[A-Za-z0-9_-]{32,128}", token)
        or token == os.environ["WASMER_TOKEN"]
    ):
        raise RuntimeError("Expected a dedicated durable app bearer")
    return version, token, config["env"].get("CODEX_HEARTBEAT_TOKEN")


def stage(manifest, token, previous_heartbeat):
    heartbeat = secrets.token_hex(32)
    if heartbeat in (token, previous_heartbeat, os.environ["WASMER_TOKEN"]):
        raise RuntimeError("Expected a fresh, dedicated heartbeat token")
    # Build a fresh job to avoid sharing YAML aliases with other manifest fields.
    rendered = {**manifest, "jobs": [heartbeat_job(heartbeat)]}
    # Wasmer resolves package "." relative to the manifest and may rewrite it.
    with (
        tempfile.TemporaryDirectory() as directory,
        tempfile.NamedTemporaryFile(
            mode="w", dir=MANIFEST.parent, prefix=".heartbeat-", suffix=".yaml", encoding="utf-8"
        ) as private_manifest,
    ):
        yaml.safe_dump(rendered, private_manifest, sort_keys=False, width=120)
        private_manifest.flush()
        env_file = Path(directory) / "runtime.env"
        env_file.touch(mode=0o600)
        env_file.write_text(
            f"APP_TOKEN={token}\nCODEX_HEARTBEAT_TOKEN={heartbeat}\n"
            f"STORAGE_SMOKE_GENERATION={secrets.token_hex(16)}\n",
            encoding="ascii",
        )
        raw = wasmer(
            "deploy", "--path", private_manifest.name, "--non-interactive", "--no-default",
            "--no-wait", "--no-persist-id", "--quiet", "--format", "json",
            "--env-file", str(env_file),
        )
    try:
        release = json.loads(raw)
    except ValueError:
        raise RuntimeError("Invalid Wasmer deployment response") from None
    if release["app"]["id"] != APP_ID:
        raise RuntimeError("Wasmer staged an unexpected app")
    version = release["id"]
    if not re.fullmatch(r"dav_[A-Za-z0-9]+", version):
        raise RuntimeError("Unexpected staged version ID")
    return version, heartbeat


def verify_heartbeat(version, heartbeat):
    """Exercise the installed HTTP handler using the job's exact request."""
    fetch = heartbeat_job(heartbeat)["action"]["fetch"]
    request = Request(LIVE_URL + fetch["path"], data=b"", method=fetch["method"])
    for header in fetch["headers"]:
        request.add_unredirected_header(header["name"], header["value"])
    try:
        with build_opener(NoRedirect).open(request, timeout=240) as response:
            if response.status == 200 and response.headers.get("X-Edge-App-Version-Id") == version:
                return
    except (URLError, TimeoutError, ConnectionError):
        pass
    raise RuntimeError("Live heartbeat check failed")


def activate(version):
    wasmer("app", "version", "activate", version)
    wait_for_version(version)


def main():
    if not os.environ.get("WASMER_TOKEN"):
        raise RuntimeError("Configure WASMER_TOKEN in the wasmer-edge environment")
    manifest = candidate_manifest()
    previous, token, previous_heartbeat = active_release()
    wait_for_version(previous)
    state = wasix_persistence.seed(LIVE_URL, previous, token)
    print(f"Verified durable write, reconnect and ephemeral rejection on {previous}")

    version, heartbeat = stage(manifest, token, previous_heartbeat)
    if version == previous or active_release()[0] != previous:
        raise RuntimeError("Expected a new staged version and an unchanged live version")

    # A non-default release has no separate reachable URL. Activation can
    # succeed remotely even when the CLI times out, so protect that step too.
    print(f"Activating {version} over {previous}")
    try:
        activate(version)
        verify_heartbeat(version, heartbeat)
        wasix_persistence.check(LIVE_URL, version, token, state)
    except Exception:
        print(f"Rollout failed. Restoring {previous}")
        activate(previous)
        raise
    print(f"Passed {previous} → {version} heartbeat, recall, concurrent commit and excludeTurns checks")


if __name__ == "__main__":
    main()
