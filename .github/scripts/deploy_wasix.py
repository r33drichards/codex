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
from urllib.parse import parse_qsl, urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

import wasix_persistence
import yaml

APP_ID = "da_neGIvtaUJM4v"
APP_NAME = "codex-store-f8330fbf7c"
LIVE_URL = f"https://{APP_NAME}.wasmer.app"
OIDC = {
    "OIDC_ISSUER": "https://token.actions.githubusercontent.com",
    "OIDC_AUDIENCE": LIVE_URL,
    "OIDC_SUBJECT": "repo:r33drichards/codex:environment:wasmer-edge",
}
FIXTURE = "https://codex-store-fx-f8330fbf7c.wasmer.app"
MANIFEST = Path(__file__).resolve().parents[2] / "codex-rs/app-server/wasix/app.durable.edge.yaml"


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def client_jwt():
    """Keep the WebSocket JWT in the client. The app verifies its signature and claims."""
    token = os.environ.get("CODEX_JWT")
    if token is None:
        try:
            url = urlsplit(os.environ["ACTIONS_ID_TOKEN_REQUEST_URL"])
            if url.scheme != "https" or not (url.hostname or "").endswith(
                ".actions.githubusercontent.com"
            ):
                raise ValueError
            query = dict(parse_qsl(url.query), audience=LIVE_URL)
            request = Request(
                url._replace(query=urlencode(query)).geturl(),
                headers={"Authorization": "Bearer " + os.environ["ACTIONS_ID_TOKEN_REQUEST_TOKEN"]},
            )
            with build_opener(NoRedirect).open(request, timeout=30) as response:
                token = json.load(response)["value"]
        except Exception:  # noqa: BLE001 - avoid exposing private headers and tokens
            raise RuntimeError(
                "GitHub OIDC request failed. Check id-token permission or set CODEX_JWT"
            ) from None
    if (
        not isinstance(token, str)
        or not wasix_persistence.JWT_PATTERN.fullmatch(token)
        or token in (os.environ.get("WASMER_TOKEN"), os.environ.get("ACTIONS_ID_TOKEN_REQUEST_TOKEN"))
    ):
        raise RuntimeError("Expected a dedicated WebSocket JWT")
    return token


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
        fetch["body"] = token
    return {
        "name": "heartbeat",
        "trigger": "* * * * *",
        "retries": 0,
        "timeout": "240s",
        "action": {"fetch": fetch},
    }


def candidate_manifest():
    config = yaml.safe_load(MANIFEST.read_text())
    validate_config(config)
    if any(config["env"].get(k) != v for k, v in OIDC.items()):
        raise RuntimeError("Unexpected WebSocket issuer, audience or subject")
    private_keys = {"APP_TOKEN", "CODEX_JWT", "CODEX_HEARTBEAT_TOKEN"}
    if config.get("package") != "." or private_keys.intersection(config["env"]):
        raise RuntimeError("Expected local package and separate runtime tokens")
    # Compare canonical YAML so false and 0, for example, cannot compare equal.
    if yaml.safe_dump(config.get("jobs")) != yaml.safe_dump([heartbeat_job()]):
        raise RuntimeError("Unexpected heartbeat job configuration")
    return config


def wasmer(*args):
    # Both streams can include private app configuration. Never log them.
    env = os.environ.copy()
    for key in (
        "APP_TOKEN", "CODEX_JWT", "ACTIONS_ID_TOKEN_REQUEST_TOKEN", "ACTIONS_ID_TOKEN_REQUEST_URL",
    ):
        env.pop(key, None)
    result = subprocess.run(
        ["wasmer", *args], capture_output=True, timeout=240, check=True, env=env
    )
    return result.stdout


def active_release():
    raw = wasmer("app", "get", APP_ID, "--format", "json")
    try:
        app = json.loads(raw)
        release = app["active_version"]
        version = release["id"]
        config = yaml.safe_load(release["user_yaml_config"])
    except Exception:  # noqa: BLE001 - parser diagnostics can contain private credentials
        raise RuntimeError("Invalid active app configuration") from None
    if app.get("id") != APP_ID or app.get("url") not in (LIVE_URL, LIVE_URL + "/"):
        raise RuntimeError("Unexpected Wasmer app")
    if not isinstance(version, str) or not re.fullmatch(r"dav_[A-Za-z0-9]+", version):
        raise RuntimeError("Unexpected Wasmer version ID")
    validate_config(config)
    env = config["env"]
    # Detect the legacy app by key name only. Never read or reuse the old bearer.
    legacy = "APP_TOKEN" in env and OIDC.keys().isdisjoint(env)
    if not legacy and (any(env.get(k) != v for k, v in OIDC.items()) or "APP_TOKEN" in env):
        raise RuntimeError("Unexpected active WebSocket policy")
    return version, legacy, env.get("CODEX_HEARTBEAT_TOKEN")


def stage(manifest, previous, previous_heartbeat):
    heartbeat = secrets.token_hex(32)
    if heartbeat in (previous_heartbeat, os.environ["WASMER_TOKEN"]):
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
            f"CODEX_HEARTBEAT_TOKEN={heartbeat}\n"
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
    if version == previous or active_release()[0] != previous:
        raise RuntimeError("Expected a new staged version and an unchanged live version")
    return version, heartbeat


def verify_heartbeat(version, heartbeat):
    """Exercise the installed HTTP handler using the job's exact request."""
    fetch = heartbeat_job(heartbeat)["action"]["fetch"]
    request = Request(
        LIVE_URL + fetch["path"], data=fetch["body"].encode("ascii"), method=fetch["method"]
    )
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
    original, legacy, previous_heartbeat = active_release()
    previous = original
    wait_for_version(previous)
    token = client_jwt()
    # Activation can succeed remotely even when the CLI times out.
    restore = False
    try:
        if legacy:
            # Bootstrap once so both sides of the persistence check use JWTs.
            previous, previous_heartbeat = stage(manifest, original, previous_heartbeat)
            print(f"Activating JWT-only baseline {previous} over {original}")
            restore = True
            activate(previous)
            verify_heartbeat(previous, previous_heartbeat)
            token = client_jwt()
        state = wasix_persistence.seed(LIVE_URL, previous, token)
        print(f"Verified durable write, reconnect and ephemeral rejection on {previous}")
        version, heartbeat = stage(manifest, previous, previous_heartbeat)
        print(f"Activating {version} over {previous}")
        restore = True
        activate(version)
        verify_heartbeat(version, heartbeat)
        # GitHub JWTs can expire while Wasmer stages and activates a new release.
        wasix_persistence.check(LIVE_URL, version, client_jwt(), state)
    except Exception:
        if restore:
            print(f"Rollout failed. Restoring {original}")
            activate(original)
        raise
    print(f"Passed {previous} → {version} heartbeat, recall, concurrent commit and excludeTurns checks")


if __name__ == "__main__":
    main()
