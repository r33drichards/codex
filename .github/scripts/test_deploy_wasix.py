"""Check the durable Edge rollout without Wasmer credentials or network access."""

import json
import os
import subprocess
import traceback
import unittest
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from pathlib import Path
from unittest.mock import MagicMock, call, patch

import yaml

import deploy_wasix as deploy
import wasix_persistence

VERSION = "dav_Test1"
PREVIOUS = "dav_Prev1"
TOKEN = "a" * 40


class RolloutTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, {"WASMER_TOKEN": "deploy"}, clear=True))
        self.config = yaml.safe_load(deploy.MANIFEST.read_text())
        self.config.pop("jobs")  # The first upgrade starts on an unscheduled version.
        self.config["env"]["APP_TOKEN"] = TOKEN
        self.candidate = {"id": VERSION, "app": {"id": deploy.APP_ID}}
        self.timeline = []
        self.cli = self.enterContext(patch("deploy_wasix.subprocess.run", side_effect=self.run_cli))
        self.health = self.enterContext(patch("deploy_wasix.wait_for_version"))
        self.health.side_effect = lambda version: self.timeline.append(("health", version))
        self.tick = self.enterContext(patch("deploy_wasix.verify_heartbeat"))
        self.seed = self.enterContext(patch("wasix_persistence.seed"))
        self.seed.side_effect = lambda *args: self.timeline.append("seed") or "receipt"
        self.check = self.enterContext(patch("wasix_persistence.check"))
        self.check.side_effect = lambda *args: self.timeline.append("check")

    def run_cli(self, args, **kwargs):
        self.assertTrue(kwargs["capture_output"])
        self.assertTrue(kwargs["check"])
        self.assertNotIn(TOKEN, " ".join(args))
        if args[1:3] == ["app", "get"]:
            self.assertEqual(args[3:], [deploy.APP_ID, "--format", "json"])
            result = {
                "id": deploy.APP_ID,
                "url": deploy.LIVE_URL,
                "active_version": {
                    "id": PREVIOUS,
                    "user_yaml_config": yaml.safe_dump(self.config),
                },
            }
        elif args[1] == "deploy":
            self.timeline.append("stage")
            self.assertIn("--no-default", args)
            self.assertIn("--no-wait", args)
            self.assertIn("--no-persist-id", args)
            self.private_manifest = Path(args[args.index("--path") + 1])
            self.assertNotEqual(self.private_manifest, deploy.MANIFEST)
            self.assertEqual(self.private_manifest.parent, deploy.MANIFEST.parent)
            self.env_file = Path(args[args.index("--env-file") + 1])
            for path in (self.private_manifest, self.env_file):
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            env = dict(line.split("=", 1) for line in self.env_file.read_text().splitlines())
            self.assertEqual(env["APP_TOKEN"], TOKEN)
            self.assertRegex(env["STORAGE_SMOKE_GENERATION"], r"^[a-f0-9]{32}$")
            self.heartbeat = env["CODEX_HEARTBEAT_TOKEN"]
            self.assertRegex(self.heartbeat, r"^[a-f0-9]{64}$")
            self.assertNotIn(self.heartbeat, " ".join(args))
            self.rendered = yaml.safe_load(self.private_manifest.read_text())
            result = self.candidate
        else:
            self.assertEqual(args[1:-1], ["app", "version", "activate"])
            self.timeline.append(("activate", args[-1]))
            result = None
        return subprocess.CompletedProcess(args, 0, stdout=json.dumps(result).encode())

    def test_seed_before_stage_and_check_after_switch(self):
        deploy.main()
        self.assertEqual(self.timeline, [
            ("health", PREVIOUS), "seed", "stage", ("activate", VERSION),
            ("health", VERSION), "check",
        ])
        self.seed.assert_called_once_with(deploy.LIVE_URL, PREVIOUS, TOKEN)
        self.tick.assert_called_once_with(VERSION, self.heartbeat)
        self.check.assert_called_once_with(deploy.LIVE_URL, VERSION, TOKEN, "receipt")
        self.assertFalse(self.env_file.exists())
        self.assertFalse(self.private_manifest.exists())

    def test_private_body_matches_rotated_runtime_token_only_on_pinned_job(self):
        source = deploy.MANIFEST.read_text()
        old = "b" * 64
        self.config["env"]["CODEX_HEARTBEAT_TOKEN"] = old
        self.config["jobs"] = [deploy.heartbeat_job(old)]
        output = StringIO()
        with redirect_stdout(output), redirect_stderr(output):
            deploy.main()
        self.assertNotIn(self.heartbeat, (TOKEN, old, os.environ["WASMER_TOKEN"]))
        for token in (self.heartbeat, TOKEN, old):
            self.assertNotIn(token, output.getvalue())
            self.assertNotIn(token, source)
        self.assertEqual(deploy.MANIFEST.read_text(), source)
        expected = yaml.safe_load(source)
        self.assertEqual(expected["jobs"], [{
            "name": "heartbeat", "trigger": "* * * * *", "timeout": "240s", "retries": 0,
            "action": {"fetch": {
                "path": "/internal/heartbeat", "method": "POST", "expect": {"status_codes": [200]},
            }},
        }])
        expected["jobs"][0]["action"]["fetch"]["body"] = self.heartbeat
        self.assertEqual(self.rendered, expected)

    def test_token_collision_stops_before_upload(self):
        old = "b" * 64
        self.config["env"]["CODEX_HEARTBEAT_TOKEN"] = old
        for token in (TOKEN, old, os.environ["WASMER_TOKEN"]):
            with self.subTest(token=token), patch("deploy_wasix.secrets.token_hex", return_value=token):
                with self.assertRaisesRegex(RuntimeError, "dedicated heartbeat"):
                    deploy.main()
        self.assertNotIn("stage", self.timeline)

    def test_failed_deployment_removes_both_private_files(self):
        def fail_stage(args, **kwargs):
            response = self.run_cli(args, **kwargs)
            if args[1] == "deploy":
                raise subprocess.CalledProcessError(1, args, output=self.heartbeat, stderr=TOKEN)
            return response

        self.cli.side_effect = fail_stage
        with self.assertRaises(subprocess.CalledProcessError) as error:
            deploy.main()
        self.assertNotIn(self.heartbeat, str(error.exception))
        self.assertNotIn(TOKEN, str(error.exception))
        self.assertFalse(self.env_file.exists())
        self.assertFalse(self.private_manifest.exists())
        self.check.assert_not_called()

    def test_active_parse_errors_hide_private_configuration(self):
        private = "body: " + TOKEN + " ["
        for raw in (b"bad JSON", json.dumps({
            "id": deploy.APP_ID, "url": deploy.LIVE_URL,
            "active_version": {"id": PREVIOUS, "user_yaml_config": "[" + private},
        }).encode()):
            self.cli.side_effect = None
            self.cli.return_value = subprocess.CompletedProcess([], 0, stdout=raw)
            try:
                deploy.main()
            except RuntimeError:
                diagnostic = traceback.format_exc()
                self.assertIn("Invalid active app configuration", diagnostic)
                self.assertNotIn(TOKEN, diagnostic)
            else:
                self.fail("Malformed private configuration was accepted")
        self.assertEqual(self.timeline, [])

    def test_misconfigured_heartbeat_rejected_before_reading_secrets(self):
        for bad in (
            [], [deploy.heartbeat_job()] * 2, [deploy.heartbeat_job("embedded")],
            [{**deploy.heartbeat_job(), "trigger": "1m"}],
            [{**deploy.heartbeat_job(), "trigger": "2m"}],
            [{**deploy.heartbeat_job(), "retries": False}],
            [{**deploy.heartbeat_job(), "timeout": "60s"}],
            [{**deploy.heartbeat_job(), "action": {"execute": {"command": "other"}}}],
        ):
            self.reject_candidate({"jobs": bad})
        for key, value in (
            ("path", "https://elsewhere.invalid/internal/heartbeat"),
            ("path", "//elsewhere.invalid"), ("path", "/other"), ("method", "GET"),
            ("body", "extra"), ("expect", {"status_codes": [204]}),
            ("headers", [{"name": "Authorization", "value": "Bearer embedded"}]),
        ):
            job = deploy.heartbeat_job()
            job["action"]["fetch"][key] = value
            self.reject_candidate({"jobs": [job]})
        env = yaml.safe_load(deploy.MANIFEST.read_text())["env"]
        for key in ("CODEX_HEARTBEAT_TOKEN", "APP_TOKEN"):
            self.reject_candidate({"env": {**env, key: "embedded"}})

    def reject_candidate(self, override):
        config = yaml.safe_load(deploy.MANIFEST.read_text())
        config.update(override)
        with self.subTest(override=override), patch.object(deploy, "MANIFEST") as manifest:
            manifest.read_text.return_value = yaml.safe_dump(config)
            with self.assertRaises(RuntimeError):
                deploy.main()
            self.cli.assert_not_called()

    def test_missing_deploy_token_stops_before_upload(self):
        os.environ.clear()
        with self.assertRaisesRegex(RuntimeError, "WASMER_TOKEN"):
            deploy.main()
        self.cli.assert_not_called()

    def test_unsafe_manifest_rejected_before_upload(self):
        for key, value in (
            ("app_id", "da_Other"),
            ("volumes", []),
            ("volumes", [{"name": "other", "mount": "/data"}]),
            ("locality", {"regions": ["elsewhere"]}),
        ):
            config = yaml.safe_load(deploy.MANIFEST.read_text())
            config[key] = value
            with self.subTest(key=key), patch.object(deploy, "MANIFEST") as manifest:
                manifest.read_text.return_value = yaml.safe_dump(config)
                with self.assertRaisesRegex(RuntimeError, "Unexpected"):
                    deploy.main()
                self.cli.assert_not_called()

    def test_live_volume_and_fixture_must_match(self):
        for key in ["CODEX_STATE_DIR", "RESPONSES_URL", "MCP_URL", "APP_TOKEN"]:
            with self.subTest(key=key), patch.dict(self.config["env"], {key: "wrong"}):
                with self.assertRaises(RuntimeError):
                    deploy.main()
                self.assertEqual(self.timeline, [])

    def test_failed_seed_never_stages(self):
        self.seed.side_effect = RuntimeError("resume failed")
        with self.assertRaisesRegex(RuntimeError, "resume failed"):
            deploy.main()
        self.assertEqual(self.timeline, [("health", PREVIOUS)])

    def test_wrong_app_or_unchanged_version_is_never_activated(self):
        for candidate in [{"app": {"id": "da_Other"}}, {"id": PREVIOUS}]:
            with self.subTest(candidate=candidate), patch.dict(self.candidate, candidate):
                self.timeline.clear()
                with self.assertRaises(RuntimeError):
                    deploy.main()
                self.assertEqual(self.timeline, [("health", PREVIOUS), "seed", "stage"])
                self.assertFalse(self.env_file.exists())

    def test_health_or_persistence_failure_restores_and_checks_previous(self):
        for step in ["health", "persistence"]:
            with self.subTest(step=step):
                self.health.side_effect = [None, RuntimeError(step) if step == "health" else None, None]
                self.check.side_effect = RuntimeError(step)
                self.timeline.clear()
                with self.assertRaisesRegex(RuntimeError, step):
                    deploy.main()
                self.assertEqual(self.timeline[-2:], [("activate", VERSION), ("activate", PREVIOUS)])
                self.assertEqual(self.health.call_args_list[-3:], [
                    call(PREVIOUS), call(VERSION), call(PREVIOUS),
                ])

    def test_heartbeat_failure_rolls_back_before_recall(self):
        self.tick.side_effect = RuntimeError("Live heartbeat check failed")
        with self.assertRaisesRegex(RuntimeError, "heartbeat check failed"):
            deploy.main()
        self.assertEqual(self.timeline[-2:], [("activate", PREVIOUS), ("health", PREVIOUS)])
        self.check.assert_not_called()

    def test_uncertain_activation_rolls_back(self):
        def timeout(args, **kwargs):
            if args[-2:] == ["activate", VERSION]:
                raise subprocess.TimeoutExpired(args, timeout=240)
            return self.run_cli(args, **kwargs)

        self.cli.side_effect = timeout
        with self.assertRaises(subprocess.TimeoutExpired):
            deploy.main()
        self.assertEqual(self.timeline[-2:], [("activate", PREVIOUS), ("health", PREVIOUS)])
        self.check.assert_not_called()


class LiveCheckTests(unittest.TestCase):
    @patch("deploy_wasix.build_opener")
    def test_heartbeat_requires_candidate_and_uses_private_job_body(self, opener):
        response = opener.return_value.open.return_value.__enter__.return_value
        response.status = 200
        response.headers = {"X-Edge-App-Version-Id": PREVIOUS}
        with self.assertRaisesRegex(RuntimeError, "heartbeat check failed"):
            deploy.verify_heartbeat(VERSION, TOKEN)
        response.headers = {"X-Edge-App-Version-Id": VERSION}
        deploy.verify_heartbeat(VERSION, TOKEN)
        request = opener.return_value.open.call_args.args[0]
        self.assertEqual(request.full_url, deploy.LIVE_URL + "/internal/heartbeat")
        self.assertEqual(request.method, "POST")
        self.assertEqual(request.data, TOKEN.encode("ascii"))
        self.assertEqual(request.header_items(), [])
        opener.assert_called_with(deploy.NoRedirect)

    @patch("deploy_wasix.time.sleep")
    @patch("deploy_wasix.build_opener")
    def test_health_requires_matching_version_status_and_body(self, opener, sleep):
        def response(version=VERSION, status=200, body=b"ok"):
            result = MagicMock()
            result.__enter__.return_value = result
            result.status = status
            result.headers = {"X-Edge-App-Version-Id": version}
            result.read.return_value = body
            return result

        opener.return_value.open.side_effect = [
            response(PREVIOUS), response(status=500), response(body=b"no"), response(),
        ]
        deploy.wait_for_version(VERSION)
        self.assertEqual(sleep.call_count, 3)

    @patch("wasix_persistence.connect")
    def test_old_websocket_after_healthy_http_check_is_rejected(self, connect):
        socket = connect.return_value.__enter__.return_value
        socket.response.headers = {"X-Edge-App-Version-Id": PREVIOUS}
        with self.assertRaisesRegex(RuntimeError, "WebSocket version"):
            wasix_persistence.seed(deploy.LIVE_URL, VERSION, TOKEN)
        socket.send.assert_not_called()

    @patch("wasix_persistence.connect")
    def test_websocket_error_keeps_private_headers_out_of_logs(self, connect):
        connect.side_effect = ValueError("Authorization: Bearer " + TOKEN)
        with self.assertRaisesRegex(RuntimeError, "ValueError") as error:
            wasix_persistence.seed(deploy.LIVE_URL, VERSION, TOKEN)
        self.assertNotIn(TOKEN, str(error.exception))

    def test_same_version_cannot_pass_recall_test(self):
        with self.assertRaisesRegex(RuntimeError, "new version"):
            wasix_persistence.check(deploy.LIVE_URL, VERSION, TOKEN, {"version": VERSION})
