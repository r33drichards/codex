"""Check the durable Edge rollout without Wasmer credentials or network access."""

import json
import os
import subprocess
import unittest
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
        self.config["env"]["APP_TOKEN"] = TOKEN
        self.candidate = {"id": VERSION, "app": {"id": deploy.APP_ID}}
        self.timeline = []
        self.cli = self.enterContext(patch("deploy_wasix.subprocess.run", side_effect=self.run_cli))
        self.health = self.enterContext(patch("deploy_wasix.wait_for_version"))
        self.health.side_effect = lambda version: self.timeline.append(("health", version))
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
            self.assertEqual(Path(args[args.index("--path") + 1]), deploy.MANIFEST)
            self.env_file = Path(args[args.index("--env-file") + 1])
            self.assertRegex(
                self.env_file.read_text(),
                rf"^APP_TOKEN={TOKEN}\nSTORAGE_SMOKE_GENERATION=[a-f0-9]{{32}}\n$",
            )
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
        self.check.assert_called_once_with(deploy.LIVE_URL, VERSION, TOKEN, "receipt")
        self.assertFalse(self.env_file.exists())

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
