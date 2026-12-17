"""Exercise the gate between staging and activating a Wasmer version."""

import json
import os
import subprocess
import unittest
from pathlib import Path
from unittest.mock import MagicMock, call, patch

import deploy_wasix as deploy

PREVIEW = "https://staged.wasmer.app"
VERSION = "dav_Test1"


class RolloutTests(unittest.TestCase):
    @patch.dict(os.environ, {}, clear=True)
    @patch("deploy_wasix.subprocess.run")
    def test_missing_deploy_token_stops_before_upload(self, cli):
        with self.assertRaisesRegex(SystemExit, "WASMER_TOKEN"):
            deploy.main()
        cli.assert_not_called()

    @patch.dict(os.environ, {"WASMER_TOKEN": "fixture", "WASMER_APP_TOKEN": "a" * 40})
    @patch("deploy_wasix.wait_for_version")
    @patch("deploy_wasix.subprocess.run")
    def test_verify_before_activation_and_again_on_live_domain(self, cli, check):
        timeline = []
        files = []

        def run(args, **kwargs):
            timeline.append(args[1])
            if args[1] == "deploy":
                self.assertIn("--no-default", args)
                self.assertNotIn("a" * 40, " ".join(args))
                path = Path(args[args.index("--env-file") + 1])
                files.append(path)
                self.assertEqual(path.read_text(), "APP_TOKEN=" + "a" * 40 + "\n")
                release = json.dumps(
                    {"id": VERSION, "url": PREVIEW, "app": {"id": deploy.APP_ID}}
                )
                return subprocess.CompletedProcess(args, 0, stdout=release.encode())
            self.assertEqual(args, ["wasmer", "app", "version", "activate", VERSION])

        cli.side_effect = run
        check.side_effect = lambda url, version: timeline.append("health")
        deploy.main()
        self.assertEqual(timeline, ["deploy", "health", "app", "health"])
        self.assertEqual(
            check.call_args_list,
            [call(PREVIEW, VERSION), call(deploy.LIVE_URL, VERSION)],
        )
        self.assertFalse(files[0].exists())

    @patch.dict(os.environ, {"WASMER_TOKEN": "fixture"}, clear=True)
    @patch("deploy_wasix.subprocess.run")
    def test_wrong_app_is_never_activated(self, cli):
        cli.return_value.stdout = b'{"app":{"id":"da_Other"}}'
        with self.assertRaisesRegex(SystemExit, "unexpected app"):
            deploy.main()
        cli.assert_called_once()
        self.assertNotIn("--env-file", cli.call_args.args[0])

    @patch.dict(os.environ, {"WASMER_TOKEN": "fixture"}, clear=True)
    @patch("deploy_wasix.stage", return_value=(VERSION, PREVIEW))
    @patch("deploy_wasix.subprocess.run")
    @patch("deploy_wasix.build_opener")
    @patch("deploy_wasix.time")
    def test_stale_or_failed_health_never_activates(self, clock, opener, cli, stage):
        for version, status, body in [
            ("dav_Old", 200, b"ok"),
            (VERSION, 500, b"ok"),
            (VERSION, 200, b"error"),
        ]:
            with self.subTest(version=version, status=status, body=body):
                response = MagicMock(status=status, headers={"X-Edge-App-Version-Id": version})
                response.read.return_value = body
                opener.return_value.open.return_value.__enter__.return_value = response
                clock.monotonic.side_effect = [0, 0, 181]
                with self.assertRaisesRegex(SystemExit, "Health check"):
                    deploy.main()
                cli.assert_not_called()
