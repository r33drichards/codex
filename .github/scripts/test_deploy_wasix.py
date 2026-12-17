"""Exercise the Wasmer rollout: stage, activate, verify, roll back."""

import json
import os
import subprocess
import unittest
from pathlib import Path
from unittest.mock import MagicMock, call, patch

import deploy_wasix as deploy

PREVIEW = "https://staged.wasmer.app"
VERSION = "dav_Test1"
PREVIOUS = "dav_Prev1"
APP_GET = f"id: {deploy.APP_ID}\nactive_version:\n  id: {PREVIOUS}\n  version: v1\n"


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
    def test_activate_then_verify_on_live_domain(self, cli, check):
        timeline = []
        files = []

        def run(args, **kwargs):
            timeline.append(args[1])
            if args[1] == "deploy":
                self.assertIn("--no-default", args)
                self.assertIn("--no-wait", args)
                self.assertNotIn("a" * 40, " ".join(args))
                path = Path(args[args.index("--env-file") + 1])
                files.append(path)
                self.assertEqual(path.read_text(), "APP_TOKEN=" + "a" * 40 + "\n")
                release = json.dumps(
                    {"id": VERSION, "url": PREVIEW, "app": {"id": deploy.APP_ID}}
                )
                return subprocess.CompletedProcess(args, 0, stdout=release.encode())
            if args[1] == "app" and args[2] == "get":
                return subprocess.CompletedProcess(args, 0, stdout=APP_GET)
            self.assertEqual(args, ["wasmer", "app", "version", "activate", VERSION])
            return subprocess.CompletedProcess(args, 0)

        cli.side_effect = run
        check.side_effect = lambda url, version: timeline.append("health")
        deploy.main()
        self.assertEqual(timeline, ["app", "deploy", "app", "health"])
        self.assertEqual(check.call_args_list, [call(deploy.LIVE_URL, VERSION)])
        self.assertFalse(files[0].exists())

    @patch.dict(os.environ, {"WASMER_TOKEN": "fixture"}, clear=True)
    @patch("deploy_wasix.subprocess.run")
    def test_wrong_app_is_never_activated(self, cli):
        def run(args, **kwargs):
            if args[1] == "app" and args[2] == "get":
                return subprocess.CompletedProcess(args, 0, stdout=APP_GET)
            return subprocess.CompletedProcess(
                args, 0, stdout=b'{"app":{"id":"da_Other"}}'
            )

        cli.side_effect = run
        with self.assertRaisesRegex(SystemExit, "unexpected app"):
            deploy.main()
        activated = [c for c in cli.call_args_list if "activate" in c.args[0]]
        self.assertEqual(activated, [])
        deploy_call = [c for c in cli.call_args_list if c.args[0][1] == "deploy"][0]
        self.assertNotIn("--env-file", deploy_call.args[0])

    @patch.dict(os.environ, {"WASMER_TOKEN": "fixture"}, clear=True)
    @patch("deploy_wasix.stage", return_value=(VERSION, PREVIEW))
    @patch("deploy_wasix.subprocess.run")
    @patch("deploy_wasix.build_opener")
    @patch("deploy_wasix.time")
    def test_failed_health_rolls_back(self, clock, opener, cli, stage):
        def run(args, **kwargs):
            if args[1] == "app" and args[2] == "get":
                return subprocess.CompletedProcess(args, 0, stdout=APP_GET)
            return subprocess.CompletedProcess(args, 0)

        cli.side_effect = run
        responses = []

        def open_health(request, timeout=None):
            version = PREVIOUS if len(responses) >= 2 else VERSION
            status = 200 if version == PREVIOUS else 500
            responses.append(version)
            response = MagicMock(
                status=status, headers={"X-Edge-App-Version-Id": version}
            )
            response.read.return_value = b"ok"
            ctx = MagicMock()
            ctx.__enter__.return_value = response
            return ctx

        opener.return_value.open.side_effect = open_health
        ticks = iter([0, 0, 181] + [200] * 10)
        clock.monotonic.side_effect = lambda: next(ticks)
        with self.assertRaisesRegex(SystemExit, "Health check"):
            deploy.main()
        activations = [
            c.args[0][-1] for c in cli.call_args_list if "activate" in c.args[0]
        ]
        self.assertEqual(activations, [VERSION, PREVIOUS])
