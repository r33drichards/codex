from pathlib import Path
import tempfile
import unittest
import uuid

from webhook_cleanup import cleanup


class CleanupTest(unittest.TestCase):
    def test_cleanup(self):
        for action in ("redact", "purge"):
            with self.subTest(action=action), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                turn = str(uuid.uuid4())
                job = root / "webhook-jobs-v1" / turn
                dead = root / "webhook-dead-letter-v1" / turn
                stop = root / "webhook-controls-v1" / turn / "stop"
                for path in (job, dead):
                    path.mkdir(parents=True)
                    (path / "record").write_text("synthetic")
                self.assertEqual(cleanup(root, turn, action), 2)
                self.assertFalse(stop.exists())
                self.assertEqual(cleanup(root, turn, action, True), 2)
                self.assertTrue(stop.is_dir())
                self.assertFalse(job.exists())
                if action == "redact":
                    self.assertNotIn("synthetic", (dead / "record").read_text())
                else:
                    self.assertFalse(dead.exists())
                cleanup(root, turn, action, True)

    def test_refuses_traversal_and_links(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "webhook-jobs-v1").symlink_to(root)
            for turn in ("../bad", str(uuid.uuid4())):
                with self.assertRaises(ValueError):
                    cleanup(root, turn, "purge", True)
