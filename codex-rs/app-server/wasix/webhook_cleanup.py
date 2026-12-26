"""Offline, per-turn remediation for a quiesced codex-threads-v1 store."""

import argparse
import os
from pathlib import Path
import shutil
import tempfile
import uuid


def cleanup(root, turn, action, apply=False):
    if str(uuid.UUID(turn)) != turn or action not in ("redact", "purge"):
        raise ValueError("invalid turn or action")
    if not root.is_dir() or root.is_symlink():
        raise ValueError("expected a real store directory")
    controls = root / "webhook-controls-v1" / turn / "stop"
    records = []
    for name in ("webhook-jobs-v1", "webhook-dead-letter-v1"):
        path = root / name / turn
        if path.parent.is_symlink() or path.is_symlink():
            raise ValueError("unsafe record directory")
        if path.exists():
            record = path / "record"
            if record.is_symlink() or not record.is_file() or set(path.iterdir()) != {record}:
                raise ValueError("unexpected record layout")
            records.append(path)
    if not apply or not records:
        return len(records)
    for path in (controls.parent.parent, controls.parent, controls):
        if path.is_symlink():
            raise ValueError("unsafe control directory")
        path.mkdir(exist_ok=True)
    # interrupted() checks the stop directory. Never remove it on purge.
    for path in records:
        if action == "purge" or path.parent.name == "webhook-jobs-v1":
            shutil.rmtree(path)
        else:
            with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as temp:
                temp.write(b'{"redacted":true,"failureReason":"operator_redacted"}')
                temp.flush()
                os.fsync(temp.fileno())
            os.replace(temp.name, path / "record")
    return len(records)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("turn")
    parser.add_argument("action", choices=("redact", "purge"))
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    count = cleanup(args.root, args.turn, args.action, args.apply)
    print("Applied" if args.apply else "Dry run", "matching records:", count)
