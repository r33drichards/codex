"""Observe two real Edge job invocations over the authenticated app WebSocket.

Set APP_TOKEN and VERSION_ID in the environment. Supply a private receipt path
outside the checkout. --cleanup retries only this test's schedule.
"""

import argparse
import json
import os
import re
import secrets
import signal
import sys
import time
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from tempfile import NamedTemporaryFile
from uuid import UUID

from wasix_persistence import _Failure, _session

ORIGIN = "https://codex-store-f8330fbf7c.wasmer.app"
PROMPT = "Recall the value"


class CheckError(_Failure):
    pass


def check(value, message):
    if not value:
        raise CheckError(message)


def iso(seconds):
    return datetime.fromtimestamp(seconds, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def note(message):
    print(iso(time.time()), message, flush=True)


def save(state, receipt):
    with NamedTemporaryFile(mode="w", dir=receipt.parent, delete=False) as handle:
        json.dump(state, handle)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(handle.name, receipt)


def schedule(state):
    return {
        "threadId": state["threadId"],
        "rrule": "FREQ=MINUTELY",
        "instructions": PROMPT,
        "startAt": state["startAt"],
        "enabled": True,
    }


def read(client, state):
    key = {"threadId": state["threadId"]}
    result = client.rpc("thread/resume", key)
    thread = result["thread"]
    check(
        result["model"] == "fixture"
        and thread["id"] == key["threadId"]
        and thread["ephemeral"] is False,
        "Unexpected resumed thread",
    )
    turns = thread["turns"]
    check(turns and turns[0]["id"] == state["firstId"], "Seed turn mismatch")
    heartbeat = client.rpc("heartbeat/get", key)["heartbeat"]
    if heartbeat is not None:
        check(
            all(heartbeat.get(k) == v for k, v in schedule(state).items()),
            "Schedule no longer matches this test",
        )
    return turns, heartbeat


def cleanup(session, state, receipt):
    note("Removing test schedule")
    # An in-flight claim blocks delete until the runner exits or its lease expires.
    deadline = time.monotonic() + 330
    while True:
        try:
            with session() as client:
                _, current = read(client, state)
                if current is not None:
                    reply = client.rpc("heartbeat/delete", {"threadId": state["threadId"]})
                    check(reply["heartbeat"] is None, "Delete returned an active schedule")
            with session() as client:
                _, current = read(client, state)
                check(current is None, "Schedule still present after deletion")
            state["cleaned"] = True
            save(state, receipt)
            note("Deleted test schedule and confirmed absence on fresh connection")
            return
        except CheckError:
            raise
        except _Failure:
            if time.monotonic() >= deadline:
                raise CheckError(
                    "Cleanup unconfirmed. Retry with --cleanup and the same receipt"
                ) from None
            note("Waiting to retry cleanup")
            time.sleep(6)


def verify_run(run, turn, state, nonce):
    due = run["dueAt"]
    claimed = run["claimedAt"]
    check(
        due >= state["startAt"] and due % 60 == 0 and due <= claimed,
        "Unexpected scheduled occurrence",
    )
    check(
        str(UUID(run["turnId"])) == run["turnId"] == turn["id"] and turn["status"] == "completed",
        "Wrong committed turn",
    )
    user, answer = turn["items"]
    expected = (
        f"<heartbeat>\n  <automation_id>{state['threadId']}</automation_id>\n"
        f"  <current_time_iso>{iso(claimed)}</current_time_iso>\n"
        f"  <instructions>\n{PROMPT}\n  </instructions>\n</heartbeat>\n"
    )
    check(
        user["type"] == "userMessage"
        and len(user["content"]) == 1
        and user["content"][0]["type"] == "text"
        and user["content"][0]["text"] == expected,
        "Wrong heartbeat envelope",
    )
    check(
        answer["type"] == "agentMessage" and answer["text"] == nonce,
        "Heartbeat did not recall seed value",
    )


def observe(session, state, first, nonce, receipt):
    deadline = time.monotonic() + 300
    time.sleep(max(0, state["startAt"] + 3 - time.time()))
    complete = []
    seen = {first["id"]}
    while time.monotonic() < deadline:
        try:
            with session() as client:
                turns, hb = read(client, state)
        except CheckError:
            raise
        except _Failure:
            note("Observation connection failed, retrying")
            time.sleep(5)
            continue
        check(
            turns[0] == first and turns[1 : 1 + len(complete)] == complete,
            "Previously committed turn changed",
        )
        check(hb is not None, "Schedule went missing")
        run = hb.get("lastRun")
        if run:
            check(run["status"] in ("running", "completed"), "Edge reported a failed heartbeat")
            # The turn may have committed between thread/resume and heartbeat/get.
            if (
                run["status"] == "completed"
                and run["turnId"] not in seen
                and len(turns) > 1 + len(complete)
            ):
                check(len(turns) == 2 + len(complete), "Unexpected additional turns")
                verify_run(run, turns[-1], state, nonce)
                check(run["dueAt"] > state.get("lastDue", -1), "Duplicate occurrence")
                complete.append(turns[-1])
                seen.add(run["turnId"])
                state["lastDue"] = run["dueAt"]
                state["verified"] = len(complete)
                save(state, receipt)
                note(f"Verified heartbeat {len(complete)} due {iso(run['dueAt'])} and nonce recall")
                if len(complete) == 2:
                    return
        time.sleep(5)
    raise CheckError("Timed out waiting for two scheduled turns")


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--receipt", type=Path, required=True)
    parser.add_argument("--cleanup", action="store_true")
    args = parser.parse_args()
    receipt = args.receipt
    version, token = os.environ["VERSION_ID"], os.environ["APP_TOKEN"]
    check(
        re.fullmatch(r"dav_[A-Za-z0-9]+", version)
        and re.fullmatch(r"[A-Za-z0-9_-]{32,128}", token),
        "Invalid version or app bearer",
    )
    session = partial(_session, ORIGIN, version, token)
    previous = json.loads(receipt.read_text()) if receipt.exists() else None
    if args.cleanup:
        check(previous is not None, "No recovery receipt")
        if not previous["cleaned"]:
            cleanup(session, previous, receipt)
        else:
            note("Receipt already cleaned")
        return
    check(
        previous is None or previous["cleaned"],
        "Pending cleanup. Run with --cleanup and the same receipt first",
    )
    nonce = secrets.token_hex(16)
    with session() as client:
        tid = client.start()
        first = client.turn("Remember " + nonce, "Stored " + nonce)
    note("Seeded one durable fixture thread")
    state = None
    try:
        with session() as client:
            client.resume(tid, [first])
            check(
                client.rpc("heartbeat/get", {"threadId": tid})["heartbeat"] is None,
                "New thread already has a schedule",
            )
            if 60 - time.time() % 60 < 15:
                time.sleep(61 - time.time() % 60)
            state = {
                "version": version,
                "threadId": tid,
                "firstId": first["id"],
                "startAt": int(time.time()) // 60 * 60 + 60,
                "cleaned": False,
            }
            save(state, receipt)
            reply = client.rpc("heartbeat/set", schedule(state))["heartbeat"]
            check(
                all(reply.get(k) == v for k, v in schedule(state).items())
                and reply.get("lastRun") is None,
                "Unexpected created schedule",
            )
        check(time.time() < state["startAt"], "Scheduling socket closed after first due time")
        note(f"All sockets closed. First run due {iso(state['startAt'])}")
        observe(session, state, first, nonce, receipt)
    finally:
        if state is not None:
            cleanup(session, state, receipt)
    note("PASS two independent automatic heartbeat turns")


def terminate(*args):
    raise KeyboardInterrupt


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, terminate)
    try:
        main()
    except _Failure as error:
        sys.exit(str(error))
    except (Exception, KeyboardInterrupt) as error:  # noqa: BLE001 - suppress sensitive transport details
        sys.exit("Scheduler smoke failed (" + type(error).__name__ + ")")
