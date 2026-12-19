#!/usr/bin/env python3
"""Finite state-space cross-check of CodexTurns.tla; not a TLA+ interpreter."""
from collections import deque
from typing import NamedTuple

W = D = range(2)
NONE = -1
IDLE = (NONE, 0, False)
MAX_EPOCH = 3

class State(NamedTuple):
    pending: frozenset
    active: tuple
    lease: int
    epoch: int
    effects: tuple
    stale_effect: bool
    lost_stop: bool
    stop_target: int

INIT = State(frozenset(D), (IDLE, IDLE), NONE, 0, (0, 0), False, False, NONE)

def set_at(seq, i, val):
    return seq[:i] + (val,) + seq[i+1:]

def owners(s, mode):
    return [w for w, (d, token, _) in enumerate(s.active)
            if d != NONE and (mode == "delivery" or (s.lease == w and token == s.epoch))]

def edges(s, mode):
    owned = owners(s, mode)
    for w, (job, token, issued) in enumerate(s.active):
        for d in sorted(s.pending - {s.stop_target}):
            if job != NONE:
                continue
            if mode == "delivery":
                if all(a[0] != d for a in s.active):
                    yield f"W{w+1} begins M{d+1}", s._replace(
                        active=set_at(s.active,w,(d,s.epoch,False)))
            elif s.epoch < MAX_EPOCH and s.lease != w:
                desc = "begins" if s.lease == NONE else "takes over with"
                yield f"W{w+1} {desc} M{d+1} (epoch {s.epoch+1})", s._replace(
                    lease=w, epoch=s.epoch+1, active=set_at(s.active,w,(d,s.epoch+1,False)))
        if job == NONE:
            continue
        if (not issued and job != s.stop_target and
                (mode == "unfenced" or w in owned) and s.effects[job] < 2):
            yield f"W{w+1} dispatches tool for M{job+1}", s._replace(
                active=set_at(s.active,w,(job,token,True)),
                effects=set_at(s.effects,job,s.effects[job]+1),
                stale_effect=s.stale_effect or (mode != "delivery" and w not in owned))
        released = NONE if s.lease == w else s.lease
        yield f"W{w+1} crashes", s._replace(active=set_at(s.active,w,IDLE), lease=released)
        if w in owned and job in s.pending:
            yield f"W{w+1} finishes M{job+1}", s._replace(
                active=set_at(s.active,w,IDLE), pending=s.pending-{job}, lease=released)
    if len(owned) == 1 and s.stop_target == NONE and not s.lost_stop:
        (target,) = owned
        for receiver in W:
            desc = f"W{receiver+1} receives stop for W{target+1}"
            if mode == "delivery" and receiver != target:
                yield desc, s._replace(lost_stop=True)
            else:
                yield desc, s._replace(stop_target=s.active[target][0])

def check(mode, invariants):
    todo = deque([INIT])
    seen = {INIT: (None, None)}
    while todo:
        before = todo.popleft()
        for name, test in invariants:
            if not test(before):
                trace = []
                node = before
                while seen[node][0] is not None:
                    prior, step = seen[node]
                    trace.append(step)
                    node = prior
                return name, trace[::-1], len(seen)
        for step, after in edges(before, mode):
            if after not in seen:
                seen[after] = before, step
                todo.append(after)
    return None, [], len(seen)

cases = [
    ("Delivery", "delivery", [("OneAuthorized", lambda s: len(owners(s,"delivery")) <= 1)]),
    ("Stop", "delivery", [("NoLostStop", lambda s: not s.lost_stop)]),
    ("Unfenced", "unfenced", [("OneAuthorized", lambda s: len(owners(s,"unfenced")) <= 1),
                             ("NoStaleEffect", lambda s: not s.stale_effect)]),
    ("Fenced", "fenced", [("OneAuthorized", lambda s: len(owners(s,"fenced")) <= 1),
                         ("NoStaleEffect", lambda s: not s.stale_effect),
                         ("NoLostStop", lambda s: not s.lost_stop)]),
    ("Replay", "fenced", [("AtMostOnceEffect", lambda s: max(s.effects) <= 1)]),
]
for case, mode, rules in cases:
    fail, trace, count = check(mode, rules)
    assert (fail is None) == (case == "Fenced"), (case, fail)
    if fail:
        print(f"{case}: violates {fail}")
        print("  " + " → ".join(trace))
    else:
        print(f"{case}: all checked invariants hold across {count} reachable states")
