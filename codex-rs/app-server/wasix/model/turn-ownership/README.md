# Codex thread ownership on Wasmer

This is the abstract protocol, not a proof of the Rust implementation. The
model has one thread, two workers, two deliveries and three lease generations.
A takeover represents expiration plus a successful atomic claim. It leaves a
paused old worker able to resume, to test fencing. It checks safety, not
fairness, eventually canceling, or eventually waking from scale-to-zero.

| Config | Expected outcome |
| --- | --- |
| Delivery | Distinct delivery claims allow concurrent owners |
| Stop | Worker-local stop can acknowledge without finding the target |
| Unfenced | The former owner can dispatch after a takeover |
| Fenced | One owner, no stale dispatch, no lost stop intent |
| Replay | The next owner can repeat an effect whose result was not recorded |

```sh
java -cp /path/to/tla2tools.jar tlc2.TLC -config Fenced.cfg CodexTurns.tla
python3 check.py
```

The finite Python mirror explored 2,480 reachable states in Fenced and
produced the expected counterexamples for the other configurations. TLC was
not available here. The abstraction assumes fencing at dispatch acceptance.
For tools with no downstream fencing, the implementation blocks automatic
takeover while the journal records possible tool effects; it does not assume
that a preflight check makes an external call atomic or idempotent. The
implementation needs cross-worker WASIX tests for volume publication, stop
during a pausable tool, follow-up consumption, stale writers, and recovery
after a worker dies before versus after entering the tools phase.
