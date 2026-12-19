# Codex webhook TLA+ model

`CodexWebhook.tla` models bridge delivery/ack, persisted job, worker,
MCP catalog open (timeout / transient 401 token-refresh race), model
turn, IRC reply, crash/restart, sweep replay, dead-letter.

Properties:
- `NoSilentLoss` (safety): acked => job persisted, or replied, or
  dead-lettered with visible notice.
- `NoCrashLoop` (safety): spawns bounded by poison-pill guard.
- `EventuallyResponds` (liveness): acked ~> replied or notice,
  under fairness and bounded transient faults.

Run TLC (tla2tools.jar):
  java -jar tla2tools.jar -config Current.cfg CodexWebhook.tla
  java -jar tla2tools.jar -config Fixed.cfg CodexWebhook.tla

Results 2026-12-19: Current (Fixed=FALSE) violates NoSilentLoss —
counterexample is exactly the 01:45 incident: 3 catalog faults burn
3 turn attempts, job deleted, no reply/notice. Fixed (Fixed=TRUE:
catalog-open retry on separate budget + dead-letter/notice on final
failure) passes all invariants + liveness, 59 distinct states.
