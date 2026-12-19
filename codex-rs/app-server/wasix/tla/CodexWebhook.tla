-------------------------- MODULE CodexWebhook --------------------------
(***************************************************************************)
(* Webhook wake turn: bridge -> receiver ack -> persisted job -> worker   *)
(* -> MCP catalog open (timeout / 401 token-refresh race) -> model turn   *)
(* -> IRC reply commit.  Crash/restart + sweep replay + dead-letter.      *)
(*                                                                         *)
(* Incident 2026-12-19 01:45 PST: cold start, acked, catalog open        *)
(* boatdocs timeout (attempt 1), transient 401 (attempts 2-3),           *)
(* TURN_ATTEMPTS=3 exhausted, job deleted unconditionally in spawn_turn, *)
(* no reply, no dead-letter, nothing replayable.                          *)
(*                                                                         *)
(* Fixed = FALSE models current code.  Fixed = TRUE models the fix:      *)
(*  - catalog-open transient faults (timeout/401) retry with token       *)
(*    refresh + backoff on a separate budget, not burning turn attempts; *)
(*  - final failure dead-letters the job and posts a visible notice      *)
(*    instead of deleting it silently;                                    *)
(*  - job persists until reply committed or dead-lettered.               *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS Fixed,        \* TRUE = fixed design, FALSE = current code
          MaxAttempts,  \* TURN_ATTEMPTS = 3
          MaxSpawns,    \* MAX_JOB_SPAWNS = 4 (poison-pill bound)
          MaxFaults     \* bound on transient catalog faults (they recover)

VARIABLES acked,      \* bridge delivery acknowledged (204)
          job,        \* "none" | "persisted" | "deleted" | "dead"
          phase,      \* "idle" | "opening" | "turn" | "done"
          attempts,   \* turn attempts this spawn
          spawns,     \* total spawns incl. sweep replays
          faults,     \* transient catalog faults remaining
          replied,    \* reply committed to thread / posted to IRC
          notice,     \* visible failure notice posted
          crashed     \* worker/instance down, awaiting sweep

vars == <<acked, job, phase, attempts, spawns, faults, replied, notice, crashed>>

TypeOK ==
  /\ acked \in BOOLEAN /\ replied \in BOOLEAN /\ notice \in BOOLEAN
  /\ crashed \in BOOLEAN
  /\ job \in {"none", "persisted", "deleted", "dead"}
  /\ phase \in {"idle", "opening", "turn", "done"}
  /\ attempts \in 0..MaxAttempts
  /\ spawns \in 0..(MaxSpawns + 1)
  /\ faults \in 0..MaxFaults

Init ==
  /\ acked = FALSE /\ job = "none" /\ phase = "idle"
  /\ attempts = 0 /\ spawns = 0 /\ faults = MaxFaults
  /\ replied = FALSE /\ notice = FALSE /\ crashed = FALSE

\* Bridge delivers; receiver durably persists job, acks, spawns worker.
Deliver ==
  /\ ~acked
  /\ acked' = TRUE /\ job' = "persisted" /\ phase' = "opening"
  /\ spawns' = 1 /\ attempts' = 1
  /\ UNCHANGED <<faults, replied, notice, crashed>>

\* Catalog open succeeds (token valid, servers reachable): run turn.
OpenOK ==
  /\ phase = "opening" /\ ~crashed /\ faults = 0
  /\ phase' = "turn"
  /\ UNCHANGED <<acked, job, attempts, spawns, faults, replied, notice, crashed>>

\* Transient catalog fault: timeout or 401 during token refresh.
\* Current: burns a turn attempt. Fixed: refresh+backoff, separate budget.
OpenFault ==
  /\ phase = "opening" /\ ~crashed /\ faults > 0
  /\ faults' = faults - 1
  /\ IF Fixed
       THEN /\ phase' = "opening"          \* retry catalog open
            /\ UNCHANGED <<acked, job, attempts, spawns, replied, notice, crashed>>
       ELSE IF attempts < MaxAttempts
       THEN /\ attempts' = attempts + 1    \* retry whole turn
            /\ phase' = "opening"
            /\ UNCHANGED <<acked, job, spawns, replied, notice, crashed>>
       ELSE /\ phase' = "done"             \* attempts exhausted
            /\ job' = "deleted"            \* BUG: silent delete, no notice
            /\ UNCHANGED <<acked, attempts, spawns, replied, notice, crashed>>

\* Permanent failure (non-transient): fixed dead-letters + notice,
\* current deletes silently. Modeled when faults remain but turn
\* attempts are the only budget in current design (covered above);
\* here: model-turn permanent error after open.
TurnPermanentFail ==
  /\ phase = "turn" /\ ~crashed
  /\ phase' = "done"
  /\ IF Fixed
       THEN /\ job' = "dead" /\ notice' = TRUE
       ELSE /\ job' = "deleted" /\ notice' = notice
  /\ UNCHANGED <<acked, attempts, spawns, faults, replied, crashed>>

\* Turn succeeds: reply committed, then job deleted.
Reply ==
  /\ phase = "turn" /\ ~crashed
  /\ replied' = TRUE /\ phase' = "done" /\ job' = "deleted"
  /\ UNCHANGED <<acked, attempts, spawns, faults, notice, crashed>>

\* Instance crash mid-work; job (if persisted) survives on volume.
Crash ==
  /\ phase \in {"opening", "turn"} /\ ~crashed
  /\ crashed' = TRUE /\ phase' = "idle"
  /\ UNCHANGED <<acked, job, attempts, spawns, faults, replied, notice>>

\* Sweep replay after restart, bounded by MaxSpawns (poison-pill guard).
Sweep ==
  /\ crashed /\ job = "persisted"
  /\ crashed' = FALSE
  /\ IF spawns > MaxSpawns
       THEN /\ job' = "dead" /\ phase' = "done"
            /\ notice' = IF Fixed THEN TRUE ELSE notice
            /\ UNCHANGED <<acked, attempts, spawns, faults, replied>>
       ELSE /\ spawns' = spawns + 1 /\ attempts' = 1 /\ phase' = "opening"
            /\ UNCHANGED <<acked, job, faults, replied, notice>>

\* Terminal stutter so liveness is meaningful.
Done == phase = "done" /\ UNCHANGED vars
Idle == ~acked /\ UNCHANGED vars

Next == Deliver \/ OpenOK \/ OpenFault \/ TurnPermanentFail
        \/ Reply \/ Crash \/ Sweep \/ Done \/ Idle

Fairness == WF_vars(Next)   \* transient faults recover, sweep runs

Spec == Init /\ [][Next]_vars /\ Fairness

(***************************************************************************)
(* Properties                                                              *)
(***************************************************************************)

\* Safety: an acked message is never silently lost: job persisted,
\* or reply committed, or dead-lettered with a visible notice.
NoSilentLoss ==
  acked => (job = "persisted" \/ replied \/ (job = "dead" /\ notice))

\* Safety: no crash loop: spawns bounded by poison-pill guard + 1.
NoCrashLoop == spawns <= MaxSpawns + 1

\* Liveness: every acked message eventually reaches a state where
\* Codex responded, or a visible failure notice was posted.
\* (Under fairness + bounded transient faults.)
EventuallyResponds == acked ~> (replied \/ notice)

=============================================================================
