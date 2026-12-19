---------------------------- MODULE CodexTurns ----------------------------
EXTENDS Naturals, FiniteSets, TLC
CONSTANTS Workers, Deliveries, Mode, MaxEpoch
VARIABLES pending, active, lease, epoch, effects, staleEffect, lostStop, stopTarget
vars == <<pending, active, lease, epoch, effects, staleEffect, lostStop, stopTarget>>
None == "none"
Idle == [d |-> None, token |-> 0, issued |-> FALSE]

Init ==
    /\ pending = Deliveries
    /\ active = [w \in Workers |-> Idle]
    /\ lease = None
    /\ epoch = 0
    /\ effects = [d \in Deliveries |-> 0]
    /\ staleEffect = FALSE
    /\ lostStop = FALSE
    /\ stopTarget = None

Running(w) == active[w].d # None
Owns(w) ==
    /\ Running(w)
    /\ IF Mode = "delivery" THEN TRUE
       ELSE lease = w /\ active[w].token = epoch

Begin(w,d) ==
    /\ ~Running(w) /\ d \in pending /\ d # stopTarget
    /\ IF Mode = "delivery"
       THEN /\ \A v \in Workers : active[v].d # d
            /\ UNCHANGED <<lease, epoch>>
       ELSE /\ lease = None /\ epoch < MaxEpoch
            /\ lease' = w /\ epoch' = epoch + 1
    /\ active' = [active EXCEPT ![w] = [d |-> d, token |-> epoch', issued |-> FALSE]]
    /\ UNCHANGED <<pending, effects, staleEffect, lostStop, stopTarget>>

\* Abstract a clock expiry and atomic takeover: the old worker can wake back up.
TakeOver(w,d) ==
    /\ Mode # "delivery" /\ lease # None /\ lease # w
    /\ ~Running(w) /\ d \in pending /\ d # stopTarget /\ epoch < MaxEpoch
    /\ lease' = w /\ epoch' = epoch + 1
    /\ active' = [active EXCEPT ![w] = [d |-> d, token |-> epoch', issued |-> FALSE]]
    /\ UNCHANGED <<pending, effects, staleEffect, lostStop, stopTarget>>

\* Represents dispatch of a tool request, not committing the thread history.
Tool(w) ==
    /\ Running(w) /\ ~active[w].issued
    /\ active[w].d # stopTarget
    /\ (Mode = "unfenced" \/ Owns(w))
    /\ effects[active[w].d] < 2
    /\ effects' = [effects EXCEPT ![active[w].d] = @ + 1]
    /\ active' = [active EXCEPT ![w].issued = TRUE]
    /\ staleEffect' = staleEffect \/ (Mode # "delivery" /\ ~Owns(w))
    /\ UNCHANGED <<pending, lease, epoch, lostStop, stopTarget>>

Crash(w) ==
    /\ Running(w)
    /\ active' = [active EXCEPT ![w] = Idle]
    /\ lease' = IF lease = w THEN None ELSE lease
    /\ UNCHANGED <<pending, epoch, effects, staleEffect, lostStop, stopTarget>>

\* Cancellation and completion both remove the durable job. No external
\* effects are undone. In lease modes only the current epoch may finish it.
Finish(w) ==
    /\ Owns(w) /\ active[w].d \in pending
    /\ pending' = pending \ {active[w].d}
    /\ active' = [active EXCEPT ![w] = Idle]
    /\ lease' = IF lease = w THEN None ELSE lease
    /\ UNCHANGED <<epoch, effects, staleEffect, lostStop, stopTarget>>

\* sender is a worker handling the IRC POST; target is the active turn.
\* Isolate unambiguous stop routing by requiring exactly one owner.
Stop(sender,target) ==
    /\ Owns(target)
    /\ \A v \in Workers : Owns(v) => v = target
    /\ stopTarget = None /\ ~lostStop
    /\ IF Mode = "delivery" /\ sender # target
       THEN lostStop' = TRUE /\ UNCHANGED stopTarget
       ELSE stopTarget' = active[target].d /\ UNCHANGED lostStop
    /\ UNCHANGED <<pending, active, lease, epoch, effects, staleEffect>>

Next ==
    \/ \E w \in Workers, d \in Deliveries : Begin(w,d) \/ TakeOver(w,d)
    \/ \E w \in Workers : Tool(w) \/ Crash(w) \/ Finish(w)
    \/ \E s,t \in Workers : Stop(s,t)

Spec == Init /\ [][Next]_vars
TypeOK ==
    /\ pending \subseteq Deliveries
    /\ active \in [Workers -> [d : Deliveries \cup {None}, token : 0..MaxEpoch, issued : BOOLEAN]]
    /\ lease \in Workers \cup {None} /\ epoch \in 0..MaxEpoch
    /\ effects \in [Deliveries -> 0..2]
    /\ staleEffect \in BOOLEAN /\ lostStop \in BOOLEAN
    /\ stopTarget \in Deliveries \cup {None}
OneAuthorized == Cardinality({w \in Workers : Owns(w)}) <= 1
NoStaleEffect == ~staleEffect
NoLostStop == ~lostStop
AtMostOnceEffect == \A d \in Deliveries : effects[d] <= 1
=============================================================================
