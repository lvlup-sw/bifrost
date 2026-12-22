-------------------------- MODULE Continuity --------------------------
EXTENDS Integers, FiniteSets
CONSTANT Fault
Sites == 0..2
\* A component can communicate with the trusted control service. A majority
\* is needed to change authority. Isolation alone never extinguishes a writer.
VARIABLES net, home, phase, elected, writers, copies, rounds, cursor, small
ha == <<home,phase,elected,writers,copies,rounds>>
lane == <<cursor,small>>
vars == <<net,ha,lane>>
Quorum == Cardinality(net) >= 2
Init ==
    /\ net = Sites /\ home = 0 /\ writers = {0} /\ copies = Sites
    /\ phase = "up" /\ elected = {} /\ rounds = 0
    /\ cursor = 0 /\ small = FALSE

Partition ==
    /\ net' \in SUBSET Sites /\ net' # net
    /\ UNCHANGED <<ha,lane>>
Suspect ==
    /\ phase = "up" /\ home \notin net /\ phase' = "suspect"
    /\ UNCHANGED <<net,home,elected,writers,copies,rounds,lane>>
Fence ==
    /\ phase = "suspect" /\ Quorum /\ phase' = "closed"
    /\ writers' = IF Fault = "TimeoutFence" THEN writers ELSE {}
    /\ UNCHANGED <<net,home,elected,copies,rounds,lane>>
Claim ==
    /\ phase = "closed" /\ (Quorum \/ Fault = "Minority")
    /\ (elected = {} \/ Fault = "Race")
    /\ \E c \in net \ ({home} \cup elected) :
          /\ (c \in copies \/ Fault = "Behind")
          /\ elected' = elected \cup {c}
    /\ UNCHANGED <<net,home,phase,writers,copies,rounds,lane>>
Promote ==
    /\ phase = "closed" /\ Quorum /\ home' \in net \cap elected
    /\ writers' = writers \cup {home'} /\ phase' = "up" /\ elected' = {}
    \* Only coverage saturates. The real term never wraps (Continuity.lean).
    /\ rounds' = IF rounds < 2 THEN rounds+1 ELSE rounds
    /\ cursor' = IF Fault = "ResetTurn" THEN 0 ELSE cursor
    /\ UNCHANGED <<net,copies,small>>
\* A stale grant for the initial writer is delivered after two changes.
Delayed ==
    /\ Fault = "ABA" /\ rounds = 2 /\ phase = "up" /\ home # 0 /\ 0 \in net
    /\ writers' = writers \cup {0}
    /\ UNCHANGED <<net,home,phase,elected,copies,rounds,lane>>

\* Class 0 and recovery class 2 immediately refill. Class 1 may appear
\* arbitrarily often. Each confirmed selection is one slot of a serial drain.
Arrive ==
    /\ ~small /\ small' = TRUE /\ UNCHANGED <<net,ha,cursor>>
Pick == IF Fault = "Priority" THEN 0
        ELSE IF cursor = 1 /\ ~small THEN 2 ELSE cursor
Serve ==
    /\ phase = "up" /\ home \in net /\ Quorum
    /\ \E peer \in net \ {home} : copies' = {home,peer}
    /\ cursor' = (Pick+1) % 3
    /\ small' = (small /\ Pick # 1)
    /\ UNCHANGED <<net,home,phase,elected,writers,rounds>>
Next == Partition \/ Suspect \/ Fence \/ Claim \/ Promote \/ Delayed \/ Arrive \/ Serve
Spec == Init /\ [][Next]_vars
Exclusive == writers = (IF phase = "closed" THEN {} ELSE {home})
Prefix == home \in copies /\ elected \subseteq copies /\ Cardinality(copies) >= 2
Winner == Cardinality(elected) <= 1 /\ (elected # {} => phase = "closed")
Control == [][Quorum]_elected
\* Do not assume that any particular class wins. A full network returns
\* infinitely often and intermittently enabled protocol steps get a turn.
Fair == Spec /\ []<>(net = Sites)
             /\ SF_vars(Fence) /\ SF_vars(Claim) /\ SF_vars(Promote) /\ SF_vars(Serve)
Weak == Spec /\ []<>(net = Sites) /\ WF_vars(Fence) /\ WF_vars(Claim)
             /\ WF_vars(Promote) /\ WF_vars(Serve)
Unhealed == Spec /\ SF_vars(Fence) /\ SF_vars(Claim) /\ SF_vars(Promote) /\ SF_vars(Serve)
Progress ==
    /\ (phase # "up" ~> phase = "up")
    /\ (small ~> ~small)
    /\ []<> <<Serve /\ Pick = 0>>_vars
    /\ []<> <<Serve /\ Pick = 2>>_vars

NoReturn == ~(rounds = 2 /\ home = 0 /\ phase = "up" /\ small /\ copies # Sites)
NoStall == ~(rounds = 2 /\ phase = "closed" /\ elected # {} /\ net = {} /\ small)
======================================================================
