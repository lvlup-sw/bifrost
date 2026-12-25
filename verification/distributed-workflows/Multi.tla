------------------------------ MODULE Multi ------------------------------
EXTENDS Integers, FiniteSets
CONSTANTS Last, Count, Fault
ASSUME Last >= 2 /\ Count >= Last
\* Origin/control = 0. Intermediate cells each own a queued bucket
\* before relocation. Last is the common destination and HA group.
Ids == 1..Count
Source(i) == IF i < Last THEN i ELSE Last
VARIABLES calls, version, frozen, wallet, ha, term, tail
ctrl == <<version, frozen, wallet>>
server == <<ha, term, tail>>
vars == <<calls, ctrl, server>>
\* Row = home, epoch, copy stage, phase, permit, shadow identity.
\* Stages 0 open, 1 sealed, 2 cursor, 3 verified, 4 decided.
\* Phases 0 fresh, 1 waiting, 2 queued, 3 granted, 4 running,
\* 5 uncertain, 6 reply, 7 delivered, 8 applied.
\* Wallet 3: 0 unborn, 1 free at origin, 2 transit, 3 credited, 4 retired.
\* A locally committed but unconfirmed settlement is only a tail.
Init ==
    /\ calls = [i \in Ids |-> <<Source(i),0,0,0,0,0>>]
    /\ version = 0 /\ frozen = 0 /\ wallet = 0
    /\ ha = 0 /\ term = 0 /\ tail = 0
Up(c) == c # Last \/ ha = 0
Held == {calls[i][5] : i \in Ids} \ {0}
Available == IF wallet = 3 THEN {1,2,3} ELSE {1,2}
Open(i) == calls[i][3] = 0 /\ Up(calls[i][1])
Phase(i,p) == calls' = [calls EXCEPT ![i][4] = p]
Intake(i) ==
    /\ frozen = 0
    /\ (calls[i][4] = 0 \/ (calls[i][4] = 1 /\ Open(i)))
    /\ Phase(i,calls[i][4]+1) /\ UNCHANGED <<ctrl,server>>
Move(i) ==
    LET r == calls[i] IN
    /\ frozen = 0 /\ r[4] = 2 /\ Up(r[1])
    /\ (r[3] = 0 \/ Up(Last))
    /\ CASE r[3] = 0 -> r[1] # Last /\ calls' = [calls EXCEPT ![i][3] = 1]
         [] r[3] = 1 -> calls' = [calls EXCEPT ![i][3] = 2, ![i][6] = -1]
         [] r[3] = 2 -> calls' = [calls EXCEPT ![i][3] = 3,
                             ![i][6] = IF Fault = "MixImage" THEN Count+1-i ELSE i]
         [] r[3] = 3 -> r[6] = i /\ calls' = [calls EXCEPT ![i][1] = Last,
                                                   ![i][2] = 1, ![i][3] = 4]
         [] OTHER -> calls' = [calls EXCEPT ![i][3] = 0, ![i][6] = 0]
    /\ UNCHANGED <<ctrl,server>>
Grant(i) ==
    /\ frozen = 0 /\ Open(i) /\ calls[i][1] = Last /\ calls[i][4] = 2
    /\ \E u \in Available : (u \notin Held \/ Fault = "ShareUnit")
       /\ calls' = [calls EXCEPT ![i][4] = 3, ![i][5] = u]
    /\ UNCHANGED <<ctrl,server>>
Dispatch(i) ==
    /\ Open(i) /\ calls[i][4] = 3 /\ Phase(i,4)
    /\ UNCHANGED <<ctrl,server>>
Prepare(i) ==
    /\ Open(i) /\ calls[i][4] \in {4,5} /\ tail = 0
    /\ tail' = i /\ UNCHANGED <<calls,ctrl,ha,term>>
Confirm ==
    /\ ha = 0 /\ tail # 0
    /\ calls' = [calls EXCEPT ![tail][4] = 6, ![tail][5] = 0]
    /\ tail' = 0 /\ UNCHANGED <<ctrl,ha,term>>
\* One confirmed commit may reconcile a set of uncertain attempts.
BatchFinish ==
    /\ ha = 0 /\ tail = 0
    /\ \E batch \in SUBSET {i \in Ids : calls[i][4] = 5} :
       /\ batch # {}
       /\ calls' = [i \in Ids |-> IF i \in batch
                     THEN [calls[i] EXCEPT ![4] = 6, ![5] = 0] ELSE calls[i]]
    /\ UNCHANGED <<ctrl,server>>
Reply(i) ==
    /\ calls[i][4] \in {6,7} /\ Phase(i,calls[i][4]+1)
    /\ UNCHANGED <<ctrl,server>>
Freeze ==
    /\ frozen = 0 /\ version < 2 /\ ha = 0
    /\ (\A i \in Ids : calls[i][3] = 0)
    /\ (version = 0 \/ wallet >= 2)
    /\ frozen' = 1 /\ UNCHANGED <<calls,version,wallet,server>>
Resize ==
    /\ frozen = 1 /\ ha = 0
    /\ (version = 0 \/ (wallet = 3 /\ 3 \notin Held) \/ Fault = "CutEarly")
    /\ wallet' = IF version = 0 THEN 1 ELSE 4
    /\ version' = version+1 /\ frozen' = 0 /\ UNCHANGED <<calls,server>>
Transfer ==
    /\ ((wallet = 1 /\ frozen = 0) \/
        (wallet = 2 /\ ha = 0 /\ (frozen = 0 \/ Fault # "BlockDrain")))
    /\ wallet' = wallet+1 /\ UNCHANGED <<calls,version,frozen,server>>
Fail ==
    /\ term = 0 /\ ha < 2 /\ ha' = ha+1
    /\ UNCHANGED <<calls,ctrl,term,tail>>
Promote ==
    /\ ha = 2 /\ ha' = 0 /\ term' = 1 /\ tail' = 0
    /\ calls' = [i \in Ids |-> IF calls[i][4] = 4 /\ calls[i][1] = Last
        THEN [calls[i] EXCEPT ![4] = IF Fault = "MissSibling" /\ i = 2 THEN 4 ELSE 5]
        ELSE calls[i]]
    /\ UNCHANGED ctrl
Work(i) == Intake(i) \/ Move(i) \/ Grant(i) \/ Dispatch(i) \/ Prepare(i) \/ Reply(i)
Action == (\E i \in Ids : Work(i)) \/ Confirm \/ BatchFinish \/ Freeze \/ Resize \/ Transfer \/ Fail \/ Promote
Next == Action \/ UNCHANGED vars
Spec == Init /\ [][Next]_vars

Images == \A i \in Ids : LET r == calls[i] IN
    /\ r[1] = (IF r[2] = 0 THEN Source(i) ELSE Last)
    /\ (r[3] # 0 => r[4] = 2 /\ frozen = 0)
    /\ r[6] = (CASE r[3] = 2 -> -1 [] r[3] \in {3,4} -> i [] OTHER -> 0)
    /\ (r[4] >= 3 => r[1] = Last /\ r[3] = 0)
Exclusive ==
    /\ Held \subseteq Available
    /\ Cardinality(Held) = Cardinality({i \in Ids : calls[i][4] \in 3..5})
    /\ (\A i \in Ids : (calls[i][4] \in 3..5) <=> calls[i][5] # 0)
    /\ (tail # 0 => calls[tail][4] \in {4,5})
Drain == [][version = 0 \/ (wallet = 3 /\ 3 \notin Held)]_version
AllRecovered == [][ha = 2 /\ tail' = 0 /\
    \A i \in Ids : calls'[i][5] = calls[i][5] /\
      calls'[i][4] = (IF calls[i][4] = 4 THEN 5 ELSE calls[i][4])]_term
Monotone == [][\A i \in Ids : calls'[i][4] >= calls[i][4]]_calls
NoOverlap == ~(wallet = 2 /\ frozen = 1 /\ tail # 0 /\ ha = 2 /\
                calls[1][2] = 1 /\ calls[1][4] = 4 /\ calls[2][4] = 4)
NoTripleRecovery == ~(frozen = 1 /\ Cardinality(Held) = 3 /\
                      (\A i \in Ids : calls[i][4] = 5))
NoParallelCopy == ~(calls[1][3] = 2 /\ calls[2][3] = 2)
\* Finite acyclic work. No requirement that a new admin operation starts.
Fair == Spec /\ WF_vars((\E i \in Ids : Work(i)) \/ Confirm \/ Resize
            \/ Transfer \/ (ha # 0 /\ (Fail \/ Promote)))
Progress ==
    /\ (\A i \in Ids : calls[i][4] = 1 ~> calls[i][4] = 8)
    /\ (frozen = 1 ~> frozen = 0)
    /\ (wallet = 2 ~> wallet # 2)
    /\ (ha # 0 ~> ha = 0)
=============================================================================
