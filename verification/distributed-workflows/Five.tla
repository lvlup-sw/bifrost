---------------------------- MODULE Five ----------------------------
EXTENDS FinalArm
CONSTANT Fault
VARIABLE s
\* call phases 0=request, 1=running, 2=uncertain, 3=reply,
\* 4=origin wake, 5=applied, 6=late. Work is durable, hints are volatile.
\* Installation 0=A,1=sealed,2=B,3=sealed,4=A. The origin moves separately.
\* Wallet follows A -> B -> C -> A. Odd serial states are outstanding debits.
Home == IF s.move = 2 THEN 1 ELSE 0
Open == s.move \in {0,2,4}
Holder == (s.wallet \div 2) % 3
Live == s.phase \in {1,2}
Charge == {1,2}
Init == s = [move |-> 0, catalog |-> 0, pin |-> 0, origin |-> 0, visit |-> 0,
             term |-> 0, phase |-> 0, work |-> 0, starts |-> 0,
             result |-> 0, applications |-> 0, wallet |-> 0,
             resize |-> 0, held |-> {}, tail |-> FALSE, db |-> Base,
             exposed |-> FALSE, turn |-> 0, installed |-> 0, inserted |-> FALSE,
             limit |-> 3, reuse |-> 0, localOK |-> TRUE]

Move ==
    /\ s.move < 4 /\ ~Live /\ s.resize # 1
    /\ (s.move # 2 \/ s.catalog = 1)
    /\ s' = [s EXCEPT !.move = @+1,
            !.installed = IF Open THEN 9 ELSE s.move+1]
Cut ==
    /\ s.move = 2 /\ s.catalog = 0 /\ s.resize # 1
    /\ s' = [s EXCEPT !.catalog = 1, !.pin = IF Fault = "Repin" THEN 1 ELSE @]
Origin ==
    /\ s.phase \in {3,4} /\ s.origin = 0 /\ Open /\ s.resize # 1
    /\ s' = [s EXCEPT !.origin = 1]
Replace ==
    /\ s.visit = 0 /\ s.phase \in {3,4}
    /\ s' = [s EXCEPT !.visit = 1]
\* An old caller or delayed enable for A, including a missing-key start.
Stale ==
    /\ s.move = 4 /\ s.catalog = 1
    /\ IF s.installed = 0 \/ Fault = "OldEpoch"
          THEN s' = [s EXCEPT !.inserted = TRUE] ELSE UNCHANGED s
DelayedEnable ==
    /\ s.move = 4 /\ s.catalog = 1
    /\ IF s.installed = 9 \/ Fault = "OldEnable"
          THEN s' = [s EXCEPT !.installed = 2] ELSE UNCHANGED s
Transfer ==
    /\ s.wallet < 6 /\ s.held = {}
    /\ ((s.wallet % 2 = 1 /\ Fault # "FreezeCredit") \/ s.resize # 1)
    /\ s' = [s EXCEPT !.wallet = @+1]
Resize ==
    /\ Open /\ s.resize < 2
    /\ (s.resize = 0 \/ s.wallet % 2 = 0)
    /\ s' = [s EXCEPT !.resize = @+1, !.limit = IF s.resize = 1 THEN 2 ELSE @]
\* A lost ACK for the first credit must never rewind version 2 or 3.
OldCredit ==
    /\ s.wallet >= 4 /\ s.resize > 0
    /\ s' = [s EXCEPT !.wallet = IF Fault = "ReplayCredit" THEN 2 ELSE @]
Start ==
    /\ Open /\ s.phase = 0 /\ s.wallet % 2 = 0 /\ Holder = Home
    /\ s.resize # 1
    /\ s' = [s EXCEPT !.starts = @+1, !.phase = 1, !.work = 1,
               !.held = IF Fault = "Partial" THEN {1} ELSE Charge]
Cancel ==
    /\ Open /\ s.phase = 0
    /\ s' = [s EXCEPT !.result = 2, !.phase = 3, !.work = 3]
Revive ==
    /\ s.result = 2 /\ Open
    /\ s' = [s EXCEPT !.starts = IF Fault = "Revive" THEN @+1 ELSE @]
LoseWorker ==
    /\ s.phase = 1 /\ ~s.tail
    /\ s' = [s EXCEPT !.phase = 2, !.work = 2,
               !.held = IF Fault = "Refund" THEN {} ELSE @]
\* A provider resolution authorizes settlement if the worker was lost.
Stage ==
    /\ Live /\ ~s.tail
    /\ \E aux \in {0,1} :
        /\ (aux = Home \/ Fault = "Split")
        /\ s' = [s EXCEPT !.tail = TRUE, !.exposed = (Fault = "Early"),
                           !.localOK = (aux = Home)]
Failover ==
    /\ s.tail /\ s.term = 0
    /\ s' = [s EXCEPT !.tail = FALSE, !.term = 1,
              !.work = IF Fault = "Forget" THEN 9 ELSE @,
              !.turn = IF Fault = "Reset" THEN 0 ELSE @]
StaleRelease ==
    /\ s.term = 1 /\ Live
    /\ s' = [s EXCEPT !.held = IF Fault = "OldHost" THEN {} ELSE @]
\* A new job can take the returned bundle. The old holder can replay a
\* late completion, even on the same cell. Only the new holder can free it.
Regrant ==
    /\ s.reuse = 0 /\ s.wallet = 6 /\ s.resize = 2 /\ s.move = 4
    /\ s.result = 1 /\ s.held = {}
    /\ s' = [s EXCEPT !.reuse = 1, !.held = Charge]
Release(holder) ==
    /\ s.reuse = 1
    /\ IF holder = 2 THEN s' = [s EXCEPT !.reuse = 2, !.held = {}]
       ELSE IF Fault = "StaleHolder" THEN s' = [s EXCEPT !.held = {}]
            ELSE UNCHANGED s
Cover ==
    /\ s.tail
    /\ s' = [s EXCEPT !.result = 1, !.phase = 3, !.work = 3,
               !.tail = FALSE, !.db = IF Fault = "LostWake"
                    THEN [Settled EXCEPT !.wake = 0] ELSE Settled, !.held = {}]
Publish ==
    /\ s.result = 1 /\ ~s.exposed
    /\ s' = [s EXCEPT !.exposed = TRUE]
Receive ==
    /\ s.phase = 3
    /\ LET next == IF s.visit = 0 THEN 4 ELSE 6
       IN s' = [s EXCEPT !.phase = next, !.work = IF next = 4 THEN 4 ELSE 9]
Apply ==
    /\ s.phase = 4
    /\ LET apply == s.visit = 0 \/ Fault = "WrongVisit"
       IN s' = [s EXCEPT !.phase = IF apply THEN 5 ELSE 6, !.work = 9,
                  !.applications = IF apply THEN @+1 ELSE @]
Conflict ==
    /\ s.phase >= 3 /\ s.origin = 1
    /\ s' = [s EXCEPT !.result = IF Fault = "Conflict" THEN 3 ELSE @]
\* A full hot class cannot take the continuously eligible quiet class's turn.
\* Recovery uses a reserved slot independently of these two ordinary classes.
Serve ==
    /\ s' = [s EXCEPT !.turn = IF Fault = "Starve" THEN 0 ELSE 1-@]

Next == Move \/ Cut \/ Origin \/ Replace \/ Stale \/ DelayedEnable \/ Transfer \/ Resize
     \/ OldCredit \/ Start \/ Cancel \/ Revive \/ LoseWorker \/ Stage
     \/ Failover \/ StaleRelease \/ Cover \/ Publish \/ Receive \/ Apply
     \/ Conflict \/ Serve \/ Regrant \/ Release(1) \/ Release(2)
Spec == Init /\ [][Next]_s

Authority == s.pin = 0 /\ ~s.inserted /\ (Live => Open)
          /\ s.installed = IF Open THEN s.move ELSE 9
Durable == /\ s.localOK
           /\ (~s.exposed \/ s.result = 1)
           /\ (s.db = IF s.result = 1 THEN Settled ELSE Base)
           /\ (s.db.wake = IF s.result = 1 THEN 1 ELSE 0)
           /\ (s.tail => Live)
Invocation == /\ s.starts \in 0..1 /\ s.applications \in 0..1
              /\ (s.result = 2 => s.starts = 0)
              /\ (s.result = 1 => s.starts = 1)
              /\ (s.phase >= 3 => s.result \in {1,2})
              /\ (s.applications = 1 => s.phase = 5 /\ s.visit = 0)
Capacity == /\ Cardinality(s.held) <= s.limit
            /\ s.held = IF Live \/ s.reuse = 1 THEN Charge ELSE {}
            /\ (s.reuse = 1 => s.wallet = 6 /\ ~Live)
            /\ (Live => s.wallet % 2 = 0 /\ Holder = Home)
Recover == s.work = IF s.phase < 5 THEN s.phase ELSE 9
Monotone == [][s.wallet' >= s.wallet /\ (s.term' > s.term => s.turn' = s.turn)]_s

\* Reachability controls. A violation of each negated goal is required.
NoReturn == ~(s.move = 4 /\ s.catalog = 1 /\ s.origin = 1 /\ s.phase = 6)
NoRetry == ~(s.term = 1 /\ s.exposed /\ s.phase = 5 /\ s.starts = 1)
NoCancel == ~(s.move = 4 /\ s.origin = 1 /\ s.result = 2 /\ s.phase = 6)
NoResize == ~(s.wallet = 5 /\ s.resize = 1 /\ s.term = 1)
NoRecovery == ~(s.term = 1 /\ s.phase = 2 /\ s.turn = 1)
NoJoint == ~(s.term = 1 /\ s.move = 4 /\ s.catalog = 1 /\ s.origin = 1 /\
             s.wallet = 6 /\ s.resize = 2 /\ s.phase = 6 /\ s.exposed)

\* After service returns, cuts finish, packets retry and providers resolve.
\* Cancellation is optional. No fairness assumption favors the quiet class.
Fair == Spec /\ WF_s(Move) /\ WF_s(Cut) /\ WF_s(Transfer) /\ WF_s(Resize)
        /\ WF_s(Start) /\ WF_s(Stage) /\ WF_s(Cover) /\ WF_s(Publish)
        /\ WF_s(Receive) /\ WF_s(Apply) /\ WF_s(Serve) /\ WF_s(Release(2))
Progress == <>(s.phase >= 5) /\ <>(s.resize = 2 /\ s.wallet = 6 /\ s.move = 4)
            /\ []<>(s.turn = 1) /\ []<>(s.turn = 0)
            /\ (s.result = 1 ~> s.exposed) /\ (s.reuse = 1 ~> s.reuse = 2)
=============================================================================
