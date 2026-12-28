------------------------ MODULE SuspensionRaces ------------------------
EXTENDS Naturals

CONSTANTS Last, Fault
VARIABLE s

\* A staged dispatch can commit one transaction before admission. At
\* each chosen clock sample compare the probe against the recovery scan.
Checkpoint == s \in [kind: {"committed"}, at: 0..Last, grace: 1..Last,
                    source: {"run","latest","old","none"}, owner: {"none","slot","queue","intent"}]
Sample == \E now \in 0..(2*Last) :
              s'=[kind |-> "checkpoint", at |-> s.at, grace |-> s.grace, now |-> now,
                  source |-> s.source, owner |-> s.owner]
Recoverable == s.owner="none" /\ s.source \in {"run","latest"} /\ s.at+s.grace<=s.now
Due == /\ s.owner="none"
       /\ (s.source="run" \/ (s.source="latest" /\ Fault#"ForgetLatest")
           \/ (s.source="old" /\ Fault="ReviveOld"))
       /\ s.at+(IF Fault="WrongGrace" THEN 0 ELSE s.grace) <= s.now
Discovery == IF s.kind="checkpoint" THEN Due=Recoverable ELSE TRUE

\* The only local timer can fire before, during or after a decision.
Sweep == s=[kind |-> "sweep", phase |-> "paused", wake |-> "armed"]
Fire ==
    /\ s.wake="armed"
    /\ s'=[s EXCEPT !.wake=CASE s.phase="stopped" -> "transferred"
                             [] s.phase="resumed" -> "ran"
                             [] OTHER -> IF Fault="DropWake" THEN "lost" ELSE "waiting"]
Decide ==
    /\ s.phase="paused"
    /\ \E phase \in {"stopped","resumed"} :
        s'=[s EXCEPT !.phase=phase,
                     !.wake=IF s.wake#"waiting" THEN s.wake
                            ELSE IF phase="resumed" \/ Fault="SweepAfterStop" THEN "ran" ELSE "transferred"]
Retained == IF s.kind="sweep"
            THEN s.phase="paused" \/ s.wake="armed" \/ s.wake=(IF s.phase="resumed" THEN "ran" ELSE "transferred")
            ELSE TRUE

\* Authorizations are admitted before I/O and keep the gate until
\* commit or rollback. A failed response and a terminal frame both close it.
Attempt == s=[kind |-> "attempt", closed |-> FALSE, admitted |-> 0, finished |-> 0,
              permits |-> 0, read |-> FALSE, seen |-> 0]
Enter ==
    /\ (~s.closed \/ Fault="LateCallback") /\ s.admitted<Last
    /\ s'=[s EXCEPT !.admitted=@+1]
Finish ==
    /\ s.finished<s.admitted
    /\ \E committed \in 0..1 : s'=[s EXCEPT !.finished=@+1, !.permits=@+committed]
Close == ~s.closed /\ s'=[s EXCEPT !.closed=TRUE]
Read ==
    /\ ~s.read /\ s.closed /\ (s.admitted=s.finished \/ Fault="EarlyRead")
    /\ s'=[s EXCEPT !.read=TRUE, !.seen=s.permits]
Drained == IF s.kind="attempt"
           THEN s.read => (s.admitted=s.finished /\ s.seen=s.permits) ELSE TRUE
NoReview == IF s.kind="attempt" THEN ~(s.read /\ s.seen=Last) ELSE TRUE
NoResume == IF s.kind="sweep" THEN s.wake#"ran" ELSE TRUE

Init == Checkpoint \/ Sweep \/ Attempt
Next == CASE s.kind="attempt" -> Enter \/ Finish \/ Close \/ Read \/ UNCHANGED s
          [] s.kind="sweep" -> Fire \/ Decide \/ UNCHANGED s
          [] s.kind="committed" -> Sample
          [] OTHER -> UNCHANGED s
Spec == Init /\ [][Next]_s
=============================================================================
