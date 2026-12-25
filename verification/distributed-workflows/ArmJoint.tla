---------------------------- MODULE ArmJoint ----------------------------
EXTENDS Five, ArmReplay

\* Start from a pending target. The third read occurs after local COMMIT.
\* At cut five, the winning retry has the locks but has not committed.
BeginSQL == Init /\ idx = 0
RunSQL ==
   IF idx = 8 THEN UNCHANGED <<s,idx>>
   ELSE /\ idx' = idx + 1
        /\ CASE idx = 0 -> Start
             [] idx = 1 -> UNCHANGED s
             [] idx = 2 -> Stage
             [] idx = 3 -> Failover
             [] idx = 4 -> Stage
             [] idx = 5 -> Cover
             [] idx = 6 -> Publish
             [] idx = 7 -> UNCHANGED s
Correspondence ==
    /\ Len(Frames) = Len(Expected)
    /\ IF idx = 0 THEN TRUE
       ELSE LET f == Frames[idx]
            IN /\ f = Expected[idx]
               /\ f[2] = s.term+1
               /\ f[4] = Shape(IF idx = 3 /\ s.tail THEN Settled ELSE s.db)
               /\ f[5] = Shape(s.db)
               /\ f[6] = IF s.exposed THEN 1 ELSE 0
=============================================================================
