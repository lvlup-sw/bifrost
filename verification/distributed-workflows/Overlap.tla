---------------------------- MODULE Overlap ----------------------------
EXTENDS Five
VARIABLE i

\* A successful replay must get to the final self-loop. A disabled step
\* anywhere in the middle deadlocks. Force the order of the actual races.
BeginTrace == Init /\ i = 0
Walk ==
    IF i = 35 THEN UNCHANGED <<s,i>>
    ELSE /\ i' = i + 1
         /\ CASE i = 0 -> Start
              [] i = 1 -> Serve
              [] i = 2 -> LoseWorker
              [] i = 3 -> Stage
              [] i = 4 -> Failover
              [] i = 5 -> StaleRelease
              [] i = 6 -> Serve
              [] i = 7 -> Stage
              [] i = 8 -> Cover
              [] i = 9 -> Move
              [] i = 10 -> Move
              [] i = 11 -> Cut
              [] i = 12 -> Origin
              [] i = 13 -> Replace
              [] i = 14 -> Transfer
              [] i = 15 -> Transfer
              [] i = 16 -> Transfer
              [] i = 17 -> Resize
              [] i = 18 -> Transfer
              [] i = 19 -> OldCredit
              [] i = 20 -> Resize
              [] i = 21 -> Move
              [] i = 22 -> Move
              [] i = 23 -> DelayedEnable
              [] i = 24 -> Stale
              [] i = 25 -> Transfer
              [] i = 26 -> Transfer
              [] i = 27 -> Publish
              [] i = 28 -> Conflict
              [] i = 29 -> Receive
              [] i = 30 -> Regrant
              [] i = 31 -> OldCredit
              [] i = 32 -> Release(1)
              [] i = 33 -> Release(2)
              [] i = 34 -> Serve
FinishTrace == /\ (i = 5 => s.phase = 2 /\ s.turn = 1 /\ s.held = Charge)
               /\ (i = 18 => s.wallet = 3 /\ s.resize = 1)
               /\ (i = 33 => s.reuse = 1 /\ s.held = Charge)
               /\ (i = 35 => s.phase = 6 /\ s.origin = 1 /\ s.starts = 1 /\
                     s.result = 1 /\ s.exposed /\ s.applications = 0 /\
                     s.move = 4 /\ s.catalog = 1 /\ s.term = 1 /\
                     s.wallet = 6 /\ s.limit = 2 /\ s.held = {} /\ s.work = 9)
=============================================================================
