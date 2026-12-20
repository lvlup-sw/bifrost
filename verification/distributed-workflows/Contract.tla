----------------------------- MODULE Contract -----------------------------
EXTENDS Integers, Sequences, FiniteSets
\* Rows are (slot, recovery/work index, outbox kind, ledger kind).
Matrix == << <<1,1,0,0>>, <<2,1,0,0>>, <<0,2,0,0>>, <<0,3,0,0>>,
             <<0,4,0,0>>, <<0,5,0,0>>, <<0,6,0,0>>, <<0,7,0,0>>,
             <<0,8,0,1>>, <<0,8,0,2>>, <<0,0,0,0>>, <<0,9,1,0>>,
             <<0,5,2,0>>, <<0,9,3,0>>, <<0,10,0,0>>, <<0,0,0,0>>, <<3,11,0,0>> >>
\* An arm snapshot comprises the receipted IDs, remaining count and wakes.
Snapshot(ids,total) == <<ids, total-Cardinality(ids), IF Cardinality(ids)=total THEN 1 ELSE 0>>
RECURSIVE Scalar(_,_,_,_)
Scalar(xs,eligible,prior,n) ==
    IF n=0 THEN prior ELSE
    LET prev == Scalar(xs,eligible,prior,n-1) IN
    IF xs[n] \in eligible THEN prev \cup {xs[n]} ELSE prev
============================================================================
