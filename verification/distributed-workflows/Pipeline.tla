----------------------------- MODULE Pipeline -----------------------------
EXTENDS Integers
CONSTANT Fault
\* Query IDs 1..5. Any one error or none. Any placement of syncs.
VARIABLES pos, bad, syncs, aborted, pending, committed, published
vars == <<pos,bad,syncs,aborted,pending,committed,published>>
Init == /\ pos = 1 /\ bad \in 0..5 /\ syncs \in SUBSET (1..4)
        /\ aborted = FALSE /\ pending = {} /\ committed = {} /\ published = {}
Step ==
    LET failed == aborted \/ pos = bad
        group == IF failed THEN {} ELSE pending \cup {pos}
        sync == pos \in syncs \/ pos = 5
    IN /\ pos <= 5 /\ pos' = pos+1
       /\ committed' = IF sync THEN committed \cup group ELSE committed
       /\ published' = IF Fault = "BeforeSync" THEN committed' \cup group ELSE committed'
       /\ pending' = IF sync THEN {} ELSE group
       /\ aborted' = (failed /\ ~sync)
       /\ UNCHANGED <<bad,syncs>>
Next == Step \/ (pos = 6 /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars
Confirmed == published = committed
Boundary == pos = 6 => committed =
    {i \in 1..5 : bad = 0 \/ \E s \in syncs : (i <= s /\ s < bad) \/ (bad <= s /\ s < i)}
=============================================================================
