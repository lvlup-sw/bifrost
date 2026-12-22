---------------------------- MODULE FinalArm ----------------------------
EXTENDS Naturals, Sequences, FiniteSets

\* One parent has already accepted arms 8 and 18. A competing session
\* locks 30. Cursor = ordinal of the last newly accepted item in this batch.
Base == [ids |-> {8,18}, left |-> 1, wake |-> 0, cursor |-> 2]
Items == <<8,30,19,19,18>>
Winners(r, locked) ==
    {i \in DOMAIN Items : /\ Items[i] \notin r.ids \cup locked
                         /\ \A j \in 1..(i-1) : Items[j] # Items[i]}
Drain(r,locked) ==
    LET good == Winners(r,locked)
        ids == {Items[i] : i \in good}
        n == Cardinality(ids \cap {8,18,19})
    IN [ids |-> r.ids \cup ids, left |-> r.left - n,
        wake |-> IF n > 0 /\ r.left = n THEN r.wake + 1 ELSE r.wake,
        cursor |-> IF good = {} THEN r.cursor ELSE
                   CHOOSE k \in good : \A j \in good : k >= j]
Settled == Drain(Base,{30})
Shape(r) == <<IF 8 \in r.ids THEN 1 ELSE 0,IF 18 \in r.ids THEN 1 ELSE 0,
              IF 19 \in r.ids THEN 1 ELSE 0, IF 30 \in r.ids THEN 1 ELSE 0,
              r.left,r.wake,r.cursor>>
=============================================================================
