--------------------------- MODULE Compact ---------------------------
EXTENDS Integers, FiniteSets, Sequences
CONSTANT Fault
\* Accepted positions are those passing job, lock, attempt and gate checks.
\* A current ticket represents both the writer term and scheduler version.
VARIABLES batch, eligible, current, prior, proposed, phase, receipts, turn, version, published
params == <<batch, eligible, current, prior, proposed>>
image == <<receipts, turn, version>>
vars == <<params, phase, image, published>>
Keys == 0..2
Init ==
    /\ batch \in UNION {[1..n -> Keys] : n \in 1..3}
    /\ eligible \in SUBSET DOMAIN batch
    /\ current \in BOOLEAN
    /\ prior \in 0..1 /\ proposed \in 0..1
    /\ phase = "start" /\ receipts = {} /\ turn = prior
    /\ version = 0 /\ published = {}
Ids == {batch[i] : i \in DOMAIN batch}
Saved == {batch[i] : i \in eligible}
Ordinary == {i \in DOMAIN batch : batch[i] # 2}
Max(S) == CHOOSE i \in S : \A j \in S : j <= i
\* Reference checks each position and the final ordinary ordinal.
Expected == IF Ordinary = {} THEN prior ELSE 1-batch[Max(Ordinary)]
Valid ==
    /\ current /\ proposed = Expected
    /\ \A i \in DOMAIN batch : i \in eligible /\
        (\A j \in DOMAIN batch : i # j => batch[i] # batch[j])
\* Candidate checks two counts and folds away trailing recovery items.
Actual == IF Fault = "KeyOrder" /\ Ids \ {2} # {} THEN 1-Max(Ids \ {2})
          ELSE IF batch[Len(batch)] # 2 THEN 1-batch[Len(batch)]
          ELSE IF Len(batch) > 1 /\ batch[Len(batch)-1] # 2 THEN 1-batch[Len(batch)-1]
          ELSE IF batch[1] # 2 THEN 1-batch[1]
          ELSE prior
Accept ==
    /\ current \/ Fault = "OldTicket"
    /\ proposed = Actual
    /\ Cardinality(Ids) = Len(batch) \/ Fault = "Dedup"
    /\ Cardinality(Saved) = (IF Fault = "Dedup" THEN Cardinality(Ids) ELSE Len(batch))
       \/ Fault = "Partial"
Apply ==
    /\ phase = "start"
    /\ phase' = IF Accept THEN "pending" ELSE "stop"
    /\ receipts' = IF Accept THEN Saved ELSE {}
    /\ turn' = IF Accept THEN Actual ELSE prior
    /\ version' = IF Accept THEN 1 ELSE 0
    /\ UNCHANGED <<params, published>>
\* Abstract a qualified promotion retaining or losing the tentative suffix.
Resolve ==
    /\ phase = "pending" /\ phase' = "stop"
    /\ \/ /\ UNCHANGED image /\ published' = Ids
       \/ /\ receipts' = {} /\ version' = 0 /\ turn' = prior
          /\ published' = IF Fault = "AckLost" THEN Ids ELSE {}
    /\ UNCHANGED params
Next == Apply \/ Resolve \/ (phase = "stop" /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars
Scalar ==
    /\ (phase = "pending" => Valid /\ published = {} /\ version = 1)
    /\ (version = 1 => Valid /\ turn = Expected /\ receipts = Ids)
    /\ (version = 0 => turn = prior /\ receipts = {})
    /\ (phase = "stop" => published = receipts)
    /\ (phase # "start" => (Accept <=> Valid))
======================================================================
