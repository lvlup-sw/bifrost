------------------------------ MODULE Kernel ------------------------------
EXTENDS Contract
CONSTANT Fault
VARIABLES xs, prior, locked, bad, phase, rows, remaining, wakes, visible
input == <<xs,prior,locked,bad>>
image == <<rows,remaining,wakes>>
vars == <<input,phase,image,visible>>
Keys == 1..2
Init ==
    /\ xs \in UNION {[1..n -> Keys] : n \in 1..3}
    /\ prior \in SUBSET Keys /\ locked \in SUBSET Keys
    \* Each defect targets key 2, allowing mixed success.
    /\ bad \in {"None","Epoch","Nonce","EqualExpiry","Alias","HiddenUnique",
                 "Manifest","CancelEdge","Rank","Schema","Unknown","CallerGrant"}
    /\ phase = "begin" /\ rows = prior /\ remaining = 2-Cardinality(prior) /\ wakes = Snapshot(prior,2)[3] /\ visible = prior
Expected == Scalar(xs, locked \ (IF bad="None" THEN {} ELSE {2}),prior,Len(xs))
Accepted ==
    {i \in DOMAIN xs :
      /\ xs[i] \notin prior
      /\ (xs[i] \in locked \/ Fault = "SkipBusy")
      /\ (xs[i] = 1 \/ bad = "None" \/ bad = Fault)}
Apply ==
    /\ phase = "begin" /\ phase' = "open"
    /\ rows' = prior \cup {xs[i] : i \in Accepted}
    /\ remaining' = IF Fault = "Ordinal" THEN remaining-Cardinality(Accepted)
                    ELSE remaining-Cardinality(rows' \ prior)
    /\ wakes' = wakes + (IF remaining'=0 /\ remaining>0
                          THEN IF Fault = "PerArm" THEN Cardinality(Accepted) ELSE 1 ELSE 0)
    /\ UNCHANGED <<input,visible>>
Reset == rows' = prior /\ remaining' = 2-Cardinality(prior) /\ wakes' = Snapshot(prior,2)[3]
Resolve ==
    /\ phase = "open"
    /\ \/ /\ phase' = "rolled"
          /\ IF Fault = "Rollback" THEN UNCHANGED image ELSE Reset
       \/ /\ phase' = "pending" /\ UNCHANGED image
    /\ UNCHANGED <<input,visible>>
Confirm ==
    /\ phase = "pending"
    /\ \/ /\ phase' = "done" /\ UNCHANGED image /\ visible' = rows
       \/ /\ phase' = "lost" /\ Reset
          /\ visible' = IF Fault = "LocalAck" THEN rows ELSE prior
    /\ UNCHANGED input
Next == Apply \/ Resolve \/ Confirm \/ (phase \in {"done","rolled","lost"} /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars
Serial ==
    /\ image = Snapshot(IF phase \in {"open","pending","done"} THEN Expected ELSE prior,2)
    /\ visible = IF phase = "done" THEN Expected ELSE prior
NoMixed == ~(phase="done" /\ xs= <<2,1,1>> /\ prior={} /\ locked={1} /\ rows={1})
============================================================================
