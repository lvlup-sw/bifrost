-------------------------- MODULE Locality --------------------------
EXTENDS Naturals, Sequences
CONSTANT Fault
VARIABLES child, neg, recovery, rank, manifest, schema, edges, claimed, ok, phase
args == <<child,neg,recovery,rank,manifest,schema,edges,claimed>>
vars == <<args,ok,phase>>
\* Root and successor, plus an implicit cancellation edge back to root.
\* Canonical aliases 0 and 1 resolve to domain A. 2 is B, 3 is unknown.
Local(x) == x \in {0,1}
Init ==
    /\ child \in 0..3 /\ neg \in 0..3 /\ recovery \in 0..3
    /\ rank \in 1..3 /\ manifest \in BOOLEAN /\ schema \in 4..5
    /\ edges \in {<<1,2,1>>, <<1,2>>, <<1,3,1>>}
    /\ claimed \in 0..3 /\ ok=FALSE /\ phase=0
Resolve(k) == IF k=3 THEN "unknown" ELSE IF k=2 THEN "B" ELSE "A"
Check ==
    /\ phase=0 /\ phase'=1 /\ UNCHANGED args
    /\ ok' = (/\ (manifest \/ Fault = "Forge") /\ schema=5
              /\ (edges= <<1,2,1>> \/ Fault="CutEdge")
              /\ (rank < 2 \/ Fault="Cycle")
              /\ Resolve(IF Fault="Trust" THEN claimed ELSE child)="A"
              /\ (Resolve(neg)="A" \/ Fault="Unique")
              /\ (Resolve(recovery)="A" \/ Fault="SkipCancel"))
Next == Check \/ (phase=1 /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars
Certified == phase=1 =>
    (ok <=> (manifest /\ schema=5 /\ edges= <<1,2,1>> /\ rank=1 /\
             Local(child) /\ Local(neg) /\ Local(recovery)))
=====================================================================
