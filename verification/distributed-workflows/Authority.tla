--------------------------- MODULE Authority ---------------------------
EXTENDS Naturals, FiniteSets, Sequences
CONSTANT Fault
VARIABLES cfg, votes, dissent, certificate, running, attached, session, fence,
          winner, recovered, up
vars == <<cfg,votes,dissent,certificate,running,attached,session,fence,winner,recovered,up>>
Old == {1,2,3}
New == {2,3,4}
Both(S) == Cardinality(Old \cap S)>=2 /\ Cardinality(New \cap S)>=2
Init ==
    /\ cfg=0 /\ votes={} /\ dissent={} /\ certificate= <<>>
    /\ running=TRUE /\ attached=TRUE /\ session=TRUE /\ fence= <<0,0>>
    /\ winner={} /\ recovered=FALSE /\ up=TRUE
Cast(i) ==
    /\ up /\ winner={} /\ i \in (IF cfg=2 THEN New ELSE Old \cup New)
    /\ i \notin (votes \cup dissent)
    /\ \/ /\ votes'=votes \cup {i} /\ UNCHANGED dissent
       \/ /\ cfg=2 /\ dissent'=dissent \cup {i} /\ UNCHANGED votes
    /\ UNCHANGED <<cfg,certificate,running,attached,session,fence,winner,recovered,up>>
Cut ==
    /\ up /\ cfg<2
    /\ (Both(votes) \/ (Fault="OldOnly" /\ Cardinality(votes \cap Old)>=2))
    /\ cfg'=cfg+1 /\ votes'=IF Fault="Reuse" THEN votes ELSE {}
    /\ certificate'=Append(certificate,votes)
    /\ UNCHANGED <<dissent,running,attached,session,fence,winner,recovered,up>>
Crash ==
    /\ up /\ ~recovered /\ up'=FALSE
    /\ UNCHANGED <<cfg,votes,dissent,certificate,running,attached,session,fence,winner,recovered>>
Restore ==
    /\ ~up /\ up'=TRUE /\ recovered'=TRUE
    /\ cfg'=IF Fault="Rollback" THEN 0 ELSE cfg
    /\ UNCHANGED <<votes,dissent,certificate,running,attached,session,fence,winner>>
Halt ==
    /\ running /\ running'=FALSE /\ session'=IF Fault="Orphan" THEN session ELSE FALSE
    /\ UNCHANGED <<cfg,votes,dissent,certificate,attached,fence,winner,recovered,up>>
Boot ==
    /\ ~running /\ (attached \/ Fault="Reattach")
    /\ running'=TRUE /\ session'=TRUE /\ attached'=TRUE
    /\ UNCHANGED <<cfg,votes,dissent,certificate,fence,winner,recovered,up>>
Detach ==
    /\ attached /\ ~running /\ attached'=FALSE
    /\ UNCHANGED <<cfg,votes,dissent,certificate,running,session,fence,winner,recovered,up>>
Observe ==
    /\ (winner={} \/ Fault="Rewrite")
    /\ up /\ ((~attached /\ ~running) \/ (Fault="PidOnly" /\ ~running))
    /\ \E obs \in 0..3 : fence'= <<cfg+1,obs>>
    /\ UNCHANGED <<cfg,votes,dissent,certificate,running,attached,session,winner,recovered,up>>
Claim(i) ==
    /\ up /\ cfg=2 /\ (winner={} \/ Fault="Two")
    /\ (fence[1]=cfg+1 \/ (Fault="Stale" /\ fence[1]>0))
    /\ (fence[2]=0 \/ (Fault="BootId" /\ fence[2]=1)
         \/ (Fault="Timeline" /\ fence[2]=2) \/ (Fault="Lag" /\ fence[2]=3))
    /\ (Cardinality(New \cap votes)>=2 \/ Fault="Minority" \/ (Fault="Mix" /\ Cardinality(votes \cup dissent)>=2))
    /\ winner'=winner \cup {i}
    /\ UNCHANGED <<cfg,votes,dissent,certificate,running,attached,session,fence,recovered,up>>
Next == Cut \/ Crash \/ Restore \/ Halt \/ Boot \/ Detach \/ Observe
        \/ (\E i \in 1..4 : Cast(i)) \/ (\E i \in 1..2 : Claim(i)) \/ UNCHANGED vars
Spec == Init /\ [][Next]_vars
Membership == cfg=Len(certificate) /\ (\A i \in DOMAIN certificate : Both(certificate[i]))
Physical == winner # {} => ~attached /\ ~running /\ ~session /\ fence= <<cfg+1,0>>
Election == Cardinality(winner)<=1 /\ (winner # {} => Cardinality(New \cap votes)>=2)
Fresh == [][cfg' > cfg => votes'={}]_vars
NoRecovery == ~(recovered /\ winner # {} /\ cfg=2)
=========================================================================
