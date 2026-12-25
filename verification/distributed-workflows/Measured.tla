------------------------------ MODULE Measured ------------------------------
EXTENDS Contract, Samples
VARIABLES pos, saved, logs
vars == <<pos,saved,logs>>
AsSet(xs) == {xs[i] : i \in DOMAIN xs}
Init ==
    /\ pos=0 /\ saved={}
    /\ logs = [a \in 0..1 |-> << <<>>, <<>>, <<>> >>]
Arms(i) ==
    LET f == Frames[i]
        next == Scalar(f[1],AsSet(f[2]),saved,Len(f[1]))
    IN /\ saved' = IF f[3]=1 THEN next ELSE saved
       /\ UNCHANGED logs
HA(i) ==
    LET f == Events[i]
        a == f[1]
        e == f[2]
        old == logs[a]
        w == Append(IF e=5 THEN old[2] ELSE old[1],e)
        v == IF e \in {2,4} THEN <<w,old[2],old[3]>> ELSE <<w,w,w>>
    IN /\ logs' = [logs EXCEPT ![a] = v]
       /\ UNCHANGED saved
Next ==
    \/ /\ pos<14 /\ pos'=pos+1
       /\ IF pos<4 THEN Arms(pos+1) ELSE HA(pos-3)
    \/ /\ pos=14 /\ UNCHANGED vars
Spec == Init /\ [][Next]_vars
MeasuredRows ==
    /\ Len(Rows)=17 /\ Len(Frames)=4 /\ Len(Events)=10
    /\ \A i \in DOMAIN Matrix : Rows[i]= <<i>> \o Matrix[i]
    /\ IF pos=0 THEN TRUE
       ELSE IF pos<=4 THEN LET f == Frames[pos] IN
               /\ Snapshot(saved,3)= <<AsSet(f[4]),f[5],f[6]>>
               /\ Len(f[4])=Cardinality(saved)
       ELSE LET f == Events[pos-4] IN
               logs[f[1]]= <<f[3],f[4],f[5]>>
    /\ pos=14 => (\A a \in 0..1 : logs[a][3]= <<1,2,3,5>>)
=============================================================================
