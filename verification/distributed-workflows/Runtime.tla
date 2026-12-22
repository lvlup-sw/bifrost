---------------------------- MODULE Runtime ----------------------------
EXTENDS Contract, Continuity, Captured
VARIABLE turn

\* Only one intent. Names 1 and 2 denote the first and replacement lease.
\* The five calls are expired, replaced, rolled back, committed and retried.
Lease == Frames[1]
Owners == <<1,1,2,2,2,0,0>>
Live == <<0,0,1,1,1,0,0>>
Call(i,nonce,commit) ==
    LET eligible == IF nonce=Owners[i] /\ Live[i]=1 THEN {1} ELSE {}
        prior == IF Lease[i][3]=1 THEN {1} ELSE {}
        after == IF commit THEN Scalar(<<1>>,eligible,prior,1) ELSE prior
    IN Lease[i+1][3]=Cardinality(after)
Leases ==
    /\ Len(Lease)=7 /\ Lease[1][3]=0 /\ Lease[3][3]=Lease[2][3]
    /\ Call(1,1,TRUE) /\ Call(3,1,TRUE) /\ Call(4,2,FALSE)
    /\ Call(5,2,TRUE) /\ Call(6,2,TRUE)
    /\ \A i \in 1..7 : LET rev == Lease[i][3] IN
          Lease[i] = <<Owners[i],Live[i],rev,rev,1-rev>>

Arms == <<2,0,3,1>>
Barrier(i) ==
    LET ids == Scalar(Arms,0..3,{},i-1)
        snap == Snapshot(ids,4)
        row == Frames[2][i]
        tail == SubSeq(row,3,Len(row))
    IN /\ row[1]=snap[2] /\ row[2]=snap[3]
       /\ Len(tail)=Cardinality(ids) /\ {tail[k] : k \in DOMAIN tail}=snap[1]

\* Restore eligibility of class 1 between productive selections.
BeginRuntime == Init /\ turn=1
ReplayRuntime ==
    IF turn>9 THEN UNCHANGED <<vars,turn>>
    ELSE IF ~small THEN Arrive /\ UNCHANGED turn
    ELSE Serve /\ turn'=turn+1
\* Compare after Arrive, when all classes are ready and before the next Serve.
Correspondence == small =>
    /\ Leases /\ Len(Frames[2])=5 /\ \A i \in 1..5 : Barrier(i)
    /\ Len(Frames[3])=9
    /\ IF turn<=9 THEN Frames[3][turn] = <<Pick,1,0>> ELSE TRUE
============================================================================
