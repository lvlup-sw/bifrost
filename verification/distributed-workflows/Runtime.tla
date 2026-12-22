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

Epochs ==
    /\ Frames[4][1] = <<1,2,2,1>>
    /\ Frames[4][2] = [i \in 1..40 |-> IF i<=20 THEN 1 ELSE 2]

\* The first delivery owns the only quota unit. Repeated result keys
\* contribute no additional receipt, including a retry with changed bytes.
Dedup ==
    /\ Frames[5] = << <<1,0,0,0>>, <<0,1,1,1>>, <<0,1,1,1>> >>
    /\ Frames[6] = [i \in 1..4 |->
        LET nResults == Cardinality(Scalar(<<1,1,2,2>>, {1,2}, {}, i))
        IN <<nResults,nResults>>]

Handoffs(rows,held) ==
    /\ Len(rows)=5 /\ rows[1] = <<10-held,0,0>> /\ rows[2] = <<10-held,held,0>>
    /\ rows[3] = (IF held=0 THEN <<8,2,0>> ELSE <<7,2,1>>)
    /\ rows[4] = <<7,2,1>> /\ rows[5] = rows[4]
    /\ \A i \in 2..5 : rows[i][1]+rows[i][2]+rows[i][3]=10

\* Each pair of frames shows a full grant followed by its settlement.
Resize(rows,rev,limit,nextLimit) ==
    /\ rows[1] = <<rev,limit,0,3>>
    /\ rows[Len(rows)-1] = <<rev,limit,0,0>>
    /\ rows[Len(rows)] = <<rev+1,nextLimit,0,0>>
    /\ \A i \in 1..((Len(rows)-2) \div 2) :
        LET pending == rows[2*i-1][4]
            k == IF pending<limit THEN pending ELSE limit
        IN /\ k>0 /\ rows[2*i] = <<rev,limit,k,pending-k>>
           /\ rows[2*i+1] = <<rev,limit,0,pending-k>>

Reclaim(rows) ==
    LET expired == <<0,1>>
    IN /\ Len(rows)=3 /\ rows[3] = <<0,1>>
       /\ \A i \in 1..2 :
            LET done == Scalar(expired,{0,1},{},i)
            IN rows[i] = <<expired[i],3-Cardinality(done)>>

\* Map the shared hard depth, quiet and elapsed cutoffs to Adaptive.Due.
\* No urgent arrivals or adaptive target changes occur in these samples.
Pace(d,t,q) == INSTANCE Adaptive WITH
    n <- d, r <- 0, age <- (IF t>=1000 THEN 2 ELSE 0), quiet <- (q>=50), target <- 128,
    x <- 0, y <- 0, revision <- 0, prior <- 0, base <- 0, received <- FALSE, epoch <- 0
Pacing ==
    LET rows == Frames[12]
    IN /\ Len(rows)=7 /\ rows[7] = <<0,1,4,127,128,128>>
       /\ \A i \in 1..6 : LET f == rows[i]
                          IN f[4]=(IF Pace(f[1],f[2],f[3])!Due THEN 1 ELSE 0)

Min2(a, b) == IF a <= b THEN a ELSE b
Max2(a, b) == IF a >= b THEN a ELSE b

AdaptiveR14Wait(d, e, q, oa, ra) ==
    /\ d < Min2(128, Max2(4, 2 * 8))
    /\ e < 1000
    /\ q < 50
    /\ oa < 600
    /\ ra < 200

AdaptiveR14 ==
    LET rows == Frames[13]
    IN /\ Len(rows) = 16
       /\ rows[16] = <<4, 6, 8, 64, 128, 2>>
       /\ \A i \in 1..15 : LET f == rows[i]
                           IN f[6] = (IF AdaptiveR14Wait(f[1], f[2], f[3], f[4], f[5]) THEN 0 ELSE 1)

RecoveryFloorR14 ==
    LET rows == Frames[14]
    IN /\ Len(rows) = 4
       /\ \A i \in 1..4 :
            LET f == rows[i]
                cap == f[1]
                fl == f[2]
                n == f[3]
                r == f[4]
                expOrd == Min2(n, cap - Min2(fl, r))
                expRec == Min2(r, cap - expOrd)
            IN /\ fl > 0 /\ fl < cap
               /\ f[5] = expOrd /\ f[6] = expRec /\ f[7] = 1

EscrowR14 ==
    LET rows == Frames[15]
    IN /\ Len(rows) = 8
       /\ rows[1][1] = 6 /\ rows[3][4] = 1 /\ rows[6][1] = 4 /\ rows[7][1] = 5
       /\ \A i \in 1..8 :
            LET f == rows[i]
            IN f[2] + f[3] + f[4] = f[1] /\ f[5] = 0 /\ f[6] = 0 /\ f[7] = 0

CrossDomainR14 ==
    Frames[16] = << <<0,0,0,1>>, <<1,0,1,1>>, <<1,1,1,1>>, <<1,1,1,0>> >>

BucketMoveR14 ==
    LET rows == Frames[17]
    IN /\ rows = << <<1,0,1,0,2,2>>, <<1,2,0,0,2,2>>, <<1,3,0,0,2,2>>, <<2,4,0,0,2,2>>, <<2,0,0,1,3,0>> >>
       /\ \A i \in 1..5 : rows[i][3] + rows[i][4] <= 1

\* Restore eligibility of class 1 between productive selections.
BeginRuntime == Init /\ turn=1
ReplayRuntime ==
    IF turn>9 THEN UNCHANGED <<vars,turn>>
    ELSE IF ~small THEN Arrive /\ UNCHANGED turn
    ELSE Serve /\ turn'=turn+1
\* Compare after Arrive, when all classes are ready and before the next Serve.
Correspondence == small =>
    /\ Len(Frames)=17 /\ Epochs /\ Dedup
    /\ Handoffs(Frames[7],0) /\ Handoffs(Frames[8],2)
    /\ Len(Frames[9])=14 /\ Resize(SubSeq(Frames[9],1,6),1,2,1)
    /\ Resize(SubSeq(Frames[9],7,14),2,1,3)
    /\ Reclaim(Frames[10]) /\ Frames[11]=Frames[10]
    /\ Pacing
    /\ AdaptiveR14 /\ RecoveryFloorR14 /\ EscrowR14 /\ CrossDomainR14 /\ BucketMoveR14
    /\ Leases /\ Len(Frames[2])=5 /\ \A i \in 1..5 : Barrier(i)
    /\ Len(Frames[3])=9
    /\ IF turn<=9 THEN Frames[3][turn] = <<Pick,1,0>> ELSE TRUE
============================================================================
