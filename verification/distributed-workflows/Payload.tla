---------------------------- MODULE Payload ----------------------------
EXTENDS Records, Layout
CONSTANT Fault
VARIABLES op, body, state, saved, desc, phase
vars == <<op,body,state,saved,desc,phase>>
H == [j \in 1..26 |-> 100*op+j]
Result == Append(body,255)
Init ==
    /\ op \in 1..17 /\ body \in {<<>>, <<0,128,255>>, <<255,0,0,1>>}
    /\ state \in {<<>>, <<8,1,2>>} /\ saved = <<>> /\ desc={} /\ phase=0
Value(j) == IF j=0 THEN 0 ELSE H[j]
Record(t) ==
    LET f == LayoutRows[t] IN
    <<t,Value(f[2]),Value(f[3]),Value(f[4])+f[5]>> \o
        (CASE f[6]=1 -> body [] f[6]=2 -> Result [] OTHER -> <<>>)
Write ==
    LET h == IF Fault="Pin" THEN [H EXCEPT ![11]=0] ELSE H
        tags == IF Fault="Missing" THEN Tail(Tags[op]) ELSE Tags[op]
        rows == [j \in DOMAIN tags |-> Record(tags[j])]
        post == IF Fault="AdvanceLate" /\ op=16 THEN [Post(op,H) EXCEPT ![2]=@+1] ELSE Post(op,H)
    IN /\ phase=0 /\ phase'=1
       /\ desc'=Descriptors[op] \ (CASE Fault="Negative" -> {2} [] Fault="Budget" -> {8}
                                   [] Fault="Signal" -> {12} [] OTHER -> {})
       /\ saved'= <<h,body,IF Fault="Truncate" THEN <<>> ELSE state,Result,post>> \o
                   (IF Fault="WrongBytes" THEN [rows EXCEPT ![1]=Append(@,0)] ELSE rows)
       /\ UNCHANGED <<op,body,state>>
Next == Write \/ (phase=1 /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars
Complete == phase=1 => desc=Inferred(op)
Exact == phase=1 => saved=Image(op,H,body,state,Result)
=========================================================================
