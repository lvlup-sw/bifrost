---------------------------- MODULE Audit ----------------------------
EXTENDS Records, Layout
VARIABLE pos
Init == pos=0
Next == pos'=IF pos=17 THEN pos ELSE pos+1
Spec == Init /\ [][Next]_pos
Ids(xs) == {xs[j] : j \in DOMAIN xs}
Membership == pos>0 =>
    /\ Len(Cuts)=2 /\ Len(Ballots)=3
    /\ \A i \in 1..2 : LET signers == Ids(Cuts[i]) IN
        /\ Cardinality(signers)=Len(Cuts[i])
        /\ Cardinality(signers \cap {1,2,3})>=2
        /\ Cardinality(signers \cap {2,3,4})>=2
    /\ {Ballots[j][1] : j \in DOMAIN Ballots}={2,3,4}
    /\ Cardinality({j \in DOMAIN Ballots : Ballots[j][2]=4})>=2
Verified ==
    /\ Len(Images)=17 /\ Len(Commands)=17 /\ Len(Facts)=17
    /\ IF pos=0 THEN TRUE ELSE
         LET c == Commands[pos] IN
         /\ Images[pos]=Image(pos,c[1],c[2],c[3],c[4])
         /\ Ids(Facts[pos])=Inferred(pos)
         /\ Len(Facts[pos])=Cardinality(Descriptors[pos])
======================================================================
