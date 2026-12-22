------------------------------- MODULE Gate -------------------------------
EXTENDS Naturals
CONSTANT Fault
VARIABLES epoch, opened, high, clients, receipts, copy
vars == <<epoch, opened, high, clients, receipts, copy>>
Ids == 1..2
Init ==
    /\ epoch=0 /\ high=0 /\ opened=TRUE
    /\ clients=[i \in Ids |-> [phase |-> "idle", ticket |-> 0]]
    /\ receipts={} /\ copy={}
Start(i) ==
    /\ opened /\ clients[i].phase="idle"
    /\ clients'=[clients EXCEPT ![i]=[phase |-> "queued", ticket |-> epoch]]
    /\ UNCHANGED <<epoch,opened,high,receipts,copy>>
Lock(i) ==
    /\ clients[i].phase="queued" /\ opened
    /\ (clients[i].ticket=epoch \/ Fault="OldSnapshot")
    /\ clients'=[clients EXCEPT ![i].phase="held"]
    /\ UNCHANGED <<epoch,opened,high,receipts,copy>>
Finish(i,commit) ==
    /\ clients[i].phase="held"
    /\ clients'=[clients EXCEPT ![i].phase=IF commit THEN "done" ELSE "abort"]
    /\ receipts'=IF commit \/ Fault="Savepoint" THEN receipts \cup {i} ELSE receipts
    /\ UNCHANGED <<epoch,opened,high,copy>>
Close ==
    /\ opened /\ high<2
    /\ Fault="EarlyUnlock" \/ (\A i \in Ids : clients[i].phase # "held")
    /\ opened'=FALSE /\ copy'=IF Fault="Omit" THEN {} ELSE receipts
    /\ UNCHANGED <<epoch,high,clients,receipts>>
Open ==
    /\ ~opened /\ opened'=TRUE /\ high'=high+1
    /\ epoch'=IF Fault="OldEnable" THEN 0 ELSE high'
    /\ UNCHANGED <<clients,receipts,copy>>
Next == Close \/ Open \/ (\E i \in Ids : Start(i) \/ Lock(i) \/ (\E b \in BOOLEAN : Finish(i,b)))
        \/ UNCHANGED vars
Spec == Init /\ [][Next]_vars
Install ==
    /\ high=epoch /\ (~opened => copy=receipts)
    /\ receipts={i \in Ids : clients[i].phase="done"}
    /\ \A i \in Ids : clients[i].phase="held" => opened /\ clients[i].ticket=epoch
NoABA == ~(epoch=2 /\ clients[1].phase="queued" /\ clients[1].ticket=0 /\ 2 \in receipts)
===========================================================================
