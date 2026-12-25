---------------------------- MODULE Pair ----------------------------
EXTENDS Naturals, Sequences, FiniteSets
CONSTANT Fault
VARIABLES db, dependency
vars == <<db, dependency>>
Sites == {"control", "data"}
Empty == [term |-> 0, live |-> {0}, wal |-> <<>>, peer |-> <<>>, cert |-> <<>>, sent |-> <<>>]
Init == db = [a \in Sites |-> Empty] /\ dependency = <<>>
PrefixOf(x,y) == Len(x) <= Len(y) /\ SubSeq(y,1,Len(x)) = x
\* The next peer has identity term+1. Each WAL atom includes the timeline.
Write(s,sync) ==
    LET w == Append(s.wal, s.term) IN
    [s EXCEPT !.wal = w,
              !.peer = IF sync /\ Fault # "Async" THEN w ELSE @,
              !.cert = IF sync THEN w ELSE @]
One(a) ==
    LET s == db[a] IN
    \/ /\ s.live # {} /\ Len(s.wal) < 2
       /\ \E sync \in BOOLEAN : db' = [db EXCEPT ![a] = Write(s,sync)]
       /\ UNCHANGED dependency
    \/ /\ db' = [db EXCEPT ![a].peer = s.wal]
       /\ UNCHANGED dependency
    \/ /\ s.live # {}
       /\ db' = [db EXCEPT ![a].sent = IF Fault = "Warning" THEN s.wal ELSE s.cert]
       /\ UNCHANGED dependency
    \/ /\ s.live # {}
       /\ db' = [db EXCEPT ![a].live = @ \ {s.term}]
       /\ UNCHANGED dependency
    \/ /\ s.term < 2 /\ (s.live = {} \/ Fault = "Timeout")
       /\ LET w == IF Fault = "Restore" THEN <<>> ELSE s.peer IN
            db' = [db EXCEPT ![a].wal = w, ![a].peer = w,
                         ![a].term = @+1, ![a].live = @ \cup {s.term+1}]
       /\ UNCHANGED dependency
\* Data acts on a directory decision. Only a released prefix may cross.
Install ==
    /\ db["data"].live # {} /\ Len(db["data"].wal) < 2
    /\ db' = [db EXCEPT !["data"] = Write(@, TRUE)]
    /\ dependency' = IF Fault = "LocalRoute" THEN db["control"].wal ELSE db["control"].sent
Next == Install \/ \E a \in Sites : One(a)
Spec == Init /\ [][Next]_vars
Single == \A a \in Sites : db[a].live \subseteq {db[a].term}
Durable == \A a \in Sites : LET s == db[a] IN
    PrefixOf(s.sent,s.cert) /\ PrefixOf(s.cert,s.peer) /\ PrefixOf(s.peer,s.wal)
Causal == PrefixOf(dependency, db["control"].cert)
NoFork == ~(\A a \in Sites : db[a].term = 2 /\ db[a].wal = <<0,2>> /\ db[a].sent = <<0>>)
NoOverlap == ~(\A a \in Sites : Len(db[a].wal) > Len(db[a].peer) /\ Len(db[a].sent) = 1)
=====================================================================
