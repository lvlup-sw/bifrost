------------------------------ MODULE Unified ------------------------------
EXTENDS Integers, FiniteSets
CONSTANTS Fault, Moves, Failures, Cuts
\* One logical invocation, with independently movable origin O and target T.
\* Two shards of a bucket image: cursor and durable protocol evidence.
O == 0
T == 1
Cells == {0,1}
Buckets == {O,T}
Units == 1..3
Issued(v) == CASE v = 0 -> {1,2} [] v = 1 -> {1} [] OTHER -> {1,3}
Src(u) == IF u = 1 THEN 1 ELSE 0
Dst(u) == 1-Src(u)
Charged == {"granted","running","unknown"}
Terminal == {"done","cancelled"}
Row(p,e) == [pos |-> p, evidence |-> e, version |-> -1]
Blank == Row("absent","none")

VARIABLES home, mode, disk, cut, budget, catalog, debit, credit, owners,
          held, lease, pin, starts, wakes, applied, ha, term, tail, track
layout == <<home, mode>>
control == <<cut, budget, catalog>>
ledger == <<debit, credit, owners>>
work == <<held, lease, pin, starts, wakes, applied>>
server == <<ha, term, tail>>
state == <<layout, disk, control, ledger, work, server>>
vars == <<state, track>>
At(b) == disk[b][home[b]]
Shadow(b) == disk[b][1-home[b]]
Origin == At(O).pos
Target == At(T).pos
Up(c) == c = 0 \/ ha = "up"
Open(b) == Up(home[b]) /\ mode[b] = "open"
Moving == {b \in Buckets : mode[b] # "open"}
Transit == debit \ credit
\* In this bound each unit can be sent once. A certificate names (unit,
\* source, destination, issuance). No new unit reuses a retired number.
Init ==
    /\ home = [b \in Buckets |-> b] /\ mode = [b \in Buckets |-> "open"]
    /\ disk = [b \in Buckets |-> [c \in Cells |->
            IF c = b THEN Row("new","none") ELSE Blank]]
    /\ cut = "idle" /\ budget = 0 /\ catalog = 0
    /\ debit = {} /\ credit = {}
    /\ owners = [u \in Units |-> IF u \in Issued(0) THEN {Src(u)} ELSE {}]
    /\ held = 0 /\ lease = -1 /\ pin = -1
    /\ starts = 0 /\ wakes = 0 /\ applied = 0
    /\ ha = "up" /\ term = 0 /\ tail = 0 /\ track = 0

Write(b,r) == disk' = [disk EXCEPT ![b][home[b]] =
                [r EXCEPT !.version = IF r.pos = "queued" THEN catalog ELSE At(b).version]]
\* Relay retries can use already emitted request/cancel/reply packets.
\* Loss and identical duplicates stutter. A late request cannot undo a tombstone.
Issue ==
    /\ Open(O) /\ Origin = "new" /\ cut = "idle"
    /\ Write(O,Row("waiting","request"))
    /\ UNCHANGED <<layout, control, ledger, work, server>>
Cancel ==
    /\ Open(O) /\ Origin = "waiting"
    /\ Write(O,Row("cancelling","cancel"))
    /\ UNCHANGED <<layout, control, ledger, work, server>>
Accept ==
    /\ Open(T) /\ Origin \in {"waiting","cancelling"} /\ cut = "idle"
    /\ Target = "new" /\ At(T).evidence = "none"
    /\ Write(T,Row("queued","inbox")) /\ starts' = starts+1 /\ pin' = catalog
    /\ UNCHANGED <<layout,control,ledger,held,lease,wakes,applied,server>>
Preempt ==
    /\ Open(T) /\ Origin = "cancelling" /\ Target \in {"new","queued"} /\ tail = 0
    /\ Write(T,Row("cancelled","tombstone+reply"))
    /\ UNCHANGED <<layout,control,ledger,work,server>>
Return ==
    /\ Open(O) /\ Target \in Terminal /\ At(T).evidence \in {"reply","tombstone+reply"}
    /\ Origin \in {"waiting","cancelling"}
    /\ Write(O,Row("awake","result")) /\ wakes' = wakes+1
    /\ UNCHANGED <<layout,control,ledger,held,lease,pin,starts,applied,server>>
Consume ==
    /\ Open(O) /\ Origin = "awake" /\ At(O).evidence = "result"
    /\ Write(O,Row("applied","receipt")) /\ applied' = applied+1
    /\ UNCHANGED <<layout,control,ledger,held,lease,pin,starts,wakes,server>>

\* A stable home plus phase encodes the gate. Once sealed no writer
\* may modify that image. A verified destination is still dormant.
Seal(b) ==
    /\ Open(b) /\ b \in Moves /\ home[b] = b /\ cut = "idle"
    /\ (b # T \/ (held = 0 /\ tail = 0))
    /\ mode' = [mode EXCEPT ![b] = "sealed"]
    /\ UNCHANGED <<home,disk,control,ledger,work,server>>
CopyPart(b) ==
    /\ mode[b] = "sealed" /\ ha = "up"
    /\ disk' = [disk EXCEPT ![b][1-home[b]].pos = At(b).pos]
    /\ mode' = [mode EXCEPT ![b] = "partial"]
    /\ UNCHANGED <<home,control,ledger,work,server>>
CopyEvidence(b) ==
    /\ mode[b] = "partial" /\ ha = "up"
    /\ disk' = [disk EXCEPT ![b][1-home[b]].evidence = At(b).evidence,
                             ![b][1-home[b]].version = At(b).version]
    /\ mode' = [mode EXCEPT ![b] = "copied"]
    /\ UNCHANGED <<home,control,ledger,work,server>>
Decide(b) ==
    /\ ha = "up"
    /\ ((mode[b] = "copied" /\ Shadow(b) = At(b)) \/
        (Fault = "PartialImage" /\ mode[b] = "partial"))
    /\ home' = [home EXCEPT ![b] = 1-@]
    /\ mode' = [mode EXCEPT ![b] = "decided"]
    /\ UNCHANGED <<disk,control,ledger,work,server>>
Enable(b) ==
    /\ mode[b] = "decided" /\ Up(home[b])
    /\ mode' = [mode EXCEPT ![b] = "open"]
    \* Old rows compact to a tombstone. The old home cannot open again.
    /\ disk' = IF Fault = "LosePin" /\ b = T THEN
          [disk EXCEPT ![b][1-home[b]] = Blank, ![b][home[b]].version = -1]
          ELSE [disk EXCEPT ![b][1-home[b]] = Blank]
    /\ UNCHANGED <<home,control,ledger,work,server>>

\* A move redirects workflow traffic, never a transfer already debited.
Send(u) ==
    /\ cut = "idle" /\ u \in Issued(budget) \ debit /\ Up(Src(u))
    /\ Target = "queued" /\ held # u /\ tail # u /\ Dst(u) = home[T]
    /\ owners[u] = {Src(u)}
    /\ debit' = debit \cup {u} /\ owners' = [owners EXCEPT ![u] = {}]
    /\ UNCHANGED <<layout,disk,control,credit,work,server>>
Receive(u) ==
    /\ (u \in Transit \/ (Fault = "OldCredit" /\ u \in credit \ Issued(budget)))
    /\ Up(Dst(u)) /\ (cut # "resize" \/ Fault # "FreezeCredit")
    /\ credit' = credit \cup {u}
    /\ owners' = [owners EXCEPT ![u] =
        IF Fault = "Redirect" THEN {home[T]} ELSE {Dst(u)}]
    /\ UNCHANGED <<layout,disk,control,debit,work,server>>

\* A staged grant reserves capacity but no handler may observe it.
Stage(u) ==
    /\ cut = "idle" /\ Open(T) /\ Target = "queued" /\ tail = 0
    /\ u \in Issued(budget) /\ home[T] \in owners[u]
    /\ tail' = u
    /\ UNCHANGED <<layout,disk,control,ledger,work,ha,term>>
Grant ==
    /\ Open(T) /\ tail # 0
    /\ Write(T,Row("granted","inbox"))
    /\ held' = tail /\ tail' = 0 /\ lease' = home[T]
    /\ UNCHANGED <<layout,control,ledger,pin,starts,wakes,applied,ha,term>>
Dispatch ==
    /\ Open(T) /\ Target = "granted"
    /\ Write(T,Row("running","inbox"))
    /\ UNCHANGED <<layout,control,ledger,work,server>>
Settle ==
    /\ Open(T) /\ Target \in {"running","unknown"}
    \* For unknown this action requires positive provider evidence.
    /\ Write(T,Row("done","reply")) /\ held' = 0 /\ lease' = -1
    /\ UNCHANGED <<layout,control,ledger,pin,starts,wakes,applied,server>>

\* Quiescence is the joint projection of the per-cell barriers in Fleet.
Begin(k) ==
    /\ cut = "idle" /\ Moving = {} /\ k \in Cuts
    /\ IF k = "resize" THEN budget < 2 ELSE catalog = 0
    /\ cut' = k
    /\ UNCHANGED <<layout,disk,budget,catalog,ledger,work,server>>
Resize ==
    /\ cut = "resize" /\ tail = 0 /\ ha = "up"
    /\ (Transit = {} \/ (Fault = "Undrained" /\ Transit \subseteq Issued(budget+1)))
    /\ (held = 0 \/ held \in Issued(budget+1) \/ Fault = "RetireHeld")
    /\ budget' = budget+1 /\ cut' = "idle"
    /\ owners' = [u \in Units |-> IF u \notin Issued(budget') THEN {}
                ELSE IF u \notin Issued(budget) THEN {Src(u)} ELSE owners[u]]
    /\ UNCHANGED <<layout,disk,catalog,debit,credit,work,server>>
Activate ==
    /\ cut = "activate" /\ tail = 0 /\ ha = "up"
    /\ catalog' = 1 /\ cut' = "idle"
    /\ pin' = IF Fault = "ChangePin" /\ starts = 1 THEN 1 ELSE pin
    /\ disk' = [disk EXCEPT ![T][home[T]].version = pin']
    /\ UNCHANGED <<layout,budget,ledger,held,lease,starts,wakes,applied,server>>

\* Cell 1 can lose its unconfirmed tail. Durable partial copies, seals,
\* inbound decisions and send/credit receipts survive on the standby.
Crash ==
    /\ ha = "up" /\ term < Failures /\ ha' = "down"
    /\ disk' = IF home[T] = 1 /\ Target = "running"
               THEN [disk EXCEPT ![T][1].pos = "unknown"] ELSE disk
    /\ UNCHANGED <<layout,control,ledger,work,term,tail>>
Fence ==
    /\ ha = "down" /\ ha' = "fenced"
    /\ UNCHANGED <<layout,disk,control,ledger,work,term,tail>>
Promote(keep) ==
    /\ (ha = "fenced" \/ (Fault = "NoFence" /\ ha = "down"))
    /\ ha' = "up" /\ term' = term+1
    /\ tail' = IF home[T] = 1 /\ ~keep THEN 0 ELSE tail
    /\ held' = IF Fault = "RefundUnknown" /\ Target = "unknown" THEN 0 ELSE held
    /\ owners' = IF Fault = "RestoreDebit" /\ 1 \in Transit
                  THEN [owners EXCEPT ![1] = {1}] ELSE owners
    /\ disk' = IF Fault = "RestoreInbox" /\ home[T] = 1 /\ Target = "queued" /\ tail = 0
               THEN [disk EXCEPT ![T][1].pos = "new"] ELSE disk
    /\ UNCHANGED <<layout,control,debit,credit,lease,pin,starts,wakes,applied>>

FinishMove(b) == CopyPart(b) \/ CopyEvidence(b) \/ Decide(b) \/ Enable(b)
Advance == Issue \/ Accept \/ Return \/ Consume \/ Grant \/ Dispatch \/ Settle
           \/ (\E u \in Units : Stage(u) \/ Send(u))
Recover == Fence \/ Promote(TRUE) \/ Promote(FALSE)
Drain == \E u \in Units : Receive(u)
Actions == Advance \/ Cancel \/ Preempt \/ Recover \/ Crash \/ Drain
           \/ Begin("activate") \/ Begin("resize") \/ Activate \/ Resize
           \/ (\E b \in Buckets : Seal(b) \/ FinishMove(b))
\* Observer only. Witness one history with a debit, a target move, a
\* frozen resize, failure, recovery, credit, retirement and consumption.
Watch ==
    track' = IF Fault # "Journey" THEN 0 ELSE
             CASE track = 0 /\ 2 \in Transit /\ mode[T] = "partial" /\ Target = "queued" -> 1
             [] track = 1 /\ home[T] = 0 /\ cut = "resize" /\ 2 \in Transit /\ debit = {2}
                /\ ha = "up" /\ ha' = "down" -> 2
             [] track = 2 /\ term = 1 /\ 2 \in credit /\ budget = 1 -> 3
             [] track = 3 /\ Target = "done" /\ applied' = 1 -> 4
             [] OTHER -> track
Next == (Actions /\ Watch) \/ UNCHANGED vars
Spec == Init /\ [][Next]_vars

CopyIntegrity ==
    /\ At(T).version = pin
    /\ \A b \in Buckets : mode[b] \in {"copied","decided"} => Shadow(b) = At(b)
    /\ (cut # "idle" => Moving = {})
    /\ (Origin = "waiting" => At(O).evidence = "request")
    /\ (Origin = "cancelling" => At(O).evidence = "cancel")
    /\ (Origin = "awake" => At(O).evidence = "result")
    /\ (Origin = "applied" => At(O).evidence = "receipt")
    /\ (Target \in Charged \cup {"queued"} => At(T).evidence = "inbox")
    /\ (Target = "done" => At(T).evidence = "reply")
    /\ (Target = "cancelled" => At(T).evidence = "tombstone+reply")
Conservation ==
    /\ credit \subseteq debit /\ Transit \subseteq Issued(budget)
    /\ \A u \in Units : owners[u] =
         IF u \notin Issued(budget) \/ u \in Transit THEN {}
         ELSE IF u \in credit THEN {Dst(u)} ELSE {Src(u)}
Coupling ==
    /\ (Target \in Charged <=> held # 0) /\ (held # 0 => lease = home[T])
    /\ (tail # 0 => Target = "queued" /\ held = 0)
    /\ \A u \in {held,tail} \ {0} : u \in Issued(budget) /\
          owners[u] = {home[T]} /\ mode[T] = "open"
ExactlyOnce ==
    /\ starts \in 0..1 /\ wakes \in 0..1 /\ applied \in 0..wakes
    /\ (starts = 1 <=> pin \in 0..catalog)
    /\ (Target = "new" => starts = 0)
    /\ (Target \notin {"new","cancelled"} => starts = 1)
    /\ (wakes = 1 <=> Origin \in {"awake","applied"})
    /\ (wakes = 1 => Target \in Terminal)
    /\ (applied = 1 <=> Origin = "applied")
NoRepin == [][starts = 0 /\ starts' = 1 /\ pin' = catalog]_pin
DrainBeforeCut == [][Transit = {}]_budget
FencedPromotion == [][ha = "fenced"]_term
\* A directory switch must stutter at the logical invocation boundary.
TransparentMove == [][\A b \in Buckets : At(b)' = At(b)]_home
NoJourney == track # 4
NoConcurrentCopy == ~(mode[O] = "partial" /\ mode[T] = "partial" /\ Target = "done")
NoUncertainCut == ~(cut = "resize" /\ Target = "unknown" /\ held = 2)
Fair == Spec /\ WF_vars(Recover /\ Watch) /\ WF_vars(Drain /\ Watch)
        /\ WF_vars(Advance /\ Watch) /\ WF_vars((Resize \/ Activate) /\ Watch)
        /\ (\A b \in Buckets : WF_vars(FinishMove(b) /\ Watch))
Progress ==
    /\ (Origin # "new" ~> applied = 1)
    /\ (cut # "idle" ~> cut = "idle")
    /\ (ha # "up" ~> ha = "up")
    /\ (\A u \in Units : u \in Transit ~> u \notin Transit)
    /\ (\A b \in Buckets : mode[b] # "open" ~> mode[b] = "open")
=============================================================================
