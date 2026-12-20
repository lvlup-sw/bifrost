--------------------------- MODULE Composition ---------------------------
EXTENDS Integers, FiniteSets

CONSTANTS Calls, Moves, Fault
Cells == {0, 1}
None == 0
ASSUME /\ Calls # {} /\ None \notin Calls /\ Moves \in Nat

\* Sender is fixed. The receiving bucket can move, including home and back.
\* The directory and local writer installations are separate durable facts.
VARIABLES home, epoch, gates, move, online,
          owners, sent, received, holder, leaseEpoch,
          issued, cancels, phase, starts, replies, wakes, applied,
          confirmed, exposed, badRoute, packets

placement == <<home, epoch, gates, move>>
budget == <<owners, sent, received>>
charge == <<holder, leaseEpoch>>
mail == <<issued, cancels, phase, starts, replies, wakes, applied>>
audit == <<confirmed, exposed, badRoute>>
vars == <<placement, online, budget, charge, mail, audit, packets>>

Init ==
    /\ home = 1 /\ epoch = 0 /\ gates = {<<1,0>>} /\ move = "open"
    /\ online = TRUE
    /\ owners = {0} /\ sent = 0 /\ received = 0
    /\ holder = None /\ leaseEpoch = -1
    /\ issued = {} /\ cancels = {} /\ replies = {}
    /\ phase = [j \in Calls |-> "new"]
    /\ starts = [j \in Calls |-> 0]
    /\ wakes = [j \in Calls |-> 0] /\ applied = [j \in Calls |-> 0]
    /\ confirmed = {} /\ exposed = {} /\ badRoute = FALSE /\ packets = {}

Open == online /\ <<home, epoch>> \in gates
Charged == {"visible", "granted", "running", "unknown"}
Terminal == {"done", "cancelled"}
\* An invocation's target state, receipt and reply are copied at the seal cut.
\* The logical record persists in place. DropReceipt models a partial copy.
Seal ==
    /\ Open /\ epoch < Moves
    /\ (holder = None \/ Fault = "SkipDrain")
    /\ gates' = IF Fault = "SkipSeal" THEN gates ELSE {}
    /\ move' = "sealed"
    /\ UNCHANGED <<home, epoch, online, budget, charge, mail, audit>>

Copy ==
    /\ online /\ move = "sealed"
    /\ move' = "copied"
    /\ phase' = [j \in Calls |-> IF Fault = "DropReceipt" /\ phase[j] = "queued"
                                THEN "new" ELSE phase[j]]
    /\ UNCHANGED <<home, epoch, gates, online, budget, charge,
                   issued, cancels, starts, replies, wakes, applied, audit>>

Decide(abort) ==
    /\ online /\ (move = "copied" \/ (abort /\ move = "sealed"))
    /\ home' = IF abort THEN home ELSE 1-home
    /\ epoch' = epoch + 1 /\ move' = "decided"
    /\ UNCHANGED <<gates, online, budget, charge, mail, audit>>

Enable ==
    /\ online /\ move = "decided"
    /\ move' = "open" /\ gates' = gates \cup {<<home, epoch>>}
    /\ UNCHANGED <<home, epoch, online, budget, charge, mail, audit>>

\* One unit, initially at 0. With two peers a transfer number fixes its
\* destination. Only fund current demand, never oscillate gratuitously.
Debit ==
    /\ Open /\ holder = None /\ (1-home) \in owners
    /\ \E j \in Calls : phase[j] = "queued"
    /\ owners' = owners \ {1-home} /\ sent' = sent + 1
    /\ UNCHANGED <<received, placement, online, charge, mail, audit>>

Credit(k) ==
    /\ online /\ k \in 1..sent
    /\ (k = received + 1 \/ Fault = "ReplayCredit")
    /\ owners' = owners \cup {k % 2} /\ received' = k
    /\ UNCHANGED <<sent, placement, online, charge, mail, audit>>

\* A1 stores a waiting visit and request. Retries select a retained packet.
\* The cancel can overtake its request. Acknowledgements never erase receipts.
Issue(j) ==
    /\ j \notin issued /\ issued' = issued \cup {j}
    /\ UNCHANGED <<placement, online, budget, charge, cancels, phase, starts,
                   replies, wakes, applied, audit>>
Cancel(j) ==
    /\ j \in issued \ cancels /\ cancels' = cancels \cup {j}
    /\ UNCHANGED <<placement, online, budget, charge, issued, phase, starts,
                   replies, wakes, applied, audit>>

Accept(j) ==
    /\ Open /\ j \in issued /\ <<j,"request">> \in packets
    /\ (phase[j] = "new" \/ (Fault = "Revive" /\ phase[j] = "cancelled"))
    /\ starts' = [starts EXCEPT ![j] = @ + 1]
    /\ phase' = [phase EXCEPT ![j] = "queued"]
    /\ UNCHANGED <<placement, online, budget, charge, issued, cancels,
                   replies, wakes, applied, audit>>

Preempt(j) ==
    /\ Open /\ j \in cancels /\ phase[j] \in {"new", "queued"}
    /\ phase' = [phase EXCEPT ![j] = "cancelled"]
    /\ replies' = replies \cup {j}
    /\ UNCHANGED <<placement, online, budget, charge, issued, cancels, starts,
                   wakes, applied, audit>>

\* Local visibility precedes synchronous confirmation. Hold the gate through
\* reconciliation. The attempted route may carry any previous epoch.
Stage(j,e) ==
    /\ Open /\ phase[j] = "queued" /\ home \in owners
    /\ (holder = None \/ Fault = "DoubleGrant")
    /\ (e = epoch \/ Fault = "Stale")
    /\ holder' = j /\ leaseEpoch' = epoch
    /\ phase' = [phase EXCEPT ![j] = "visible"]
    /\ badRoute' = (badRoute \/ e # epoch)
    /\ UNCHANGED <<placement, online, budget, issued, cancels, starts,
                   replies, wakes, applied, confirmed, exposed>>

Confirm(j) ==
    /\ Open /\ holder = j /\ phase[j] = "visible"
    /\ phase' = [phase EXCEPT ![j] = "granted"]
    /\ confirmed' = confirmed \cup {j}
    /\ UNCHANGED <<placement, online, budget, charge, issued, cancels, starts,
                   replies, wakes, applied, exposed, badRoute>>

Expose(j) ==
    /\ Open /\ holder = j
    /\ (phase[j] = "granted" \/ (Fault = "Early" /\ phase[j] = "visible"))
    /\ phase' = [phase EXCEPT ![j] = "running"]
    /\ exposed' = exposed \cup {j}
    /\ UNCHANGED <<placement, online, budget, charge, issued, cancels, starts,
                   replies, wakes, applied, confirmed, badRoute>>

\* After a crash a provider decision is required before uncertain work can
\* settle. A cancel racing settlement can win or lose at the target.
Settle(j,outcome) ==
    /\ Open /\ holder = j /\ leaseEpoch = epoch
    /\ phase[j] \in {"running", "unknown"}
    /\ (phase[j] # "unknown" \/ Fault # "NoReconcile")
    /\ (outcome = "done" \/ j \in cancels)
    /\ phase' = [phase EXCEPT ![j] = outcome]
    /\ replies' = replies \cup {j}
    /\ holder' = None /\ leaseEpoch' = -1
    /\ UNCHANGED <<placement, online, budget, issued, cancels, starts,
                   wakes, applied, audit>>

Deliver(j) ==
    /\ <<j,"reply">> \in packets
    /\ j \in replies /\ (wakes[j] = 0 \/ Fault = "ReplayReply")
    /\ wakes' = [wakes EXCEPT ![j] = @ + 1]
    /\ UNCHANGED <<placement, online, budget, charge, issued, cancels, phase,
                   starts, replies, applied, audit>>
Apply(j) ==
    /\ wakes[j] = 1 /\ applied[j] = 0
    /\ applied' = [applied EXCEPT ![j] = @ + 1]
    /\ UNCHANGED <<placement, online, budget, charge, issued, cancels, phase,
                   starts, replies, wakes, audit>>

\* Crash may lose an unconfirmed write, or it may have made the durable
\* prefix before response loss. A confirmed grant survives either branch.
Crash(keep) ==
    /\ online /\ online' = FALSE
    /\ LET lost == {j \in Calls : phase[j] = "visible" /\ ~keep}
           refund == Fault = "Refund" /\ (\E j \in Calls : phase[j] = "running")
       IN /\ phase' = [j \in Calls |-> CASE j \in lost -> "queued"
                       [] phase[j] = "visible" -> "granted"
                       [] phase[j] = "running" -> "unknown"
                       [] OTHER -> phase[j]]
          /\ confirmed' = confirmed \cup {j \in Calls : phase[j] = "visible" /\ keep}
          /\ holder' = IF lost # {} \/ refund THEN None ELSE holder
          /\ leaseEpoch' = IF holder' = None THEN -1 ELSE leaseEpoch
    /\ UNCHANGED <<placement, budget, issued, cancels, starts, replies,
                   wakes, applied, exposed, badRoute>>

Recover ==
    /\ ~online /\ online' = TRUE
    \* A stale restore must remain quarantined. Only a reconciled image
    \* may serve. The broken variant revives the initial installation.
    /\ gates' = IF Fault = "Rollback" /\ epoch > 0 THEN {<<1,0>>} ELSE gates
    /\ UNCHANGED <<home, epoch, move, budget, charge, mail, audit>>

\* An in-flight packet can be delayed, lost or delivered repeatedly.
\* Coalesce identical copies. A receipt survives loss of the packet.
Relay(j) ==
    /\ \E m \in {<<j,"request">>, <<j,"reply">>} :
       /\ m \notin packets
       /\ IF m[2] = "request" THEN j \in issued /\ phase[j] = "new"
                               ELSE j \in replies /\ wakes[j] = 0
       /\ packets' = packets \cup {m}
    /\ UNCHANGED <<placement, online, budget, charge, mail, audit>>

Drop ==
    /\ \E m \in packets : packets' = packets \ {m}
    /\ UNCHANGED <<placement, online, budget, charge, mail, audit>>

Drive(j) ==
    \/ Issue(j) \/ Accept(j)
    \/ \E e \in 0..epoch : Stage(j,e)
    \/ Confirm(j) \/ Expose(j)
    \/ \E outcome \in Terminal : Settle(j,outcome)
    \/ Deliver(j) \/ Apply(j)

FinishMove == Copy \/ Decide(TRUE) \/ Decide(FALSE) \/ Enable
Fund == Debit \/ (\E k \in 1..sent : Credit(k))
Local ==
    \/ Seal \/ FinishMove \/ Fund \/ Crash(TRUE) \/ Crash(FALSE) \/ Recover
    \/ \E j \in Calls : Drive(j) \/ Cancel(j) \/ Preempt(j)

Next == (Local /\ UNCHANGED packets) \/ Drop \/ (\E j \in Calls : Relay(j))

Spec == Init /\ [][Next]_vars
\* Repeated delivery opportunities require strong fairness under packet loss.
FairSpec == Spec /\ (<>[]online) /\ WF_vars(FinishMove /\ UNCHANGED packets)
                 /\ WF_vars(Fund /\ UNCHANGED packets)
                 /\ (\A j \in Calls : WF_vars(Relay(j))
                                      /\ SF_vars(Drive(j) /\ UNCHANGED packets))
Progress == \A j \in Calls : (j \in issued) ~> (applied[j] = 1)

Placement == /\ epoch \in 0..Moves /\ home \in Cells
             /\ gates = IF move = "open" THEN {<<home,epoch>>} ELSE {}
             /\ ~badRoute
Escrow == /\ received \in 0..sent /\ sent <= Moves + 1
          /\ sent - received \in 0..1
          /\ owners = IF sent = received THEN {sent % 2} ELSE {}
Admission ==
    /\ {j \in Calls : phase[j] \in Charged} = (IF holder = None THEN {} ELSE {holder})
    /\ (holder # None => (home \in owners /\ move = "open" /\ leaseEpoch = epoch))
    /\ (holder = None => leaseEpoch = -1)
Invocation ==
    /\ cancels \subseteq issued /\ replies \subseteq issued
    /\ \A j \in Calls :
        /\ starts[j] \in 0..1 /\ wakes[j] \in 0..1 /\ applied[j] \in 0..wakes[j]
        /\ (phase[j] = "new" => starts[j] = 0)
        /\ (phase[j] \notin {"new","cancelled"} => starts[j] = 1)
        /\ (starts[j] = 1 => j \in issued)
        /\ (j \in replies <=> phase[j] \in Terminal)
        /\ (wakes[j] = 1 => j \in replies)
Durability ==
    /\ exposed \subseteq confirmed /\ confirmed \subseteq issued
    /\ \A j \in Calls :
        /\ (phase[j] \in {"running","unknown","done"} => j \in exposed)
        /\ (phase[j] = "granted" => j \in confirmed)

\* Deliberate reachability probes. Each must yield a counterexample.
NoContention == ~(\E i,j \in Calls : i # j /\ phase[i] = "unknown"
                                        /\ phase[j] = "queued")
NoReturn == ~(epoch = 2 /\ received = 3 /\ (\E j \in Calls : phase[j] = "running"))
NoLatePacket == ~(\E j \in Calls : phase[j] = "cancelled" /\ starts[j] = 0
                                /\ <<j,"request">> \in packets /\ applied[j] = 1)
=============================================================================
