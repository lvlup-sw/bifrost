----------------------------- MODULE Shared -----------------------------
EXTENDS Integers, FiniteSets
CONSTANT Fault
Ids == {1,2}
\* One bucket and two run IDs. Unit i funds run i. Unit 3 is spare.
\* A ticket covers the entire gate, never an individual run's placement.
VARIABLES gate, chunks, hop, owners, paid, cut, ha, ready, winners, plan,
          started, unknown, queued, leader, active, done, applied, wakes
layout == <<gate,chunks>>
wallet == <<hop,owners,paid,cut>>
authority == <<ha,ready,winners>>
lane == <<queued,leader,active>>
work == <<started,unknown,done,applied,wakes>>
vars == <<layout,wallet,authority,plan,lane,work>>
Live == ha \in {0,3}
Running == started \ done
Ticket == IF gate < 2 THEN 1 ELSE IF ha = 3 THEN 3 ELSE 2
Init ==
    /\ gate = 0 /\ chunks = {} /\ plan = 0
    /\ hop = 0 /\ owners = {0} /\ paid = {} /\ cut = 0
    /\ ha = 0 /\ ready = {1} /\ winners = {}
    /\ queued = {} /\ leader = 0 /\ active = {}
    /\ started = {} /\ unknown = {} /\ done = {} /\ applied = {} /\ wakes = 0

Move ==
    /\ CASE gate = 0 -> gate' = 1 /\ UNCHANGED chunks
         [] gate = 1 ->
            \/ (\E i \in Ids \ chunks : chunks' = chunks \cup {i} /\ UNCHANGED gate)
            \/ ((chunks = Ids \/ Fault = "ShortCopy") /\ gate' = 2 /\ UNCHANGED chunks)
         [] OTHER -> FALSE
    /\ UNCHANGED <<wallet,authority,plan,lane,work>>

\* Bundle 0 -> 1 -> 2. Only the destination of a committed debit
\* can make the chunk spendable. The prior credit survives the next debit.
Transfer ==
    /\ hop < 4
    /\ IF hop \in {0,2}
       THEN cut = 0 /\ owners = {hop \div 2} /\ owners' = {} /\ UNCHANGED paid
       ELSE Live /\ (cut # 1 \/ Fault # "StopCredit") /\
            owners' = {(hop+1) \div 2} /\ paid' = paid \cup owners'
    /\ hop' = hop+1
    /\ UNCHANGED <<cut,layout,authority,plan,lane,work>>
Replay ==
    /\ Fault = "PayTwice" /\ hop >= 3 /\ 1 \in paid
    /\ owners' = owners \cup {1}
    /\ UNCHANGED <<hop,paid,cut,layout,authority,plan,lane,work>>
Resize ==
    /\ Live /\ gate = 2
    /\ ((cut = 0 /\ hop >= 3) \/ (cut = 1 /\ (hop = 4 \/ Fault = "SkipCredit")))
    /\ cut' = cut+1
    /\ UNCHANGED <<hop,paid,owners,layout,authority,plan,lane,work>>

\* Standby 2 can catch up. Candidate eligibility means verified lineage
\* and replay through the protected prefix. One control CAS per term.
CatchUp ==
    /\ ready # Ids /\ ha # 3 /\ ready' = Ids
    /\ UNCHANGED <<layout,wallet,ha,winners,plan,lane,work>>
Fail ==
    /\ gate = 2 /\ ha < 2 /\ ha' = ha+1
    /\ queued' = {} /\ leader' = 0 /\ active' = {}
    /\ UNCHANGED <<layout,wallet,ready,winners,plan,work>>
Claim ==
    /\ (ha = 2 \/ (Fault = "NoExclusion" /\ ha = 1))
    /\ (winners = {} \/ Fault = "TwoWinners")
    /\ \E c \in Ids \ winners : (c \in ready \/ Fault = "Lagging")
        /\ winners' = winners \cup {c}
    /\ UNCHANGED <<layout,wallet,ha,ready,plan,lane,work>>
Promote ==
    /\ ha = 2 /\ winners # {} /\ ha' = 3
    /\ unknown' = IF Fault = "ForgetPeer" THEN Running \ {2} ELSE Running
    /\ UNCHANGED <<layout,wallet,ready,winners,plan,lane,started,done,applied,wakes>>

\* Plan is a cached batched read. The kernel rechecks the current ticket
\* and each run's revision (represented by membership in started).
ReadPlan ==
    /\ Live /\ plan # Ticket /\ plan' = Ticket
    /\ UNCHANGED <<layout,wallet,authority,lane,work>>
Grant ==
    /\ gate = 2 /\ Live /\ hop = 4 /\ cut # 1
    /\ (plan = Ticket \/ (Fault = "StalePlan" /\ plan # 0))
    /\ \E selected \in SUBSET (Ids \ started) :
        selected # {} /\ started' = started \cup selected
    /\ UNCHANGED <<layout,wallet,authority,plan,lane,unknown,done,applied,wakes>>

\* A published outcome for an unknown call requires reconciliation evidence.
\* A crash can drop the volatile lane. Durable outstanding work can retry.
Publish ==
    /\ Live
    /\ \E i \in Running \ (queued \cup active) :
          queued' = queued \cup {i} /\ leader' = (IF leader = 0 THEN i ELSE leader)
    /\ UNCHANGED <<layout,wallet,authority,plan,active,work>>
Take ==
    /\ leader # 0 /\ active = {} /\ queued # {}
    /\ active' = queued /\ queued' = {}
    /\ done' = IF Fault = "ExposeEarly" THEN done \cup queued ELSE done
    /\ UNCHANGED <<layout,wallet,authority,plan,leader,started,unknown,applied,wakes>>
Commit ==
    /\ Live /\ active # {}
    /\ done' = done \cup active /\ unknown' = unknown \ active
    /\ active' = {}
    /\ leader' = IF queued = {} \/ Fault = "LostWake" THEN 0 ELSE 3-leader
    /\ UNCHANGED <<layout,wallet,authority,plan,queued,started,applied,wakes>>
Relay ==
    /\ \E batch \in SUBSET (done \ applied) : batch # {} /\ applied' = applied \cup batch
    /\ wakes' = IF Fault = "PerItemWake" THEN Cardinality(applied')
                ELSE IF applied' = Ids THEN 1 ELSE 0
    /\ UNCHANGED <<layout,wallet,authority,plan,lane,started,unknown,done>>

Action == Move \/ Transfer \/ Replay \/ Resize \/ CatchUp \/ Fail \/ Claim
          \/ Promote \/ ReadPlan \/ Grant \/ Publish \/ Take \/ Commit \/ Relay
Next == Action \/ UNCHANGED vars
Spec == Init /\ [][Next]_vars
Complete == gate = 2 => chunks = Ids
Funded ==
    /\ owners = (IF hop \in {1,3} THEN {} ELSE {hop \div 2})
    /\ paid = 1..(hop \div 2)
    /\ (cut = 2 => hop = 4)
    /\ (started # {} => gate = 2 /\ owners = {2})
Election ==
    /\ Cardinality(winners) <= 1 /\ winners \subseteq ready
    /\ (winners # {} => ha >= 2) /\ (ha = 3 => winners # {})
Ownership ==
    /\ queued \cap active = {} /\ queued \cup active \subseteq Running
    /\ (leader = 0 <=> queued \cup active = {})
    /\ (leader # 0 => Live)
Delivery ==
    /\ applied \subseteq done /\ done \subseteq started /\ unknown \subseteq Running
    /\ wakes = (IF applied = Ids THEN 1 ELSE 0)
Revalidate == [][plan = Ticket /\ Live /\ cut # 1]_started
RecoverAll == [][ha' # 3 \/ unknown' = Running]_ha
Fair == Spec /\ WF_vars(Move \/ Transfer \/ (cut = 1 /\ Resize)
               \/ (ha = 1 /\ Fail) \/ Claim \/ Promote \/ ReadPlan
               \/ Grant \/ Publish \/ Take \/ Commit \/ Relay)
Progress == /\ <>(wakes = 1) /\ (cut = 1 ~> cut = 2) /\ (ha = 1 ~> ha = 3)
NoRace == ~(ha = 2 /\ ready = Ids /\ Running = Ids /\ cut = 1)
NoHandoff == ~(queued # {} /\ active # {})
NoCombined == ~(active = Ids /\ unknown = Ids)
\* Numeric projection used by the PostgreSQL observer.
Mask(s) == (IF 1 \in s THEN 1 ELSE 0) + (IF 2 \in s THEN 2 ELSE 0)
Frame == <<gate,Mask(chunks),hop,cut,ha,Mask(ready),Mask(winners),plan,
           Mask(started),Mask(unknown),Mask(queued),leader,Mask(active),Mask(done),
           Mask(applied),wakes,Mask(paid),Mask(owners)+(IF 0 \in owners THEN 4 ELSE 0)>>
=============================================================================
