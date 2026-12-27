---------------------- MODULE SuspensionResources ----------------------
EXTENDS Naturals

CONSTANTS Fault, Last, MaxCrashes
Never == Last + 1
Earlier(a,b) == IF a < b THEN a ELSE b

\* Independent resource and overlapping-controller checks. A pool frees one
\* slot at room, a delayed carrier needs its own lease and recheck to expire.
\* A held workflow slot is either stale or leased by this or another service.
\* The independent oracle enumerates admissible instants for each row.
VARIABLES slot, expiry, room, due, lease, recheck, primary, probeTicket, leader, violation
resourceVars == <<slot,expiry,room,due,lease,recheck,primary,probeTicket,leader,violation>>
Later(a,b) == IF a > b THEN a ELSE b
SlotWake == IF slot="Orphan" /\ Fault#"OmitOrphan" THEN 0
            ELSE IF slot="Owned" \/ (slot="Other" /\ Fault="ForeignOwner") THEN expiry ELSE Never
Candidate == Earlier(Earlier(SlotWake,Later(room,due)),
                     IF Fault="OmitCarrier" THEN Never
                     ELSE IF Fault="EarlyCarrier" THEN Earlier(lease,recheck)
                     ELSE Later(lease,recheck))
Eligible(t) == slot="Orphan" \/ (slot="Owned" /\ expiry<=t)
               \/ (room<=t /\ due<=t) \/ (lease<=t /\ recheck<=t)
Discovery == probeTicket=0 \/ \A t \in 0..Last : (Candidate<=t) = Eligible(t)
ResourceInit ==
    /\ slot \in {"Free","Orphan","Owned","Other"}
    /\ room \in {1,Never} /\ (slot#"Free" => room=Never)
    /\ expiry \in (IF slot \in {"Owned","Other"} THEN 0..Never ELSE {Never})
    /\ due \in 0..Never
    /\ lease \in 0..Never /\ recheck \in 0..Never
    /\ primary=TRUE /\ leader=1 /\ probeTicket=0 /\ violation=FALSE
Sample ==
    /\ primary /\ probeTicket=0 /\ probeTicket'=leader
    /\ UNCHANGED <<slot,expiry,room,due,lease,recheck,primary,leader,violation>>
Evict ==
    /\ leader=1 /\ leader'=2
    /\ UNCHANGED <<slot,expiry,room,due,lease,recheck,primary,probeTicket,violation>>
Release ==
    /\ slot'="Free" /\ expiry'=Never /\ room#0 /\ room'=0 /\ probeTicket'=0
    /\ UNCHANGED <<due,lease,recheck,primary,leader,violation>>
Outage ==
    /\ primary'=~primary
    /\ UNCHANGED <<slot,expiry,room,due,lease,recheck,leader,probeTicket,violation>>
Reply ==
    /\ probeTicket#0
    /\ (leader=probeTicket \/ Fault="OldController")
    /\ violation'=(violation \/ leader#probeTicket) /\ probeTicket'=0
    /\ UNCHANGED <<slot,expiry,room,due,lease,recheck,primary,leader>>
Resources == ResourceInit /\ [][Sample \/ Release \/ Outage \/ Evict \/ Reply]_resourceVars
ControllerFresh == ~violation
============================================================================
