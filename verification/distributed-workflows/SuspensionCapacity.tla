---------------------- MODULE SuspensionCapacity ----------------------
EXTENDS Naturals

CONSTANTS Fault, Last
\* Test one candidate on either side of a change to carrier execution.
\* Another tenant can own the last slot. Direct and supervised reservations
\* both consume room. Pending limits only govern enqueue.
VARIABLES limits, previous, slot, used, owned, stage
vars == <<limits,previous,slot,used,owned,stage>>

Cap == IF Fault="PendingPool" THEN limits.pending ELSE limits.slots
TenantCap == IF Fault="PendingTenant" THEN limits.tenantPending ELSE limits.tenant
Room == used < Cap /\ (TenantCap >= Cap \/ owned < TenantCap)
Fits(u,t) == u+1 <= limits.slots /\ t+1 <= limits.tenant
Full == ~Fits(previous.used,previous.owned)
Init ==
    /\ limits \in [slots: 1..Last, tenant: 1..Last, pending: {1,128}, tenantPending: {1,128}]
    /\ limits.tenantPending <= limits.pending
    /\ previous \in [kind: {"Free","Orphan","Owned","Other"}, sameTenant: BOOLEAN,
                      used: 0..(Last+1), owned: 0..(Last+1)]
    /\ previous.owned <= previous.used
    /\ (previous.kind # "Free" =>
           IF previous.sameTenant THEN previous.owned > 0 ELSE previous.owned < previous.used)
    /\ slot=previous.kind /\ used=previous.used /\ owned=previous.owned
    /\ stage="Prior"

\* One fenced cleanup page with claim limit zero. Matching direct leases,
\* including expired ones, still require a direct owner to drain.
Switch ==
    /\ stage="Prior"
    /\ stage' = (IF slot="Owned" /\ Fault#"MixOwners" THEN "Refused" ELSE "Serving")
    /\ LET release == (slot="Orphan" /\ Fault#"SkipCleanup")
                      \/ (slot="Other" /\ Fault="StealLease")
       IN /\ slot' = (IF release THEN "Free" ELSE slot)
          /\ used' = (IF release THEN used-1 ELSE used)
          /\ owned' = (IF release /\ previous.sameTenant THEN owned-1 ELSE owned)
    /\ UNCHANGED <<limits,previous>>
Next == Switch \/ (stage#"Prior" /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars

Admission == stage="Serving" => Room = Fits(used,owned)
Cleanup == stage#"Prior" /\ previous.kind="Orphan" =>
           slot="Free" /\ used+1=previous.used
           /\ owned+(IF previous.sameTenant THEN 1 ELSE 0)=previous.owned
Ownership == previous.kind \in {"Owned","Other"} =>
             slot=previous.kind /\ used=previous.used /\ owned=previous.owned
             /\ (stage#"Prior" => (stage="Refused")=(previous.kind="Owned"))
NoReclaimedRoom == ~(stage="Serving" /\ previous.kind="Orphan" /\ Full /\ Room)
============================================================================
