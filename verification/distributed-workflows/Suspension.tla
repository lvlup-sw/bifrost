------------------------- MODULE Suspension -------------------------
EXTENDS Contract

\* Zero denotes a NULL (immediately ready) row. Never means no local
\* deadline. An accepted webhook can still be pending outside the database.
CONSTANTS Fault, Last, MaxCrashes
Never == Last + 1
VARIABLES now, row, phase, gen, ticket, snap, alarm, ingress, admitted,
          crashes, invalid, enabled, effect, writes, owner, epoch, head, saved,
          busy, repaired
ctrl == <<phase,gen,ticket,snap,alarm>>
delivery == <<ingress,admitted>>
worker == <<effect,writes,owner,epoch,head,saved>>
vars == <<now,row,ctrl,delivery,crashes,invalid,enabled,worker,busy,repaired>>
Earlier(a,b) == IF a < b THEN a ELSE b
Draining == phase \in {"drain","replayed"}
Waiting == ingress \in {"saved","receipted"}
Truth == Earlier(row[1],row[2])
\* Two independent committed obligations, one timer and one queue/lease.
Query == IF now>0 /\ Fault="IgnoreReady" /\ row[2]=0 THEN row[1]
         ELSE IF now>0 /\ Fault="OwnLease" /\ row[2]=1 THEN row[1]
         ELSE Earlier(row[1],row[2])
Init ==
    /\ now=0 /\ row \in {<<Last,Never>>, <<Never,0>>, <<Last,1>>, <<Never,Never>>}
    /\ busy \in BOOLEAN /\ repaired=0
    /\ phase="up" /\ gen=1 /\ ticket=0 /\ snap=Never /\ alarm=Never
    /\ ingress="empty" /\ admitted=0 /\ crashes=0 /\ invalid=FALSE
    /\ enabled=TRUE /\ effect="fresh" /\ writes=0 /\ owner=1 /\ epoch=1 /\ head=1 /\ saved= <<0,0,0>>

\* A PostgreSQL transaction and its post-commit hint are independent.
Commit ==
    /\ row[2]=Never /\ ingress="empty" /\ row'=[row EXCEPT ![2]=1]
    /\ UNCHANGED <<now,ctrl,delivery,crashes,invalid,enabled,worker,busy,repaired>>
Hint ==
    /\ Truth < alarm /\ enabled
    /\ alarm'=Truth /\ gen'=IF phase="paused" THEN 2 ELSE gen
    /\ UNCHANGED <<phase,ticket,snap,now,row,delivery,crashes,invalid,enabled,worker,busy,repaired>>
Finish ==
    /\ phase="up" /\ busy /\ busy'=FALSE
    /\ UNCHANGED <<now,row,ctrl,delivery,crashes,invalid,enabled,worker,repaired>>
\* An incomplete primary read can only cancel a candidate.
Unavailable ==
    /\ phase="paused"
    /\ phase'=IF Fault="Missing" THEN "drain" ELSE "up"
    /\ invalid'=(invalid \/ Fault="Missing")
    /\ gen'=1 /\ ticket'=0 /\ snap'=Never
    /\ UNCHANGED <<now,row,alarm,delivery,crashes,enabled,worker,busy,repaired>>
Capture ==
    /\ phase="up" /\ enabled /\ ~Waiting /\ Query>now
    /\ (~busy \/ Fault="SkipDrain")
    /\ phase'="paused" /\ ticket'=gen /\ snap'=Query
    /\ UNCHANGED <<gen,alarm,now,row,delivery,crashes,invalid,enabled,worker,busy,repaired>>
\* The decision and the alarm commit together. Before Install any ingress
\* or earlier hint may invalidate the sample. After Install those events
\* can advance the alarm, but must never undo the stop decision.
Install ==
    /\ phase="paused" /\ enabled
    /\ ((ticket=gen /\ ~Waiting /\ snap>now)
        \/ (Fault="Overwrite" /\ ~Waiting /\ alarm<snap)
        \/ (Fault="StaleAck" /\ Waiting))
    /\ phase'="armed" /\ alarm'=snap
    /\ invalid'=(invalid \/ ticket#gen \/ Waiting \/ busy)
    /\ UNCHANGED <<gen,ticket,snap,now,row,delivery,crashes,enabled,worker,busy,repaired>>
LoseAck ==
    /\ phase="armed"
    /\ phase'=IF Fault="ResumeUnknown" THEN "up" ELSE "uncertain"
    /\ UNCHANGED <<gen,ticket,snap,alarm,now,row,delivery,crashes,invalid,enabled,worker,busy,repaired>>
Ack ==
    /\ phase \in {"armed","uncertain"} /\ enabled /\ ticket=gen
    /\ phase'=IF phase="uncertain" THEN "replayed" ELSE "drain"
    /\ UNCHANGED <<gen,ticket,snap,alarm,now,row,delivery,crashes,invalid,enabled,worker,busy,repaired>>
Cancel ==
    /\ phase="paused" /\ (ticket#gen \/ Waiting \/ ~enabled \/ snap<=now)
    /\ phase'="up" /\ gen'=1 /\ snap'=Never /\ ticket'=0
    /\ UNCHANGED <<now,row,alarm,delivery,crashes,invalid,enabled,worker,busy,repaired>>
Stop ==
    /\ Draining /\ phase'="off"
    /\ UNCHANGED <<now,row,gen,ticket,snap,alarm,delivery,crashes,invalid,enabled,worker,busy,repaired>>
Crash ==
    /\ phase#"off" /\ crashes<MaxCrashes
    /\ busy'=FALSE /\ phase'="off" /\ crashes'=crashes+1 /\ ticket'=0 /\ snap'=Never
    /\ UNCHANGED <<now,row,gen,alarm,delivery,invalid,enabled,worker,repaired>>
LoseAlarm ==
    /\ alarm#Never /\ alarm'=Never
    /\ UNCHANGED <<now,row,phase,gen,ticket,snap,delivery,crashes,invalid,enabled,worker,busy,repaired>>
Probe ==
    /\ phase="off" /\ Fault#"NoProbe" /\ enabled
    /\ phase'=IF Query<=now \/ Waiting THEN "up" ELSE "off"
    /\ gen'=1 /\ snap'=Never /\ ticket'=0
    /\ alarm'=Earlier(alarm,Query)
    /\ repaired'=IF Query<=now /\ alarm=Never /\ ~Waiting THEN
                   IF ticket=0 THEN 1 ELSE 2
                 ELSE repaired
    /\ UNCHANGED <<now,row,delivery,crashes,invalid,enabled,worker,busy>>
Fire ==
    /\ phase="off" /\ enabled /\ (alarm<=now \/ Waiting)
    /\ phase'=IF Waiting \/ Query<=now THEN "up" ELSE "off"
    /\ gen'=1 /\ snap'=Never /\ ticket'=0 /\ alarm'=Never
    /\ UNCHANGED <<now,row,delivery,crashes,invalid,enabled,worker,busy,repaired>>
Tick ==
    /\ now<Last /\ now'=now+1
    /\ UNCHANGED <<row,ctrl,delivery,crashes,invalid,enabled,worker,busy,repaired>>
Accept ==
    /\ enabled /\ ingress="empty"
    /\ ingress'=IF Draining /\ Fault="DropDuringStop" THEN "cleared" ELSE "saved"
    /\ gen'=IF phase="paused" THEN 2 ELSE gen
    /\ UNCHANGED <<phase,ticket,snap,alarm,now,row,admitted,crashes,invalid,enabled,worker,busy,repaired>>
Admit ==
    /\ enabled /\ Waiting /\ (phase="up" \/ (Draining /\ Fault="LateAdmit"))
    /\ admitted'=IF ingress="saved" \/ Fault="Double" THEN admitted+1 ELSE admitted
    /\ ingress'="receipted" /\ invalid'=(invalid \/ phase#"up")
    /\ UNCHANGED <<now,row,ctrl,crashes,enabled,worker,busy,repaired>>
Clear ==
    /\ (ingress="receipted" \/ (ingress="saved" /\ Fault="EarlyClear"))
    /\ ingress'="cleared"
    /\ UNCHANGED <<now,row,ctrl,admitted,crashes,invalid,enabled,worker,busy,repaired>>
Claim ==
    /\ phase="up" /\ enabled /\ Truth<=now
    /\ row'=[row EXCEPT ![IF row[1]<=now THEN 1 ELSE 2]=Never]
    /\ UNCHANGED <<now,ctrl,delivery,crashes,invalid,enabled,worker,busy,repaired>>
Disable ==
    /\ enabled /\ enabled'=FALSE
    /\ UNCHANGED <<now,row,ctrl,delivery,crashes,invalid,worker,busy,repaired>>
\* The effect submodel advances independently. A permit can outlive the
\* process that requested it. Receipt loss must not authorize a second send.
Authorize ==
    /\ (enabled \/ Fault="Disabled") /\ phase="up"
    /\ (effect="fresh" \/ (effect="unknown" /\ Fault="Repeat"))
    /\ effect'="granted" /\ saved'= <<owner,epoch,head>>
    /\ invalid'=(invalid \/ ~enabled)
    /\ UNCHANGED <<now,row,ctrl,delivery,crashes,enabled,writes,owner,epoch,head,busy,repaired>>
Rotate ==
    /\ effect="granted" /\ (owner=1 \/ epoch=1)
    /\ (\/ /\ owner=1 /\ owner'=2 /\ UNCHANGED epoch
        \/ /\ epoch=1 /\ epoch'=2 /\ UNCHANGED owner)
    /\ UNCHANGED <<now,row,ctrl,delivery,crashes,invalid,enabled,effect,writes,saved,head,busy,repaired>>
Supersede ==
    /\ effect="granted" /\ head=1 /\ head'=2
    /\ UNCHANGED <<now,row,ctrl,delivery,crashes,invalid,enabled,effect,writes,owner,epoch,saved,busy,repaired>>
Send ==
    /\ enabled /\ effect="granted"
    /\ (saved= <<owner,epoch,head>> \/ Fault="Stale" \/ (Fault="OldHead" /\ saved[3]#head))
    /\ writes'=writes+1 /\ effect'="unknown"
    /\ invalid'=(invalid \/ saved# <<owner,epoch,head>>)
    /\ UNCHANGED <<now,row,ctrl,delivery,crashes,enabled,owner,epoch,head,saved,busy,repaired>>
Reconcile ==
    /\ effect="unknown" /\ effect' \in {"observed","review"}
    /\ UNCHANGED <<now,row,ctrl,delivery,crashes,invalid,enabled,writes,owner,epoch,head,saved,busy,repaired>>

Life == Commit \/ Hint \/ Finish \/ Unavailable \/ Capture \/ Install \/ LoseAck \/ Ack \/ Cancel \/ Stop \/ Crash
        \/ LoseAlarm \/ Probe \/ Fire \/ Tick \/ Accept \/ Admit \/ Clear \/ Claim
\* Factor the Cartesian product. Delivery and suspension race in every
\* lifecycle trace. A second family exercises worker authority and disable.
Authority == Authorize \/ Rotate \/ Supersede \/ Send \/ Reconcile
Next == Life \/ Disable \/ UNCHANGED vars
Spec == Init /\ [][Next]_vars
Effects == Init /\ [][Authority \/ Disable \/ UNCHANGED vars]_vars
\* Progress examines an enabled interval after a bounded number of crashes.
\* Timer delivery and notifications are never fair. Only periodic inspection,
\* admission, time and a healthy controller/kernel must eventually run.
Fair == Init /\ [][Life \/ UNCHANGED vars]_vars
        /\ WF_vars(Finish) /\ WF_vars(Tick) /\ WF_vars(Probe) /\ WF_vars(Claim)
        /\ WF_vars(Install) /\ WF_vars(Ack) /\ WF_vars(Cancel)
        /\ WF_vars(Stop) /\ WF_vars(Admit) /\ WF_vars(Clear)
Progress == /\ (Truth<=now ~> row[1]=Never /\ row[2]=Never)
            /\ (Waiting ~> ingress="cleared")
Coverage == Query=Truth
Handoff == ~invalid /\ (phase="up" => ticket=0) /\ (Draining => ~busy)
Retention == (ingress \in {"saved","empty"} /\ admitted=0)
             \/ (ingress \in {"cleared","receipted"} /\ admitted=1)
Fenced == ~invalid /\ writes<=1
NoReplay == ~(phase="replayed" /\ Waiting /\ ticket=gen /\ alarm<snap)
NoStop == phase#"off" \/ Truth#Never \/ ticket=0
NoRecovery == ~(repaired=1 /\ crashes=MaxCrashes /\ phase="up" /\ now=Last /\ Truth=Never)
NoAlarmRepair == ~(repaired=2 /\ phase="up" /\ Truth=Never)
NoDisabled == enabled
NoReconciliation == effect#"observed"
============================================================================
