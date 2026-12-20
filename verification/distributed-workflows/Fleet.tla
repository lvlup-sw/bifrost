------------------------------- MODULE Fleet -------------------------------
EXTENDS Integers, FiniteSets
CONSTANT Fault, MaxMoves, MaxCatalog, MaxResize, MaxFail
B == {0,1}
C == {0,1}
\* Unit 1 survives. Shrink retires 2. Growth issues 3, never reuses 2.
Issued(v) == CASE v = 0 -> {1,2} [] v = 1 -> {1} [] OTHER -> {1,3}
Owner(u) == IF u = 1 THEN 0 ELSE 1
Empty == [unit |-> 0, pin |-> -1, ver |-> -1]
Grant(u,k,v) == [unit |-> u, pin |-> k, ver |-> v]
VARIABLES home, gen, mode, catalog, budget, localCat, localVer, cut, closed, closing,
          live, visible, ha, term, fenced, escaped
placement == <<home,gen,mode>>
control == <<catalog,budget,localCat,localVer,cut,closed,closing>>
replica == <<ha,term,fenced>>
vars == <<placement,control,live,visible,replica,escaped>>
\* A projection of one HA group at cell 0. All other databases remain up.
Up(c) == c # 0 \/ ha = "up"
CanWrite(b) == mode[b] = "open" /\ Up(home[b]) /\ home[b] \notin closed
Free(u) == \A b \in B : live[b].unit # u
Unlocked(b) == visible # b
NoMoves == \A b \in B : mode[b] = "open"
Init ==
    /\ home = [b \in B |-> b] /\ gen = [b \in B |-> 0]
    /\ mode = [b \in B |-> "open"] /\ live = [b \in B |-> Empty]
    /\ catalog = 0 /\ budget = 0 /\ closed = {} /\ closing = {} /\ cut = "idle"
    /\ localCat = [c \in C |-> 0] /\ localVer = [c \in C |-> 0]
    /\ visible = -1 /\ ha = "up" /\ term = 0 /\ fenced = FALSE /\ escaped = {}

\* Independent seals. Copy, decision and activation work on the named key.
Seal(b) ==
    /\ cut = "idle" /\ gen[b] < MaxMoves /\ CanWrite(b)
    /\ live[b] = Empty /\ Unlocked(b)
    /\ mode' = [mode EXCEPT ![b] = "sealed"]
    /\ UNCHANGED <<home, gen, control, live, visible, replica, escaped>>
Copy(b) ==
    /\ mode[b] = "sealed" /\ ha = "up"
    /\ mode' = [mode EXCEPT ![b] = "copied"]
    /\ UNCHANGED <<home, gen, control, live, visible, replica, escaped>>
Decide(b) ==
    /\ mode[b] = "copied"
    /\ home' = [home EXCEPT ![b] = 1-@] /\ gen' = [gen EXCEPT ![b] = @+1]
    /\ mode' = [mode EXCEPT ![b] = "decided"]
    /\ UNCHANGED <<control,live,visible,replica,escaped>>
Enable(b) ==
    /\ mode[b] = "decided" /\ Up(home[b])
    /\ mode' = [mode EXCEPT ![b] = "open"]
    /\ UNCHANGED <<home,gen,control,live,visible,replica,escaped>>
\* Model a lost update caused by overwriting the other bucket's seal.
Overwrite ==
    /\ Fault = "Overwrite" /\ mode[0] = "copied" /\ mode[1] = "sealed"
    /\ mode' = [mode EXCEPT ![1] = "open"]
    /\ UNCHANGED <<home,gen,control,live,visible,replica,escaped>>

BeginCut(k) ==
    /\ cut = "idle" /\ (NoMoves \/ Fault = "Overlap")
    /\ IF k = "catalog" THEN catalog < MaxCatalog ELSE budget < MaxResize
    /\ cut' = k
    /\ UNCHANGED <<placement,catalog,budget,localCat,localVer,closed,closing,
                   live,visible,replica,escaped>>
\* Stop intake before waiting for the local barrier. Otherwise a busy
\* writer can make Close only intermittently enabled forever.
Quiesce(c) ==
    /\ cut \in {"catalog","resize"} /\ Up(c) /\ c \notin closing
    /\ closing' = closing \cup {c}
    /\ UNCHANGED <<placement,catalog,budget,localCat,localVer,cut,closed,
                   live,visible,replica,escaped>>
Close(c) ==
    /\ cut \in {"catalog","resize"} /\ Up(c) /\ c \in closing \ closed
    /\ (visible = -1 \/ c # 0)
    /\ closed' = closed \cup {c}
    /\ UNCHANGED <<placement,catalog,budget,localCat,localVer,cut,closing,
                   live,visible,replica,escaped>>
Activate ==
    /\ cut = "catalog" /\ (closed = C \/ Fault = "PartialCut")
    /\ catalog' = catalog + 1 /\ cut' = "install"
    /\ live' = [b \in B |-> IF Fault = "Repin" /\ live[b] # Empty
                             THEN [live[b] EXCEPT !.pin = catalog'] ELSE live[b]]
    /\ UNCHANGED <<placement,budget,localCat,localVer,closed,closing,visible,replica,escaped>>
Resize ==
    /\ cut = "resize" /\ closed = C
    /\ ((\A u \in Issued(budget) \ Issued(budget+1) : Free(u)) \/ Fault = "ShrinkBusy")
    /\ budget' = budget + 1 /\ cut' = "install"
    /\ UNCHANGED <<placement,catalog,localCat,localVer,closed,closing,live,visible,replica,escaped>>
Install(c) ==
    /\ cut = "install" /\ c \in closed /\ Up(c)
    /\ localCat' = [localCat EXCEPT ![c] = catalog]
    /\ localVer' = [localVer EXCEPT ![c] = IF Fault = "StaleRights" THEN @ ELSE budget]
    /\ closed' = closed \ {c} /\ cut' = IF closed' = {} THEN "idle" ELSE "install"
    /\ closing' = closing \ {c}
    /\ UNCHANGED <<placement,catalog,budget,live,visible,replica,escaped>>

\* Stage one conditional transaction at the replicated writer. The other
\* writer uses a single confirmed step. Retain tentative locks to resolution.
Stage(b) ==
    /\ CanWrite(b) /\ home[b] = 0 /\ visible = -1
    /\ (0 \notin closing \/ Fault = "Starve")
    /\ live[b] = Empty /\ Free(1)
    /\ visible' = b
    /\ escaped' = IF Fault = "PublishLocal" THEN escaped \cup {b} ELSE escaped
    /\ UNCHANGED <<placement,control,live,replica>>
Commit(b,u) ==
    /\ CanWrite(b) /\ live[b] = Empty /\ Owner(u) = home[b]
    /\ u \in Issued(localVer[home[b]]) /\ Free(u)
    /\ (home[b] = 1 \/ visible = b)
    /\ (home[b] = 0 \/ 1 \notin closing)
    /\ live' = [live EXCEPT ![b] = Grant(u,localCat[home[b]],localVer[home[b]])]
    /\ visible' = IF home[b] = 0 THEN -1 ELSE visible
    /\ escaped' = escaped \cup {b}
    /\ UNCHANGED <<placement,control,replica>>
Release(b) ==
    /\ live[b] # Empty /\ Up(home[b])
    /\ live' = [live EXCEPT ![b] = Empty] /\ escaped' = escaped \ {b}
    /\ UNCHANGED <<placement,control,replica,visible>>
Crash ==
    /\ ha = "up" /\ term < MaxFail
    /\ ha' = "down"
    /\ UNCHANGED <<placement,control,live,visible,term,fenced,escaped>>
Fence ==
    /\ ha = "down" /\ ~fenced /\ fenced' = TRUE
    /\ UNCHANGED <<placement,control,live,visible,ha,term,escaped>>
Promote(keep) ==
    /\ ha = "down" /\ (fenced \/ Fault = "SplitBrain")
    /\ ha' = "up" /\ term' = term + 1 /\ fenced' = FALSE
    /\ visible' = -1
    /\ live' = [b \in B |-> IF Fault = "LoseAck" /\ home[b] = 0 THEN Empty
                  ELSE IF keep /\ visible = b THEN Grant(1,localCat[0],localVer[0])
                  ELSE live[b]]
    /\ escaped' = IF keep /\ visible # -1 THEN escaped \cup {visible} ELSE escaped
    /\ UNCHANGED <<placement,control>>

Next ==
    \/ \E b \in B : Seal(b) \/ Copy(b) \/ Decide(b) \/ Enable(b) \/ Stage(b)
                       \/ Release(b) \/ (\E u \in 1..3 : Commit(b,u))
    \/ \E c \in C : Quiesce(c) \/ Close(c) \/ Install(c)
    \/ BeginCut("catalog") \/ BeginCut("resize") \/ Activate \/ Resize
    \/ Crash \/ Fence \/ Promote(TRUE) \/ Promote(FALSE) \/ Overwrite
    \/ UNCHANGED vars

Spec == Init /\ [][Next]_vars
FinishCut == Activate \/ Resize \/ (\E c \in C : Close(c) \/ Install(c))
Complete(b) == Copy(b) \/ Decide(b) \/ Enable(b)
Fair == Spec /\ WF_vars(Fence) /\ WF_vars(Promote(TRUE) \/ Promote(FALSE))
             /\ WF_vars(FinishCut)
             /\ (\A b \in B : WF_vars(Complete(b)) /\ WF_vars(Release(b))
                    /\ WF_vars(Commit(b,1)) /\ WF_vars(Quiesce(b)) /\ WF_vars(Close(b)))
Recovery == /\ (ha = "down" ~> ha = "up")
            /\ (cut # "idle" ~> cut = "idle")
            /\ (\A b \in B : mode[b] # "open" ~> mode[b] = "open")
Barriers ==
    /\ (cut # "idle" => NoMoves)
    /\ \A c \in C \ closed : localCat[c] = catalog /\ localVer[c] = budget
Rights ==
    /\ Cardinality({b \in B : live[b] # Empty}) <= Cardinality(Issued(budget))
    /\ \A b \in B : live[b] # Empty =>
         /\ live[b].unit \in Issued(budget) /\ Owner(live[b].unit) = home[b]
         /\ mode[b] = "open" /\ live[b].pin <= catalog
         /\ live[b].unit # live[1-b].unit
Durable == escaped = {b \in B : live[b] # Empty}
LockHeld == visible # -1 => (mode[visible] = "open" /\ home[visible] = 0
                             /\ Free(1) /\ 0 \notin closed)

\* Abstract history forgets staging, gate acquisition, crashes and projection
\* installation. Each observable step must match exactly one atomic action.
obs == <<home,gen,catalog,budget,live>>
AbstractMove(b) ==
    /\ live[b] = Empty
    /\ home' = [home EXCEPT ![b] = 1-@] /\ gen' = [gen EXCEPT ![b] = @+1]
    /\ UNCHANGED <<catalog,budget,live>>
AbstractJob(b) ==
    /\ UNCHANGED <<home,gen,catalog,budget>>
    /\ IF live[b] = Empty
       THEN \E u \in Issued(budget) : /\ Owner(u) = home[b] /\ Free(u)
                                        /\ live' = [live EXCEPT ![b] = Grant(u,catalog,budget)]
       ELSE live' = [live EXCEPT ![b] = Empty]
AbstractStep ==
    \/ \E b \in B : AbstractMove(b) \/ AbstractJob(b)
    \/ /\ catalog' = catalog+1 /\ UNCHANGED <<home,gen,budget,live>>
    \/ /\ budget' = budget+1 /\ UNCHANGED <<home,gen,catalog,live>>
       /\ \A b \in B : live[b] # Empty => live[b].unit \in Issued(budget')
Refinement == [][AbstractStep]_obs
Fencing == [][term' = term+1 /\ fenced]_term
\* A seal cannot disappear as a side effect of another bucket's update.
NoLostSeal == [][\A b \in B : mode[b] = "sealed" => mode'[b] \in {"sealed","copied"}]_mode
NoParallel == ~(mode[0] = "copied" /\ mode[1] = "sealed")
NoSurvivor == ~(catalog = 1 /\ budget = 2 /\ term = 1 /\
                 (\E b \in B : live[b].pin = 0 /\ live[b].ver = 0))
=============================================================================
