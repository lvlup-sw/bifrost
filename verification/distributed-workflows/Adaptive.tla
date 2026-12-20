--------------------------- MODULE Adaptive ---------------------------
EXTENDS Integers
CONSTANT Fault
Min(a,b) == IF a < b THEN a ELSE b
Max(a,b) == IF a > b THEN a ELSE b
\* Four drain slots, six admission slots (two reserved for recovery).
\* n,r include in-flight requests. One durable lane and one outstanding
\* transaction. Ordinary classes rotate, the recovery head is independent.
VARIABLES n,r,age,quiet,target,phase,x,y,turn,revision,prior,base,received,epoch
input == <<n,r>>
timer == <<age,quiet,target>>
batch == <<x,y,prior,base>>
store == <<turn,revision,received>>
vars == <<input,timer,phase,batch,store,epoch>>
Init ==
    /\ n = 1 /\ r = 0 /\ age = 0 /\ quiet = FALSE /\ target = 4
    /\ phase = "fill" /\ x = 0 /\ y = 0 /\ prior = 0 /\ base = 0
    /\ turn = 0 /\ revision = 0 /\ received = FALSE /\ epoch = 0

\* Ordinary arrivals cannot take the last two publication slots.
Arrive ==
    /\ \/ /\ n < (IF Fault = "Steal" THEN 6-r ELSE 4)
          /\ n' = n+1 /\ r' = r
       \/ /\ r < 2 /\ n+r < 6 /\ r' = r+1 /\ n' = n
    /\ quiet' = FALSE
    /\ UNCHANGED <<age,target,phase,batch,store,epoch>>
Due == n+r > 0 /\ (n+r >= target \/ quiet \/ age >= 2 \/ (r > 0 /\ age >= 1))
Tick ==
    /\ phase = "fill" /\ n+r > 0 /\ (~Due \/ Fault = "Overwait")
    /\ age' = Min(3,age+1) /\ quiet' \in BOOLEAN
    /\ UNCHANGED <<input,target,phase,batch,store,epoch>>
Normal == Min(n,4-Min(r,1))
Repair == Min(r,4-Normal)
Take ==
    /\ phase = "fill" /\ Due
    /\ (Fault # "WaitFull" \/ n+r >= target)
    /\ x' = IF Fault = "AllRepair" /\ r > 0 THEN 0 ELSE Normal
    /\ y' = IF Fault = "NoReserve" THEN 0 ELSE Repair
    /\ phase' = "tx" /\ prior' = turn /\ base' = revision
    /\ turn' = IF Fault = "Tentative" THEN (turn+x')%2 ELSE turn
    /\ UNCHANGED <<input,timer,revision,received,epoch>>
\* Revision parity models one outstanding compare-and-set. The real
\* version is monotone and never reused (Adaptive.lean).
Commit ==
    /\ phase \in {"tx","retry"} /\ revision = base /\ ~received
    /\ phase' = "ack" /\ received' = TRUE /\ revision' = 1-base
    /\ turn' = CASE Fault = "SplitCursor" -> turn
                   [] Fault = "RotateRepair" /\ x = 0 -> 1-prior
                   [] OTHER -> (prior+x)%2
    /\ UNCHANGED <<input,timer,batch,epoch>>
Fail ==
    /\ phase \in {"tx","retry","ack"} /\ phase' = "down"
    /\ UNCHANGED <<input,timer,batch,store,epoch>>
\* Abstract the fenced promotion from Continuity. The promoted prefix
\* decides whether to retry the batch or complete its waiting callers.
Recover ==
    /\ phase = "down" /\ epoch' = Min(2,epoch+1)
    /\ phase' = IF received /\ Fault # "Repeat" THEN "ack" ELSE "retry"
    /\ turn' = IF Fault = "Forget" THEN 0 ELSE turn
    /\ UNCHANGED <<input,timer,batch,revision,received>>
Publish ==
    /\ (phase = "ack" \/ (Fault = "EarlyAck" /\ phase = "tx"))
    /\ phase' = "fill" /\ received' = FALSE
    /\ n' \in {n-x,Max(1,n-x)} /\ r' = r-y
    /\ age' = 0 /\ quiet' = FALSE
    /\ target' = IF Fault = "WrongTarget" THEN 4 ELSE Min(4,Max(2,2*(x+y)))
    /\ x' = 0 /\ y' = 0 /\ prior' = turn /\ base' = revision
    /\ UNCHANGED <<turn,revision,epoch>>

Next == Arrive \/ Tick \/ Take \/ Commit \/ Fail \/ Recover \/ Publish
Spec == Init /\ [][Next]_vars
Intake == n \in 0..4 /\ r \in 0..2
Capacity == x <= n /\ y <= r /\ x+y <= 4 /\ target \in 2..4
Durable ==
    /\ (phase = "ack" => received)
    /\ (phase \in {"tx","retry"} => ~received)
    /\ (phase = "fill" => ~received /\ x+y = 0)
    /\ revision = (IF received THEN 1-base ELSE base)
    /\ turn = (IF received THEN (prior+x)%2 ELSE prior)
Stops == [][~Due \/ phase # "fill" \/ age' <= age]_age
Both == [][phase # "fill" \/ phase' # "tx" \/
          (x' >= Min(n,1) /\ y' >= Min(1,r) /\ x'+y' = Min(4,n+r))]_phase
AfterCommit == [][phase' # "fill" \/ (phase = "ack" /\ received)]_phase
Adapts == [][phase' # "fill" \/ target' = Min(4,Max(2,2*(x+y)))]_phase

\* Assume service can resume and eventually get past disruptions, with
\* no fairness assumption for an individual class or for arrival.
Fair == Spec /\ WF_vars(Tick) /\ WF_vars(Take) /\ WF_vars(Recover)
             /\ SF_vars(Commit) /\ SF_vars(Publish)
Progress ==
    /\ (phase # "fill" ~> phase = "fill")
    /\ (n > 0 ~> phase = "ack" /\ x > 0)
    /\ (r > 0 ~> phase = "ack" /\ y > 0)
    /\ ([]<>(n > 0) => \A i \in 0..1 : []<> <<Publish /\ x > 0 /\ (prior = i \/ x > 1)>>_vars)
NoRecoveryOnly == ~(phase = "ack" /\ x = 0 /\ y > 0 /\ prior = 1 /\ turn = 1)
NoUrgent == ~(phase = "fill" /\ r > 0 /\ age = 1 /\ ~quiet /\ n+r < target)
NoRetry == ~(epoch = 2 /\ phase = "retry" /\ x = 3 /\ y = 1 /\ target = 2)
NoSuppressed == ~(phase = "down" /\ received /\ turn # prior /\ y > 0)
======================================================================
