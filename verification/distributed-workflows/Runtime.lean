import Kernel
import Adaptive
import Suspension

namespace Bifrost.Runtime
open Kernel

-- Lease IDs are renamed in claim order. Expiry is projected to the side of
-- the strict cutoff in this controlled schedule, never to caller wall time.
def item (id owner presented live : Nat) (op : Locality.Op) : Item :=
  (id, ⟨op, ⟨1,1,1,0,owner⟩, ⟨1,1,1,0,presented⟩, true, true, 0, live, false⟩)

def leaseFrames : List (List Nat) :=
  let empty : Image := fun _ => none
  let complete (s : Image) (owner presented live : Nat) (commit : Bool) :=
    (transaction s ⟨0,0⟩ [item 0 owner presented live .finish] commit).1
  let view (s : Image) (owner live : Nat) :=
    if (s 0).isSome then [0,0,1,1,0] else [owner,live,0,0,1]
  let late := complete empty 1 1 0 true
  let stale := complete late 2 1 1 true
  let abort := complete stale 2 2 1 false
  let done := complete abort 2 2 1 true
  [view empty 1 0, view late 1 0, view late 2 1, view stale 2 1,
   view abort 2 1, view done 0 0, view (complete done 2 2 1 true) 0 0]

def barrierFrame (ids : List Nat) : List Nat :=
  let (s,b) := transaction (fun _ => none) ⟨4,0⟩ (ids.map fun i => item i 1 1 1 .settle) true
  b.left :: b.wakes :: (List.range 4).filter (fun i => (s i).isSome)

-- All three classes stay ready. The pre-list of Step.serve must be empty.
def rotation : List Nat → List (List Nat) → Bool
  | _, [] => true
  | head :: tail, [winner,used,free] :: rest =>
      winner == head && used == 1 && free == 0 && rotation (tail ++ [head]) rest
  | _, _ => false

theorem readyTurn {s : Continuity.State} {i peer winner used free : Nat} {rest : List Nat}
    {observed : List (List Nat)}
    (ok : rotation (i :: rest) ([winner,used,free] :: observed) = true)
    (up : s.writer = some s.home) (live : s.reachable s.home) (sync : s.reachable peer)
    (other : peer ≠ s.home) (order : s.durable.order = i :: rest) :
    Continuity.Step s (fun _ => True) (some winner)
      (Continuity.advance s winner peer [] (rest ++ [winner])) := by
  have eq : winner = i := by
    simp [rotation] at ok
    grind
  subst winner
  simpa using Continuity.Step.serve s (fun _ => True) i peer s.term [] [] rest up rfl live sync other order (by simp) trivial

-- Project the delivered epoch for each effect to a ticket on an open row.
def epochFrames : List (List Nat) → Bool
  | [[old, fresh, peer, renewals], sent] =>
    old == 1 && fresh == old+1 && peer == fresh && renewals == 1 && sent.length == 40 &&
    sent.zipIdx.all fun (ticket, i) =>
      Shared.accepts (if i < 20 then old else fresh) ⟨1,1,true,0⟩ ⟨i,ticket,1,1⟩
  | _ => false

-- A repeated proposal and a conflicting pin cannot add a second receipt.
def receipts (ids : List (Nat × Nat)) : Nat :=
  let start : Shared.Rows := fun _ => ⟨1,1,true,0⟩
  let rows := Shared.combine 1 start (ids.map fun (i,pin) => ⟨i,1,1,pin⟩)
  (rows 0).receipts + (rows 1).receipts

def admissionFrames := [[], [(0,1),(0,1)], [(0,1),(0,1),(0,2)]].map fun ids =>
  let n := receipts ids
  [1-n,n,n,n]

def replyFrames := [1,2,3,5].map fun k =>
  let n := receipts ([(0,1),(0,1),(1,1),(1,1),(1,2)].take k)
  [n,n]

-- All leases in this schedule are local. Only a drained pool can change revision.
def resizeFrames (rev cap next : Nat) : List (List Nat) :=
  let batches := (List.range ((3+cap-1)/cap)).flatMap fun i =>
    let left := 3-i*cap
    let n := Adaptive.ordinary cap 0 left 0
    [[rev,cap,n,left-n], [rev,cap,0,left-n]]
  [[rev,cap,0,3]] ++ batches ++ [[rev+1,next,0,0]]

def handoff (reserved : Nat) :=
  let initially := Adaptive.ordinary 10 reserved 14 reserved
  let full := [initially, reserved, 0]
  [[initially,0,0], full, if reserved == 0 then [8,2,0] else [7,2,1], [7,2,1], [7,2,1]]

-- Two expired carriers are reclaimed in work order. The live third
-- carrier must still occupy its slot when the next page is empty.
def reclaimFrames :=
  let pages := [0,1].map fun i =>
    let done := (List.range (i+1)).map fun k => item k 2 2 1 .finish
    let (s,_) := transaction (fun _ => none) ⟨0,0⟩ done true
    [i, ((List.range 3).filter fun k => (s k).isNone).length]
  pages ++ [[0,1]]

-- The local lane has no class age policy. Hold ages below their thresholds
-- and fix the target at the hard cap to compare only the three shared guards.
def pace (depth elapsed idle : Nat) : List Nat :=
  let s : Adaptive.Sample := ⟨depth,elapsed,idle,0,0⟩
  let wait := Adaptive.Wait 128 128 0 1000 50 1 1 s
  letI : Decidable wait := by unfold wait Adaptive.Wait; infer_instance
  [depth,elapsed,idle,if wait then 0 else 1]

def pacingFrames :=
  [pace 1 49 49, pace 1 50 50, pace 127 999 0, pace 128 999 0,
   pace 2 1000 0, pace 2 1001 1, [0,1,4,127,128,128]]

def adaptiveProbe (depth elapsed quiet ordAge recAge : Nat) : List Nat :=
  let s : Adaptive.Sample := ⟨depth,elapsed,quiet,ordAge,recAge⟩
  let wait := Adaptive.Wait 128 4 8 1000 50 600 200 s
  letI : Decidable wait := by unfold wait Adaptive.Wait Adaptive.target; infer_instance
  [depth,elapsed,quiet,ordAge,recAge,if wait then 0 else 1]

def adaptiveR14Frames : List (List Nat) :=
  [adaptiveProbe 15 10 10 10 10, adaptiveProbe 16 10 10 10 10, adaptiveProbe 17 10 10 10 10,
   adaptiveProbe 2 999 0 100 50, adaptiveProbe 2 1000 0 100 50, adaptiveProbe 2 1001 0 100 50,
   adaptiveProbe 2 49 49 49 49, adaptiveProbe 2 50 50 50 50, adaptiveProbe 2 51 51 51 51,
   adaptiveProbe 2 100 0 599 10, adaptiveProbe 2 100 0 600 10, adaptiveProbe 2 100 0 601 10,
   adaptiveProbe 2 100 0 100 199, adaptiveProbe 2 100 0 100 200, adaptiveProbe 2 100 0 100 201,
   [Adaptive.target 128 4 0, Adaptive.target 128 4 3, Adaptive.target 128 4 4,
    Adaptive.target 128 4 32, Adaptive.target 128 4 64, 2]]

def recoveryFloorR14Ok (rows : List (List Nat)) : Bool :=
  rows.length == 4 &&
  rows.all fun row =>
    match row with
    | [cap, floor, ordAvail, recAvail, ordTake, recTake, cursorOk] =>
        floor > 0 && floor < cap &&
        ordTake == Adaptive.ordinary cap floor ordAvail recAvail &&
        recTake == Adaptive.repairs cap floor ordAvail recAvail &&
        cursorOk == 1
    | _ => false

def escrowR14Ok (rows : List (List Nat)) : Bool :=
  rows.length == 8 &&
  rows.all (fun row =>
    match row with
    | [total, free, granted, transit, budV, protV, consV] =>
        free + granted + transit == total && budV == 0 && protV == 0 && consV == 0
    | _ => false) &&
  match rows with
  | [r0, _, r2, _, _, r5, r6, _] =>
      (match r0, r2, r5, r6 with
       | [t0,_,_,_,_,_,_], [_,_,_,tr2,_,_,_], [t5,_,_,_,_,_,_], [t6,_,_,_,_,_,_] =>
           t0 == 6 && tr2 == 1 && t5 == 4 && t6 == 5
       | _, _, _, _ => false)
  | _ => false

def crossDomainR14Ok (rows : List (List Nat)) : Bool :=
  rows == [[0,0,0,1], [1,0,1,1], [1,1,1,1], [1,1,1,0]]

def bucketMoveR14Ok (rows : List (List Nat)) : Bool :=
  rows == [[1,0,1,0,2,2], [1,2,0,0,2,2], [1,3,0,0,2,2], [2,4,0,0,2,2], [2,0,0,1,3,0]]

-- Four storage times (queue, run lease and both message clocks) followed
-- by slot present, running, matching identity and same-service bits.
-- 0 denotes absent, 1 due, 2 soon, 3 distant. Include rollback and cleanup.
def wakeFrames : List (List Nat) :=
  [[0,0,0,0,0,0,0,0],[0,0,0,0,0,0,0,0],[1,0,0,0,0,1,0,1],[3,0,0,0,0,1,0,1],
   [1,0,0,0,0,1,0,1],[0,2,0,0,1,1,1,1],[0,2,1,3,1,1,1,1],[0,2,1,0,1,1,1,1],
   [0,2,3,2,1,1,1,1],[0,1,3,2,1,1,1,1],[0,2,0,0,1,1,1,0],[0,2,0,0,1,1,0,0],
   [0,0,0,0,1,1,1,1],[0,2,0,0,1,0,1,1],[0,0,0,0,1,0,0,0],[0,0,0,0,0,0,0,0]]

def wakeFrame : List Nat → List Nat
  | [queued,leased,available,held,slot,running,matched,owned] =>
    let times := [queued,max available held]
    let expiry := if leased == 0 then none else some leased
    let duties := if slot == 1 then
        Suspension.slotDuties 1 (running == 1 && matched == 1) (owned == 1) expiry
      else []
    let plan := Suspension.read 1 (duties ++ ((times.filter (· != 0)).map Suspension.Duty.due))
    let observed := match plan with
      | .unavailable => 4
      | .idle => 0
      | .ready => 1
      | .scheduled deadline => deadline
    [queued,leased,available,held,observed,slot,running,matched,owned]
  | _ => []

-- A timer commits at revision two. A hard process exit changes no row.
-- A later probe sees it due, then two probes see one settled continuation.
def coldFrame (deadline resumes : Nat) : List Nat :=
  let live := if resumes == 0 then 1 else 0
  let duties := if live == 1 then [Suspension.Duty.due deadline] else []
  let wake := match Suspension.read 1 duties with
    | .unavailable => 4
    | .idle => 0
    | .ready => 1
    | .scheduled n => n
  [live,live,wake,2 + resumes,resumes]

-- Independent projection of the script in the SDK fixture. Losing a
-- PostgreSQL response changes neither the logical commit nor the pending
-- copy. Only an acknowledgement can remove the pending copy.
def controllerFrame (starts pending acknowledgements forwards phase alarm : Nat) : List Nat :=
  [starts, if phase == 0 then 0 else 1, pending, acknowledgements, forwards,
   min forwards 1, phase, alarm]

def controllerFrames : List (List Nat) :=
  let replayed := controllerFrame 2 0 1 2 2 0
  let exited := controllerFrame 2 0 1 2 0 0
  [controllerFrame 0 0 0 0 0 5000, controllerFrame 1 0 0 0 2 0,
   controllerFrame 1 0 0 0 3 20000, controllerFrame 1 1 0 0 3 1,
   controllerFrame 1 1 0 0 3 1 ++ [1,0,0],
   controllerFrame 1 1 0 0 0 1, controllerFrame 1 1 0 0 0 1000,
   controllerFrame 2 1 0 1 2 2000, replayed, replayed, controllerFrame 2 0 1 2 3 0,
   exited, exited]

-- The first two items share an occurrence and have distinct stable keys.
-- A reservation is visible even if a response is lost. A receipt needs
-- the same live authority and a pending case. Repeat sends are disabled.
def effectFrame (matched live sends receipts : Nat) (pending observe : Bool) : List Nat :=
  let r := (item 0 1 matched live .settle).2
  let prior := if pending then Suspension.Effect.uncertain else Suspension.Effect.fresh
  let granted := !observe && Suspension.permit r true prior false
  let recorded := observe && pending && (match applyRow r with
    | .accepted _ => true
    | _ => false)
  let total := sends + granted.toNat
  [matched,live,granted.toNat,recorded.toNat,total,total,receipts + recorded.toNat]

def effectFrames : List (List Nat) :=
  [effectFrame 0 1 0 0 false false, effectFrame 1 1 0 0 false false,
   effectFrame 1 1 1 0 true false, effectFrame 1 1 1 0 false false,
   effectFrame 1 1 2 0 true true, effectFrame 1 0 2 1 false false,
   effectFrame 1 0 2 1 true true]

-- Each input is pending capacity, pool slots, tenant cap, observed slots
-- and observed slots of the requesting tenant. The last two fields record
-- the actual primary wake result and the number of granted leases.
def executionFrame (pending slots perTenant used owned : Nat) : List Nat :=
  let ready := if Suspension.room slots perTenant used owned then 1 else 0
  let grant := if used + 1 ≤ slots ∧ owned + 1 ≤ perTenant then 1 else 0
  [pending,slots,perTenant,used,owned,ready,grant]

def executionFrames : List (List Nat) :=
  [executionFrame 128 1 1 1 0, executionFrame 128 2 1 1 1, executionFrame 128 2 1 1 0,
   executionFrame 1 2 2 1 1, executionFrame 1 3 2 1 1]

def switchFrames : List (List Nat) :=
  let refused := (Suspension.afterSwitch true true (some 0) 1).isNone
  let remaining := (Suspension.afterSwitch false true none 1).getD 1
  [[if refused then 1 else 0,1,1,1],[remaining,if remaining = 0 then 1 else 0,0,0]]

def sweepFrame (stop : Bool) : List Nat :=
  let early := Suspension.wakeOwner none
  let owner := Suspension.wakeOwner (some stop)
  [(early != .waiting).toNat, (owner == .localOwner).toNat, (owner == .transferred).toNat]

def checkpointFrame (onRun : Bool) : List Nat :=
  let duties := Suspension.checkpointDuties onRun (!onRun) false 0 375
  let deadline := (Suspension.earliest duties).getD 0
  let fresh := Suspension.read 0 duties
  let due := Suspension.read 1000 duties
  let settled := Suspension.read 1000 (Suspension.checkpointDuties false false false 0 375)
  [onRun.toNat,375,deadline,(fresh == .scheduled 375).toNat,(fresh == .ready).toNat,
   (due == .ready).toNat,(due == .ready).toNat,(settled == .idle).toNat,(settled == .ready).toNat]

def callbackFrame : List Nat :=
  let gated := [Suspension.Callback.enter,.close].foldl Suspension.callback ⟨false,0,0⟩
  let late := Suspension.callback gated .enter
  let final := Suspension.callback late .commit
  [gated.permits,(Suspension.ledger gated).isSome.toNat,(late == gated).toNat,final.permits,
   (Suspension.ledger final == some 1).toNat]

def agrees (frames : List (List (List Nat))) : Bool :=
  match frames with
  | [leases,barriers,turns,epochs,starts,replies,elastic,held,resize,small,large,pacing,
     adaptiveR14,recoveryFloorR14,escrowR14,crossDomainR14,bucketMoveR14,wakes,cold,controller,effects,
     execution,switchover,sweeps,checkpoints,callbacks] =>
      leases == leaseFrames &&
      barriers == (List.range 5).map (fun n => barrierFrame ([2,0,3,1].take n)) &&
      turns.length == 9 && rotation [0,1,2] turns &&
      epochFrames epochs && starts == admissionFrames && replies == replyFrames &&
      elastic == handoff 0 && held == handoff 2 &&
      resize == (resizeFrames 1 2 1 ++ resizeFrames 2 1 3) &&
      small == reclaimFrames && large == small && pacing == pacingFrames &&
      adaptiveR14 == adaptiveR14Frames &&
      recoveryFloorR14Ok recoveryFloorR14 &&
      escrowR14Ok escrowR14 &&
      crossDomainR14Ok crossDomainR14 &&
      bucketMoveR14Ok bucketMoveR14 && wakes == wakeFrames.map wakeFrame &&
      effects == effectFrames && controller == controllerFrames &&
      execution == executionFrames && switchover == switchFrames &&
      sweeps == [sweepFrame false,sweepFrame true] &&
      checkpoints == [checkpointFrame true,checkpointFrame false] &&
      callbacks == List.replicate 4 callbackFrame &&
      cold == [coldFrame 3 0,coldFrame 3 0,coldFrame 1 0,coldFrame 0 1,coldFrame 0 1]
  | _ => false

end Bifrost.Runtime
