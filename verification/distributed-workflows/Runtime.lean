import Kernel
import Adaptive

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

def agrees (frames : List (List (List Nat))) : Bool :=
  match frames with
  | [leases,barriers,turns,epochs,starts,replies,elastic,held,resize,small,large,pacing] =>
      leases == leaseFrames &&
      barriers == (List.range 5).map (fun n => barrierFrame ([2,0,3,1].take n)) &&
      turns.length == 9 && rotation [0,1,2] turns &&
      epochFrames epochs && starts == admissionFrames && replies == replyFrames &&
      elastic == handoff 0 && held == handoff 2 &&
      resize == (resizeFrames 1 2 1 ++ resizeFrames 2 1 3) &&
      small == reclaimFrames && large == small && pacing == pacingFrames
  | _ => false

end Bifrost.Runtime
