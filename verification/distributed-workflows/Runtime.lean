import Kernel
import Continuity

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

def agrees (frames : List (List (List Nat))) : Bool :=
  match frames with
  | [leases,barriers,turns] =>
      leases == leaseFrames &&
      barriers == (List.range 5).map (fun n => barrierFrame ([2,0,3,1].take n)) &&
      turns.length == 9 && rotation [0,1,2] turns
  | _ => false

end Bifrost.Runtime
