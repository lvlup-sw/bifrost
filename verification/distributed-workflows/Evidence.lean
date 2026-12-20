import Kernel
import Prefix

namespace Bifrost.Evidence
open Kernel Locality Prefix

def ops : List Op := [.rotate,.transfer,.enqueue,.carrier,.due,.waitInput,.fork,.settle,
  .compensate,.rollback,.finish,.emit,.request,.reply,.resumeCall,.late,.review]

def expected := ops.zipIdx.map fun (o,i) =>
  let w := spec o
  [i+1,w.slot,w.work,w.outbox,w.ledger]

abbrev Frame := List Nat × List Nat × Nat × List Nat × Nat × Nat
def arms (s : Image) (b : Barrier) : List Frame → Bool
  | [] => b.left == 0 && b.wakes == 1
  | (ids,eligible,keep,rows,left,wakes) :: rest =>
    let guard : Guard := ⟨1,1,1,0,7⟩
    let xs : List Item := ids.map fun id =>
      (id, ⟨.settle, guard, guard, eligible.contains id, true, 0, 1, false⟩)
    let z := transaction s b xs (keep == 1)
    ([8,18,19].filter (fun i => (z.1 i).isSome)) == rows &&
      z.2 == Barrier.mk left wakes && arms z.1 z.2 rest

-- Projection of the observed HA schedule. 1/3 are acknowledged writes,
-- 2/4 canceled waits with disconnected peers, 5 a fresh marker after
-- stop, replace and reseed. The observer exposes the complete covered log.
abbrev Sample := Nat × Nat × List Nat × List Nat × List Nat
def transition (s : Store) (event : Nat) : Store :=
  if event = 2 ∨ event = 4 then {s with wal := s.wal ++ [event]}
  else
    let after : Store := if event = 5 then
      {s with primary := s.standby, standby := s.primary, term := s.term+1,
              live := fun i => (s.live i ∧ i ≠ s.primary) ∨ i = s.standby, wal := s.flushed}
      else s
    let log := after.wal ++ [event]
    {after with wal := log, flushed := log, confirmed := log}

inductive Chain (s : Store) : Store → Prop where
  | begin : Chain s s
  | more {u v} : Chain s u → Step u v → Chain s v

theorem matchesSteps (s : Store) (ok : Safe s) (up : s.live s.primary) (e : Nat) :
    Chain s (transition s e) := by
  unfold transition
  split
  · exact .more .begin (.append s s.primary s.term e ⟨up,rfl⟩)
  · by_cases h : e = 5
    · subst e
      have stopped := Step.stop s
      have swap := Step.replace s.standby s.term s.primary
        (fun h => h.2 rfl) rfl rfl (Ne.symm ok.distinct)
        (s := {s with live := fun i => s.live i ∧ i ≠ s.primary})
      exact .more (.more (.more .begin stopped) swap)
        (.cover _ s.standby (s.term+1) 5 ⟨Or.inr rfl,rfl⟩)
    · simp only [h, ↓reduceIte]
      exact .more .begin (.cover s s.primary s.term e ⟨up,rfl⟩)


def trace (ctrl cell : Store) : List Sample → Bool
  | [] => ctrl.confirmed == [1,2,3,5] && cell.confirmed == [1,2,3,5]
  | (site,event,wal,peer,released) :: rest =>
    let t := transition (if site = 0 then ctrl else cell) event
    t.wal == wal && t.flushed == peer && t.confirmed == released &&
      (if site = 0 then trace t cell rest else trace ctrl t rest)

def valid (matrix : List (List Nat)) (frames : List Frame) (samples : List Sample) : Bool :=
  matrix == expected && frames.length == 4 && arms (fun _ => none) ⟨3,0⟩ frames &&
    samples.map (fun x => (x.1,x.2.1)) ==
      [(0,1),(0,2),(0,3),(1,1),(1,2),(1,3),(0,4),(1,4),(0,5),(1,5)] &&
    trace start start samples

end Bifrost.Evidence
