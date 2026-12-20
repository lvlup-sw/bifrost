import Kernel
import FiveWitness

namespace Bifrost.ArmCheck
open Kernel

-- This schedule fixes the real lock owners and sends the same five
-- ordinals before and after promotion. Compare BOTH branches and the ACK.
abbrev Frame := String × Nat × List Nat × List Nat × List Nat × Nat
abbrev State := Image × Barrier × Nat

def items (ids blocked : List Nat) : List Item :=
  let g : Guard := ⟨1,1,1,0,7⟩
  ids.map fun id =>
    (id, ⟨if id = 30 then .enqueue else .settle,g,g,
          !blocked.contains id,true,0,1,false⟩)

def responses (s : Image) : List Item → List Nat
  | [] => []
  | x::xs =>
    let code := if !x.2.locked then 2 else if (s x.1).isSome then 0 else 1
    code :: responses (put s x) xs

def lastWinner (ord : Nat) (before : Nat) : List Nat → Nat
  | [] => before
  | x :: xs => lastWinner (ord+1) (if x = 1 then ord else before) xs

def applyBatch (s : State) (xs : List Item) (keep : Bool) : State :=
  let z := transaction s.1 s.2.1 xs keep
  (z.1,z.2,if keep then lastWinner 1 s.2.2 (responses s.1 xs) else s.2.2)

def shape (s : State) :=
  [8,18,19,30].map (fun id => if (s.1 id).isSome then 1 else 0) ++
    [s.2.1.left,s.2.1.wakes,s.2.2]

def sample : List Frame :=
  let empty : State := (fun _ => none,⟨3,0⟩,0)
  let seed := items [8,18] []
  let base := applyBatch empty seed true
  let ids := [8,30,19,19,18]
  let batch := items ids [30]
  let resp := responses base.1 batch
  let settled := applyBatch base batch true
  let prior := shape base
  let after := shape settled
  [("seed",1,responses empty.1 seed,prior,prior,0),
   ("abort",1,resp,shape (applyBatch base batch false),prior,0),
   ("uncertain",1,resp,after,prior,0),
   ("old",2,ids.map (fun _ => 3),prior,prior,0),
   ("compete",2,responses base.1 (items ids ids),prior,prior,0),
   ("commit",2,resp,after,after,0),
   ("duplicate",2,responses settled.1 batch,shape (applyBatch settled batch true),after,1),
   ("rescan",2,[],after,after,1)]

set_option maxRecDepth 4096
set_option maxHeartbeats 4000000
theorem stable :
    let xs := items [8,30,19,19,18] [30]
    let base := applyBatch (fun _ => none,⟨3,0⟩,0) (items [8,18] []) true
    let installed := applyBatch base xs true
    shape installed = [1,1,1,0,0,1,3] ∧
    shape (applyBatch installed xs true) = shape installed := by decide +kernel


-- Relate the kernel projections to the very same reachable worlds used
-- for the safety theorem. The mixed batch is the local work paired with
-- target settlement. Its response is provisional until coverage.
open Five Five.Witness

def released : World :=
  {answeredWorld with published := fun e => e = reply 1 ∨ answeredWorld.published e}

theorem exposed : Reach released :=
  .next retry (.expose _ (reply 1) (List.mem_cons_self))

def corresponds (w : World) (f : Frame) :=
  let (_,term,_,_,peer,ack) := f
  term = w.db.owner+1 ∧
  (peer[5]? = some 1 ↔ result (w.db.phase 0) = some 7) ∧
  (ack = 1 ↔ w.published (reply 1))

-- The driver recorded the winning attempt and the simultaneous losing
-- retry separately. An open transaction still projects to the old cut.
def relates : List World → List Frame → Prop
  | [],[] => True
  | w::ws,f::fs => Reach w ∧ corresponds w f ∧ relates ws fs
  | _,_ => False

def paired (frames : List Frame) :=
  frames = sample ∧
  relates [working,working,speculative,promoted,promoted,
           answeredWorld,released,released] frames

theorem matched : paired sample := by
  refine ⟨rfl, started,?_,started,?_,staged,?_,lost,?_,lost,?_,
           retry,?_,exposed,?_,exposed,?_,True.intro⟩
  all_goals
    refine ⟨rfl,?_,?_⟩
    · decide +kernel
    · first | exact iff_of_false (by decide) (by intro h; exact h)
            | exact iff_of_true rfl (Or.inl rfl)

end Bifrost.ArmCheck
