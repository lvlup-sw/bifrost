import Authority
import Payload

namespace Bifrost.Persistence
open Locality Kernel Payload Prefix Authority

-- One invocation of the versioned entry point, with the server-resolved
-- immutable program, binding environment and locked row. The untrusted
-- fields are supplied, manifest and proposed. Reconciliation never rewrites
-- an existing receipt.
structure Request where
  program : Program
  index : Nat
  node : Node
  path : Path program index
  instruction : program.nodes[index]? = some node
  bindings : Bindings
  pinned : Cmd
  supplied : Cmd
  manifest : Manifest
  proposed : Delta
  current : Guard
  locked : Bool
  sample : Nat
  expiry : Nat

def guard (c : Cmd) : Guard := ⟨c.epoch,c.term,c.gen,c.rev,c.nonce⟩

def input (r : Request) : Input :=
  ⟨r.node.op,r.current,guard r.supplied,r.locked,
   authorize r.program r.manifest r.bindings r.pinned.scope r.index r.pinned.logical r.proposed,
   r.sample,r.expiry,false⟩

abbrev Receipt := List Row

def install (r : Request) (prior : Option Receipt) : Option Receipt :=
  if prior.isSome then prior
  else if r.supplied = r.pinned then
    match applyRow (input r) with
    | .accepted _ => some (materialize r.supplied r.node.op)
    | _ => none
  else none

theorem accepted {r bytes} (h : install r none = some bytes) :
    r.supplied = r.pinned ∧ r.locked = true ∧ guard r.pinned = r.current ∧
    r.sample < r.expiry ∧ r.proposed = plan r.node r.pinned.logical ∧
    (∀ a ∈ obligations r.node, r.bindings a.2 = some r.pinned.scope) ∧
    bytes = reference r.pinned r.node.op := by
  by_cases eq : r.supplied = r.pinned
  · cases a : applyRow (input r) with
    | accepted w =>
      obtain ⟨locked,auth,current,time,_,_⟩ := guarded.mp a
      simp only [input,authorize,Bool.and_eq_true,decide_eq_true_eq,r.instruction,
                 Option.map_some] at auth
      simp only [input,eq] at current
      refine ⟨eq,locked,current,time,Option.some.inj auth.2.symm,localized auth.1 r.path r.instruction,?_⟩
      simpa [install,a,eq,full] using h.symm
    | _ => simp [install,eq,a] at h
  · simp [install,eq] at h

-- Project the journal onto one immutable command key. Unrelated atoms
-- and rollbacks decode to none. Late or conflicting trials leave an
-- existing result untouched. One decoder must be used across replicas.
abbrev Decode := Nat → Option Request
def advance (d : Decode) (s : Option Receipt) (a : Nat) : Option Receipt :=
  match d a with
  | some r => install r s
  | none => s

def read (d : Decode) (log : List Nat) := log.foldl (advance d) none

theorem intact {d xs ys bytes} (pre : xs <+: ys) (known : read d xs = some bytes) :
    read d ys = some bytes := by
  obtain ⟨tail,rfl⟩ := pre
  unfold read at *
  rw [List.foldl_append,known]
  induction tail with
  | nil => rfl
  | cons x rest ih =>
    have keep : advance d (some bytes) x = some bytes := by
      cases h : d x <;> simp [advance,h,install]
    simpa only [List.foldl_cons,keep] using ih

theorem cameFrom {d : Decode} {xs : List Nat} {bytes}
    (known : read d xs = some bytes) :
    ∃ atom ∈ xs, ∃ r, d atom = some r ∧ install r none = some bytes := by
  induction xs with
  | nil => contradiction
  | cons a rest ih =>
    unfold read at known
    rw [List.foldl_cons] at known
    cases h : advance d none a with
    | none =>
      rw [h] at known
      obtain ⟨x,mem,why⟩ := ih known
      exact ⟨x,List.mem_cons_of_mem _ mem,why⟩
    | some rows =>
      have same : rows = bytes := by
        have q : read d ([a] ++ rest) = some rows :=
          intact (List.prefix_append _ _) h
        exact Option.some.inj (q.symm.trans known)
      subst rows
      cases e : d a with
      | none => simp [advance,e] at h
      | some r => exact ⟨a,by simp,r,e,by simpa [advance,e] using h⟩

theorem protectedPayload {f g site d bytes} (safe : Good f) (hist : Run f g)
    (release : read d (f site).confirmed = some bytes) :
    read d (g site).wal = some bytes ∧ read d (g site).flushed = some bytes ∧
    ∃ a ∈ (f site).confirmed, ∃ r, d a = some r ∧
      r.supplied = r.pinned ∧ guard r.pinned = r.current ∧ r.sample < r.expiry ∧
      (∀ k ∈ obligations r.node, r.bindings k.2 = some r.pinned.scope) ∧
      bytes = reference r.pinned r.node.op := by
  obtain ⟨a,mem,r,atAtom,ok⟩ := cameFrom release
  obtain ⟨eq,_,ticket,time,_,localFacts,fullRow⟩ := accepted ok
  obtain ⟨invs,prefixes⟩ := across safe hist
  have peer := (prefixes site).1.trans (invs site).covered
  exact ⟨intact (peer.trans (invs site).lineage) release, intact peer release,
         a,mem,r,atAtom,eq,ticket,time,localFacts,fullRow⟩

end Bifrost.Persistence
