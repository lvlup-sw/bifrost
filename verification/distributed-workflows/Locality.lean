import Std

namespace Bifrost.Locality

-- Closed fragment of decoded, pinned IR. A selector indexes the kernel's
-- canonical bindings. Aliases can share a value. none is unresolved.
inductive Op where
  | rotate | transfer | enqueue | carrier | due | waitInput | fork | settle
  | compensate | rollback | finish | emit | request | reply | resumeCall | late | review
  deriving DecidableEq, Repr

inductive Fact where
  | generation | absence | ownership | revision | history | lease | clock | budget
  | ordered | intent | timer | signal | child | barrier | ledger | unique | business
  | inbox | outbox | receipt | recovery | pin
  deriving DecidableEq, Repr

open Fact
abbrev Need := Fact × Nat
structure Node where
  op : Op
  key : Nat
  aux : Nat
  predicates : List Need
  successors : List Nat
  contract : Option Nat
  deriving DecidableEq

-- Rebuild implicit negative predicates and dependent writes from the opcode.
def implicitFacts : Op → List Fact
  | .rotate | .transfer => [lease, budget]
  | .enqueue => [ordered, budget]
  | .carrier => [intent, budget]
  | .due => [timer]
  | .waitInput => [signal, timer]
  | .fork => [child, absence, barrier, ordered]
  | .settle => [child, barrier, ordered]
  | .compensate | .rollback => [ledger, ordered]
  | .finish => [receipt]
  | .emit => [unique, outbox]
  | .request => [outbox, signal]
  | .reply => [inbox, outbox]
  | .resumeCall => [inbox, signal, ordered]
  | .late => [inbox, receipt]
  | .review => [recovery, receipt]

def needs (n : Node) : List Need :=
  [generation, absence, ownership, revision, history, lease, clock, budget,
   recovery, pin, receipt].map (·, n.key) ++
  (implicitFacts n.op).map (·, n.aux) ++ n.predicates

structure Program where
  nodes : List Node
  version : Nat
  digest : Nat
  rank : Nat
  targets : List Nat

-- Target ranks are assigned by the publisher across the pinned closure.
def protocol (p : Program) (n : Node) : Bool :=
  match n.op, n.contract with
  | .request, some t => p.targets.contains t && decide (t < p.rank)
  | .request, none => false
  | _, none => true
  | _, some _ => false

abbrev Manifest := Nat × Nat × List (List Need × List Nat × Option Nat × Op)
def rebuild (p : Program) : Manifest :=
  (p.version, p.digest, p.nodes.map fun n => (needs n, n.successors, n.contract, n.op))

abbrev Bindings := Nat → Option Nat
def guards (b : Bindings) (home : Nat) (n : Node) : Bool :=
  (needs n).all fun f => b f.2 == some home

-- Conservatively check every node, even dead code. Root zero must exist.
def check (p : Program) (m : Manifest) (b : Bindings) (home : Nat) : Bool :=
  ((decide (p.version = 5) && !p.nodes.isEmpty) && (m == rebuild p)) &&
    p.nodes.all fun n => protocol p n && guards b home n &&
      n.successors.all fun i => decide (i < p.nodes.length)

inductive Path (p : Program) : Nat → Prop where
  | root : Path p 0
  | next {i n j} : Path p i → p.nodes[i]? = some n → j ∈ n.successors → Path p j

def Local (p : Program) (b : Bindings) (home : Nat) (n : Node) :=
  protocol p n = true ∧ ∀ f ∈ needs n, b f.2 = some home

theorem closed {p m b d i} (ok : check p m b d = true) (path : Path p i) :
    ∃ n, p.nodes[i]? = some n ∧ Local p b d n := by
  simp only [check, Bool.and_eq_true, decide_eq_true_eq, List.all_eq_true,
             guards, beq_iff_eq] at ok
  have bound : i < p.nodes.length := by
    induction path with
    | root => exact List.length_pos_iff.mpr (by intro h; have := ok.1.1.2; simp [h] at this)
    | next _ atNode edge _ => exact (ok.2 _ (List.mem_of_getElem? atNode)).2 _ edge
  exact ⟨_, List.getElem?_eq_getElem bound, (ok.2 _ (List.getElem_mem bound)).1⟩

-- The planner emits one typed delta from recorded logical facts. Wall time,
-- installation epochs and connections are absent from the plan.
structure Delta where
  op : Op
  facts : List Need
  logical : Nat
  remote : Option Nat
  deriving DecidableEq

def plan (n : Node) (tick : Nat) : Delta := ⟨n.op, needs n, tick, n.contract⟩

def authorize (p : Program) (m : Manifest) (b : Bindings) (d i tick : Nat) (x : Delta) :=
  check p m b d && decide ((p.nodes[i]?.map (plan · tick)) = some x)

theorem sound {p m b d i tick x} (path : Path p i)
    (ok : authorize p m b d i tick x = true) :
    m = rebuild p ∧ x.logical = tick ∧ (∀ f ∈ x.facts, b f.2 = some d) ∧
    (∀ t, x.remote = some t → x.op = .request ∧ t ∈ p.targets ∧ t < p.rank) := by
  simp only [authorize, Bool.and_eq_true, decide_eq_true_eq] at ok
  obtain ⟨n, atNode, proto, localFacts⟩ := closed ok.1 path
  have same := ok.2
  simp [atNode] at same
  subst x
  have cert := ok.1
  simp only [check, Bool.and_eq_true, beq_iff_eq] at cert
  refine ⟨cert.1.2, rfl, localFacts, ?_⟩
  intro t eq
  change n.contract = some t at eq
  cases h : n.op <;> simp [protocol, h, eq, plan] at proto ⊢
  exact proto

theorem deterministic {p m b d i tick x y}
    (a : authorize p m b d i tick x = true) (c : authorize p m b d i tick y = true) :
    x = y := by
  simp only [authorize, Bool.and_eq_true, decide_eq_true_eq] at a c
  exact Option.some.inj (a.2.symm.trans c.2)

end Bifrost.Locality

namespace Bifrost.Locality.Fixtures

-- A cycle through a fork and a cancellation path. Selector 2 aliases
-- selector 1, 3 is a different home, and 4 has no binding.
def bindings : Bindings
  | 1 | 2 => some 10
  | 3 => some 11
  | _ => none

def program (aux neg rank back : Nat) : Program :=
  ⟨[⟨.fork,1,aux,[],[1],none⟩, ⟨.request,2,1,[(.unique,neg)],[back],some rank⟩],
    5,42,2,[1,2]⟩

def allowed (p : Program) := check p (rebuild p) bindings 10
example : allowed (program 2 1 1 0) = true := by decide
example : allowed (program 3 1 1 0) = false := by decide
example : allowed (program 2 3 1 0) = false := by decide
example : allowed (program 2 4 1 0) = false := by decide
example : allowed (program 2 1 2 0) = false := by decide
example : allowed (program 2 1 1 2) = false := by decide
example : check (program 2 1 1 0) (rebuild (program 1 1 1 0)) bindings 10 = false := by decide
end Bifrost.Locality.Fixtures
