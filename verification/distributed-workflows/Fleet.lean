import Composition

/- Concurrent physical buckets project independently to Composition.
   A second projection models confirmed cross-bucket resource decisions. -/
namespace Bifrost.Fleet

section Buckets
open Composition
variable {B C J I : Type} [DecidableEq B] [DecidableEq J]
abbrev Map (B C J I : Type) := B → State C J I

def put (s : Map B C J I) (b : B) (t : State C J I) : Map B C J I :=
  fun i => if i = b then t else s i

-- A writer changes only the bucket whose gate it has locked.
omit [DecidableEq J] in
theorem independent (s : Map B C J I) (a b : B) (hne : a ≠ b)
    (x y : State C J I) :
    put (put s a x) b y = put (put s b y) a x := by
  funext i
  by_cases h : i = a
  · subst i
    simp [put, hne]
  · simp [put, h]

-- Either ordering of disjoint transitions is legal and ends at the same
-- state. In particular, the second seal cannot overwrite the first.
theorem diamond (s : Map B C J I) (a b : B) (hne : a ≠ b)
    {x y} (left : Next (s a) x) (right : Next (s b) y) :
    Next (put s a x b) y ∧ Next (put s b y a) x ∧
      put (put s a x) b y = put (put s b y) a x := by
  exact ⟨by simpa [put, Ne.symm hne] using right,
         by simpa [put, hne] using left, independent s a b hne x y⟩

theorem liftSafety (s : Map B C J I) (safe : ∀ i, Reach (s i))
    (b : B) {t} (action : Next (s b) t) :
    ∀ i, SafeState (put s b t i) := by
  intro i
  unfold put
  split
  · exact invariant (.step (safe b) action)
  · exact invariant (safe i)
end Buckets

structure Lease where
  bucket : Nat
  unit : Nat
  cell : Nat
  epoch : Nat
  pin : Nat
  version : Nat
  attempt : Nat
  deriving DecidableEq, Repr

structure View where
  routes : List (Nat × Nat)
  catalog : Nat
  version : Nat
  rights : List Nat
  high : Nat
  jobs : List Lease
  receipts : List Nat
  deriving DecidableEq, Repr

def Valid (s : View) : Prop :=
  s.rights.Nodup ∧ (∀ u ∈ s.rights, u ≤ s.high) ∧
  (s.jobs.map Lease.unit).Nodup ∧
  ∀ j ∈ s.jobs, j.unit ∈ s.rights ∧ s.routes[j.bucket]? = some (j.cell,j.epoch) ∧
    j.pin ≤ s.catalog ∧ j.version ≤ s.version

def initial (routes : List (Nat × Nat)) : View := ⟨routes,0,0,[1,2],2,[],[]⟩
theorem initValid (rs) : Valid (initial rs) := by simp [initial, Valid]

-- The linearization points of a drain, a catalog cut, or a resize exclude
-- unconfirmed writes. Rights are numbered and their high-water mark persists.
inductive Step : View → View → Prop where
  | grant (s : View) (j : Lease)
      (ticket : s.routes[j.bucket]? = some (j.cell,j.epoch))
      (pin : j.pin = s.catalog) (current : j.version = s.version)
      (issued : j.unit ∈ s.rights) (free : j.unit ∉ s.jobs.map Lease.unit)
      (idle : j.bucket ∉ s.jobs.map Lease.bucket) :
      j.attempt ∉ s.receipts →
      Step s {s with jobs := j :: s.jobs, receipts := j.attempt :: s.receipts}
  | settle (s : View) (j : Lease) (held : j ∈ s.jobs) :
      Step s {s with jobs := s.jobs.erase j}
  | move (s : View) (b c e dest : Nat) (ticket : s.routes[b]? = some (c,e))
      (drain : b ∉ s.jobs.map Lease.bucket) :
      Step s {s with routes := s.routes.set b (dest,e+1)}
  | activate (s : View) : Step s {s with catalog := s.catalog+1}
  | retire (s : View) (u : Nat) (issued : u ∈ s.rights)
      (free : u ∉ s.jobs.map Lease.unit) :
      Step s {s with version := s.version+1, rights := s.rights.erase u}
  | issue (s : View) :
      Step s {s with version := s.version+1, rights := (s.high+1)::s.rights, high := s.high+1}

variable {s t : View}
theorem stable (v : Valid s) (a : Step s t) : Valid t := by
  obtain ⟨distinct, bound, exclusive, ok⟩ := v
  cases a with
  | grant j ticket pin current issued free _ _ =>
    refine ⟨distinct, bound, List.nodup_cons.mpr ⟨free,exclusive⟩, ?_⟩
    intro k hk
    rcases List.mem_cons.mp hk with rfl | old
    · exact ⟨issued, ticket, Nat.le_of_eq pin, Nat.le_of_eq current⟩
    · exact ok k old
  | settle j _ =>
    have sub := List.erase_sublist (a := j) (l := s.jobs)
    exact ⟨distinct, bound, exclusive.sublist (sub.map _), fun k h => ok k (sub.subset h)⟩
  | move b c e dest _ drain =>
    refine ⟨distinct, bound, exclusive, ?_⟩
    intro j hj
    obtain ⟨u,r,p,w⟩ := ok j hj
    have ne : b ≠ j.bucket := fun h => drain (List.mem_map.mpr ⟨j,hj,h.symm⟩)
    exact ⟨u, by simpa [List.getElem?_set, ne, Ne.symm ne] using r,p,w⟩
  | activate =>
    refine ⟨distinct, bound, exclusive, ?_⟩
    intro j hj
    obtain ⟨u,r,p,w⟩ := ok j hj
    exact ⟨u,r,Nat.le.step p,w⟩
  | retire u _ free =>
    refine ⟨distinct.sublist List.erase_sublist,
      fun a h => bound a (List.erase_sublist.subset h), exclusive, ?_⟩
    intro j hj
    obtain ⟨unit,r,p,w⟩ := ok j hj
    have ne : j.unit ≠ u := fun h => free (List.mem_map.mpr ⟨j,hj,h⟩)
    exact ⟨(List.mem_erase_of_ne ne).mpr unit,r,p,Nat.le.step w⟩
  | issue =>
    have fresh : s.high+1 ∉ s.rights := fun h => Nat.not_succ_le_self _ (bound _ h)
    refine ⟨List.nodup_cons.mpr ⟨fresh,distinct⟩,?_,exclusive,?_⟩
    · intro a h
      rcases List.mem_cons.mp h with rfl | old
      · exact Nat.le_refl _
      · exact Nat.le.step (bound a old)
    · intro j hj
      obtain ⟨unit,r,p,w⟩ := ok j hj
      exact ⟨List.mem_cons_of_mem _ unit,r,p,Nat.le.step w⟩

private theorem fits (used issued : List Nat) (nd : used.Nodup)
    (sub : used ⊆ issued) : used.length ≤ issued.length := by
  induction used generalizing issued with
  | nil => simp
  | cons u us ih =>
    obtain ⟨absent, rest⟩ := List.nodup_cons.mp nd
    have mem : u ∈ issued := sub (by simp)
    have smaller : us.length ≤ (issued.erase u).length := by
      apply ih _ rest
      intro i hi
      have ne : i ≠ u := fun eq => absent (eq ▸ hi)
      exact (List.mem_erase_of_ne ne).mpr (sub (List.mem_cons_of_mem _ hi))
    rw [List.length_erase_of_mem mem] at smaller
    have pos := List.length_pos_of_mem mem
    simp only [List.length_cons]
    omega

theorem currentLimit (v : Valid s) : s.jobs.length ≤ s.rights.length := by
  obtain ⟨_,_,nd,ok⟩ := v
  have sub : s.jobs.map Lease.unit ⊆ s.rights := by
    intro u hu
    obtain ⟨j,hj,rfl⟩ := List.mem_map.mp hu
    exact (ok j hj).1
  simpa using fits _ _ nd sub

-- Catalog activation never edits a pinned lease. A resize likewise
-- preserves every existing binding, including its admission version.
theorem pinsSurviveCut (a : Step s t)
    (cut : s.catalog ≠ t.catalog ∨ s.version ≠ t.version) : t.jobs = s.jobs := by
  cases a <;> simp at cut ⊢

-- Draining each participant changes its installed version to none.
-- Only a fully closed set permits a decision. Old pins live in View.jobs.
structure Gates (Cell : Type) where
  decision : Nat × Nat
  installed : Cell → Option (Nat × Nat)

def Coherent {C} (g : Gates C) : Prop :=
  ∀ c k, g.installed c = some k → k = g.decision

inductive Barrier {C} [DecidableEq C] : Gates C → Gates C → Prop where
  | close (g : Gates C) (c : C) :
    Barrier g {g with installed := fun i => if i = c then none else g.installed i}
  | decide (g : Gates C) (v : Nat × Nat) (drained : ∀ c, g.installed c = none) :
    Barrier g {g with decision := v}
  | install (g : Gates C) (c : C) :
    Barrier g {g with installed := fun i => if i = c then some g.decision else g.installed i}

theorem barrierSafe {C} [DecidableEq C] {g h : Gates C} (ok : Coherent g)
    (a : Barrier g h) : Coherent h := by
  cases a with
  | decide v drained => simp [Coherent, drained]
  | close c | install c =>
    intro i k eq
    by_cases e : i = c
    · simp [e] at eq
      all_goals exact eq.symm
    · exact ok i k (by simpa [e] using eq)


-- Executable transaction projection. The SQL probe serializes committed
-- snapshots in this format. A rejected command makes no state change.
inductive Cmd where
  | grant (j : Lease)
  | settle (j : Lease)
  | move (bucket cell epoch dest : Nat)
  | activate (expected : Nat)
  | retire (unit expected : Nat)
  | issue (expected : Nat)

def execute (s : View) : Cmd → Option View
  | .grant j =>
    if s.routes[j.bucket]? = some (j.cell,j.epoch) ∧ j.pin = s.catalog ∧
       j.version = s.version ∧ j.unit ∈ s.rights ∧ j.unit ∉ s.jobs.map Lease.unit ∧
       j.bucket ∉ s.jobs.map Lease.bucket ∧ j.attempt ∉ s.receipts then
      some {s with jobs := j :: s.jobs, receipts := j.attempt :: s.receipts} else none
  | .settle j => if j ∈ s.jobs then some {s with jobs := s.jobs.erase j} else none
  | .move b c e d =>
    if s.routes[b]? = some (c,e) ∧ b ∉ s.jobs.map Lease.bucket then
      some {s with routes := s.routes.set b (d,e+1)} else none
  | .activate k => if s.catalog = k then some {s with catalog := k+1} else none
  | .retire u k =>
    if s.version = k ∧ u ∈ s.rights ∧ u ∉ s.jobs.map Lease.unit then
      some {s with version := k+1, rights := s.rights.erase u} else none
  | .issue k =>
    if s.version = k then
      some {s with version := k+1, rights := (s.high+1)::s.rights, high := s.high+1}
    else none

theorem linearize (cmd : Cmd) (h : execute s cmd = some t) : Step s t := by
  cases cmd <;> simp only [execute] at h <;> split at h <;> simp at h <;> subst t
  · rename_i j guard
    obtain ⟨a,b,c,d,e,f,g⟩ := guard
    exact .grant s j a b c d e f g
  · exact .settle _ _ (by assumption)
  · rename_i b c e dest guard
    exact .move s b c e dest guard.1 guard.2
  · rename_i k guard
    subst k
    exact .activate _
  · rename_i u k guard
    obtain ⟨rfl, i, free⟩ := guard
    exact .retire s u i free
  · rename_i k guard
    subst k
    exact .issue _

-- One serialized WAL group. The local tail may be visible but cannot
-- authorize publication. The synchronous standby is the durable projection.
-- Fence means exclusion of the old writer by the HA manager.
structure PG where
  standby : View
  tail : Option View
  term : Nat
  up : Bool
  fenced : Bool
  flushLSN : Nat
  ackLSN : Nat

def Clean (p : PG) : Prop :=
  Valid p.standby ∧ p.ackLSN ≤ p.flushLSN ∧
  (∀ x, p.tail = some x → Step p.standby x) ∧
  (p.up = true → p.fenced = false)

def boot (rs : List (Nat × Nat)) : PG :=
  ⟨initial rs, none, 0, true, false, 0, 0⟩

theorem bootClean (rs) : Clean (boot rs) := by simp [Clean,boot,initValid]

inductive Physical : PG → PG → Prop where
  | stage (p : PG) (ticket : Nat) (c : Cmd) (x : View) (up : p.up = true)
      (current : ticket = p.term) (idle : p.tail = none)
      (accepted : execute p.standby c = some x) :
    Physical p {p with tail := some x}
  | flush (p : PG) (x : View) (sent : p.tail = some x) (up : p.up = true) :
    Physical p {p with standby := x, tail := none, flushLSN := p.flushLSN+1}
  | ack (p : PG) (up : p.up = true) (synced : p.tail = none) :
    Physical p {p with ackLSN := p.flushLSN}
  | crash (p : PG) (up : p.up = true) : Physical p {p with up := false}
  | fence (p : PG) (down : p.up = false) : Physical p {p with fenced := true}
  | promote (p : PG) (down : p.up = false) (excluded : p.fenced = true) :
    Physical p {p with up := true, tail := none, term := p.term+1, fenced := false}
  | reject (p : PG) : Physical p p

variable {p q : PG}
theorem refinement (ok : Clean p) (a : Physical p q) :
    Clean q ∧ (p.standby = q.standby ∨ Step p.standby q.standby) ∧
    p.flushLSN ≤ q.flushLSN ∧ p.ackLSN ≤ q.ackLSN ∧
    (p.term ≠ q.term → p.fenced = true ∧ q.term = p.term+1) := by
  obtain ⟨valid,lsn,tail,ex⟩ := ok
  cases a with
  | stage ticket c x _ _ _ accepted =>
    have step := linearize c accepted
    simp [Clean,valid,lsn,step]; exact ex
  | flush x sent _ =>
    have step := tail x sent
    simp [Clean,stable valid step,step]; exact ⟨Nat.le.step lsn,ex⟩
  | ack _ _ => simp [Clean,valid,lsn]; exact ⟨tail,ex⟩
  | crash _ => simp [Clean,valid,lsn]; exact tail
  | fence down => simp [Clean,valid,lsn,down]; exact tail
  | promote _ excluded => simp [Clean,valid,lsn,excluded]
  | reject => simp [Clean,valid,lsn]; exact ⟨tail,ex⟩

inductive History : PG → PG → Prop where
  | start (a : PG) : History a a
  | more {a b c} : History a b → Physical b c → History a c

inductive Abstract : View → View → Prop where
  | start (a : View) : Abstract a a
  | more {a b c} : Abstract a b → Step b c → Abstract a c

theorem simulation (init : Clean p) (trace : History p q) :
    Clean q ∧ Abstract p.standby q.standby ∧ p.ackLSN ≤ q.flushLSN := by
  induction trace with
  | start => exact ⟨init,.start _,init.2.1⟩
  | more _ action ih =>
    obtain ⟨safe,prefixProof,lsn⟩ := ih
    obtain ⟨clean,change,grows,_⟩ := refinement safe action
    refine ⟨clean,?_,Nat.le_trans lsn grows⟩
    rcases change with same | step
    · rw [← same]
      exact prefixProof
    · exact .more prefixProof step

theorem recoveredLimit (rs) (trace : History (boot rs) q) :
    q.standby.jobs.length ≤ q.standby.rights.length :=
  currentLimit (simulation (bootClean rs) trace).1.1

end Bifrost.Fleet
