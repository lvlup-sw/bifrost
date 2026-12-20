import Continuity

namespace Bifrost.Adaptive
open Shared

-- The intake bound counts queued AND in-flight items, until confirmation.
def intake (total reserved normal repair : Nat) : Prop :=
  normal ≤ total - reserved ∧ repair ≤ reserved

theorem admission {total reserved normal repair : Nat}
    (fit : reserved ≤ total) (ok : intake total reserved normal repair) :
    normal + repair ≤ total ∧
    (repair < reserved → intake total reserved normal (repair+1)) := by
  unfold intake at *
  omega

-- Reserve the head of a batch, fill the normal portion, then lend any
-- unused slots back to recovery. This is independent of the fill target.
def ordinary (cap floor n r : Nat) := min n (cap - min floor r)
def repairs (cap floor n r : Nat) := min r (cap - ordinary cap floor n r)

theorem split {cap floor n r : Nat} (positive : 0 < floor) (fit : floor < cap) :
    let x := ordinary cap floor n r
    let y := repairs cap floor n r
    x ≤ n ∧ y ≤ r ∧ x+y = min cap (n+r) ∧ min floor r ≤ y ∧
      (0 < n → 0 < x) ∧ (0 < r → 0 < y) := by
  simp only [repairs,ordinary]
  omega

-- If a FIFO item is still behind the selected prefix, at least floor
-- predecessors must have left. No sequence of k such drains exists when
-- k*floor exceeds the number of predecessors at the initial snapshot.
theorem recoveryBound (ahead : Nat → Nat) (cap floor k : Nat)
    (positive : 0 < floor) (fit : floor < cap) (cover : ahead 0 < k*floor)
    (pending : ∀ t < k, ∃ n r, ahead t < r ∧
      ahead (t+1) + repairs cap floor n r ≤ ahead t) : False := by
  have bound (i : Nat) (le : i ≤ k) : ahead i + i*floor ≤ ahead 0 := by
    induction i with
    | zero => simp
    | succ i ih =>
      obtain ⟨n,r,hr,h⟩ := pending i le
      have := ih (by omega)
      have enough := (split (n := n) (r := r) positive fit).2.2.2.1
      rw [Nat.succ_mul]
      omega
  have := bound k (Nat.le_refl _)
  omega

def target (cap low previous : Nat) := min cap (max low (2 * previous))

theorem targetRange {cap low previous : Nat} (fit : low ≤ cap) :
    low ≤ target cap low previous ∧ target cap low previous ≤ cap := by
  unfold target
  omega

-- Absolute elapsed ticks since the drain started. Arrivals can refresh
-- the quiet timer but cannot reset elapsed time or an older head's age.
structure Sample where
  depth : Nat
  elapsed : Nat
  quiet : Nat
  normalAge : Nat
  recoveryAge : Nat

def Wait (cap low previous horizon silence regular urgent : Nat) (s : Sample) : Prop :=
  s.depth < target cap low previous ∧ s.elapsed < horizon ∧
  s.quiet < silence ∧ s.normalAge < regular ∧ s.recoveryAge < urgent

theorem flush {cap low previous horizon silence regular urgent : Nat} {s : Sample}
    (due : cap ≤ s.depth ∨ regular ≤ s.normalAge ∨ urgent ≤ s.recoveryAge ∨
      horizon ≤ s.elapsed ∨ silence ≤ s.quiet) :
    ¬Wait cap low previous horizon silence regular urgent s := by
  unfold Wait target
  omega

theorem finiteFill (cap low previous horizon silence regular urgent : Nat)
    (samples : Nat → Sample)
    (clock : ∀ i, (samples i).elapsed < (samples (i+1)).elapsed) :
    ∃ i ≤ horizon, ¬Wait cap low previous horizon silence regular urgent (samples i) := by
  have elapsed (i : Nat) : i ≤ (samples i).elapsed := by
    induction i with
    | zero => omega
    | succ i ih => have := clock i; omega
  exact ⟨horizon, Nat.le_refl _, flush (.inr (.inr (.inr (.inl (elapsed horizon)))))⟩

-- Only an accepted ordinary item changes the two-tenant turn. A recovery
-- item has no ordinary class. The scheduler version is separate from term.
structure Batch where
  items : List Proposal
  tenant : Nat → Option Bool

def Batch.lastOrdinary (b : Batch) :=
  (b.items.filterMap fun p => b.tenant p.id).getLast?

def Batch.next (b : Batch) (old : Bool) : Bool :=
  match b.lastOrdinary with
  | none => old
  | some tenant => !tenant

-- Across any number of abandoned attempts and promotions, the next
-- confirmed drain sees the same cursor. A missed ordinary class is next
-- whenever its head remains eligible and the selector honors the cursor.
def Batch.ordinaryClasses (b : Batch) := b.items.filterMap fun p => b.tenant p.id

theorem nextDrain (first second : Batch) (waiting old : Bool)
    (nonempty : first.ordinaryClasses ≠ [])
    (miss : waiting ∉ first.ordinaryClasses)
    (honor : first.next old = waiting → second.ordinaryClasses.head? = some waiting) :
    waiting ∈ second.ordinaryClasses := by
  have next : first.next old = waiting := by
    unfold Batch.next
    change (match first.ordinaryClasses.getLast? with
            | none => old | some tenant => !tenant) = waiting
    cases h : first.ordinaryClasses.getLast? with
    | none => exact False.elim (nonempty (List.getLast?_eq_none_iff.mp h))
    | some tenant =>
      obtain ⟨xs, eq⟩ := List.getLast?_eq_some_iff.mp h
      rw [eq] at miss
      cases tenant <;> cases waiting <;> simp_all
  obtain ⟨xs,eq⟩ := List.head?_eq_some_iff.mp (honor next)
  simp [eq]

structure Image where
  version : Nat
  turn : Bool
  rows : Rows
  history : List Batch

structure Lane where
  term : Nat
  image : Image

def Valid (s : Lane) (b : Batch) : Prop :=
  b.items ≠ [] ∧ (b.items.map Proposal.id).Nodup ∧
  ∀ p ∈ b.items, accepts s.term (s.image.rows p.id) p

def commit (s : Lane) (b : Batch) : Lane :=
  {s with image := ⟨s.image.version+1, b.next s.image.turn,
    combine s.term s.image.rows b.items, b :: s.image.history⟩}

def promote (s : Lane) : Lane := {s with term := s.term+1}

inductive Step : Lane → Lane → Prop where
  | wait (s) : Step s s
  | failover (s) : Step s (promote s)
  | confirmed (s b) (valid : Valid s b) : Step s (commit s b)

def Coherent (s : Lane) : Prop :=
  s.image.version = s.image.history.length ∧
  s.image.turn = s.image.history.foldr Batch.next false

theorem stable {s t : Lane} (ok : Coherent s) (step : Step s t) : Coherent t := by
  obtain ⟨v,c⟩ := ok
  cases step <;> simp [Coherent,commit,promote,v,c]

inductive Reach : Lane → Prop where
  | init (rows : Rows) : Reach ⟨0,⟨0,false,rows,[]⟩⟩
  | next {s t} : Reach s → Step s t → Reach t

theorem history {s} (h : Reach s) : Coherent s := by
  induction h with
  | init => simp [Coherent]
  | next _ step ih => exact stable ih step

theorem atomic (s : Lane) (b : Batch) (valid : Valid s b) :
    let t := commit s b
    t.image.version = s.image.version+1 ∧ t.image.turn = b.next s.image.turn ∧
    t.image.rows = b.items.foldl (acceptOne s.term) s.image.rows ∧
    ∀ p ∈ b.items, (t.image.rows p.id).receipts = (s.image.rows p.id).receipts+1 ∧
      (t.image.rows p.id).outstanding = false := by
  refine ⟨rfl,rfl,serial _ _ _,?_⟩
  intro p mem
  have yes : b.items.any (fun q => p.id == q.id && accepts s.term (s.image.rows p.id) q) := by
    apply List.any_eq_true.mpr
    exact ⟨p,mem, by simp [valid.2.2 p mem]⟩
  simp [commit,combine,yes]

def currentTicket (s : Lane) (term version : Nat) : Prop :=
  term = s.term ∧ version = s.image.version

-- The SQL wrapper separately rejects any batch without Valid evidence.
def compareCursor (s : Lane) (term version : Nat) (b : Batch) : Option Lane :=
  if term = s.term ∧ version = s.image.version then some (commit s b) else none

theorem compareGuard (s : Lane) (term version : Nat) (b : Batch) :
    compareCursor s term version b = some (commit s b) ↔ currentTicket s term version := by
  simp [compareCursor,currentTicket]

theorem stale (s : Lane) (b : Batch) :
    ¬currentTicket (commit s b) s.term s.image.version ∧
    ¬currentTicket (promote s) s.term s.image.version := by
  simp [currentTicket,commit,promote]

-- In the ambiguity window there is one outstanding drain per authority.
-- A promotion keeps exactly the old or the entire new confirmed image.
-- Reissue lost items under the new term only after rereading their guards.
def rebind (b : Batch) (term : Nat) : Batch :=
  {b with items := b.items.map fun p => {p with ticket := term}}

def reconcile (oldVersion : Nat) (observed : Lane) (b : Batch) : Lane :=
  if observed.image.version = oldVersion then commit observed (rebind b observed.term)
  else observed

theorem validRebind (s : Lane) (b : Batch) (valid : Valid s b) :
    Valid (promote s) (rebind b (promote s).term) := by
  obtain ⟨nonempty, unique, claims⟩ := valid
  constructor
  · simpa [rebind] using nonempty
  constructor
  · simpa [rebind,List.map_map,Function.comp_def] using unique
  intro p mem
  obtain ⟨q, hq, rfl⟩ := List.mem_map.mp mem
  have ok := claims q hq
  simp [accepts] at ok
  simp [accepts,promote,ok]

theorem reconcileOnce (s : Lane) (b : Batch) (kept : Bool) :
    let observed := promote (if kept then commit s b else s)
    let t := reconcile s.image.version observed b
    t.image.version = s.image.version+1 ∧
    t.image.turn = b.next s.image.turn ∧
    (kept = true → t.image = (commit s b).image) := by
  cases kept <;> simp [reconcile,promote,commit,rebind,Batch.next,Batch.lastOrdinary, List.filterMap_map,Function.comp_def]

-- This reasoning assumes the old prefix was validated by identity and
-- lineage. Version equality alone would not suffice on a divergent timeline.
theorem oneReceipt (s : Lane) (b : Batch) (kept : Bool) (valid : Valid s b) :
    let observed := promote (if kept then commit s b else s)
    let t := reconcile s.image.version observed b
    ∀ p ∈ b.items, (t.image.rows p.id).receipts = (s.image.rows p.id).receipts+1 ∧
      (t.image.rows p.id).outstanding = false := by
  intro observed t p mem
  cases kept with
  | true =>
    have h := (reconcileOnce s b true).2.2 rfl
    change t.image = (commit s b).image at h
    rw [h]
    exact (atomic s b valid).2.2.2 p mem
  | false =>
    have bound := validRebind s b valid
    have h := (atomic _ _ bound).2.2.2 {p with ticket := (promote s).term}
      (List.mem_map.mpr ⟨p,mem,rfl⟩)
    simpa [t,observed,reconcile,promote] using h

end Bifrost.Adaptive
