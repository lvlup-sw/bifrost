import Locality

namespace Bifrost.Kernel
open Locality

-- Projection of a new revision, not a complete workflow payload.
-- slot: released, same, reserved target, or quarantined effect.
-- work: resident, queue, allocator, due, wait, children, barrier,
--       compensation, relay, correlated wake, review (0 means none).
structure Writes where
  slot : Nat
  work : Nat
  outbox : Nat
  ledger : Nat
  deriving DecidableEq, Repr

def spec : Op → Writes
  | .rotate => ⟨1,1,0,0⟩
  | .transfer => ⟨2,1,0,0⟩
  | .enqueue => ⟨0,2,0,0⟩
  | .carrier => ⟨0,3,0,0⟩
  | .due => ⟨0,4,0,0⟩
  | .waitInput => ⟨0,5,0,0⟩
  | .fork => ⟨0,6,0,0⟩
  | .settle => ⟨0,7,0,0⟩
  | .compensate => ⟨0,8,0,1⟩
  | .rollback => ⟨0,8,0,2⟩
  | .finish => ⟨0,0,0,0⟩
  | .emit => ⟨0,9,1,0⟩
  | .request => ⟨0,5,2,0⟩
  | .reply => ⟨0,9,3,0⟩
  | .resumeCall => ⟨0,10,0,0⟩
  | .late => ⟨0,0,0,0⟩
  | .review => ⟨3,11,0,0⟩

-- Independent column expressions for the SQL projection.
def columns (o : Op) : Writes :=
  ⟨if o = .rotate then 1 else if o = .transfer then 2 else if o = .review then 3 else 0,
   if o ∈ [Op.rotate, .transfer] then 1 else if o = .enqueue then 2 else
   if o = .carrier then 3 else if o = .due then 4 else
   if o ∈ [Op.waitInput, .request] then 5 else if o = .fork then 6 else
   if o = .settle then 7 else if o ∈ [Op.compensate, .rollback] then 8 else
   if o ∈ [Op.emit, .reply] then 9 else if o = .resumeCall then 10 else
   if o = .review then 11 else 0,
   if o = .emit then 1 else if o = .request then 2 else if o = .reply then 3 else 0,
   if o = .compensate then 1 else if o = .rollback then 2 else 0⟩

theorem matrix (o) : columns o = spec o := by cases o <;> decide

structure Guard where
  epoch : Nat
  term : Nat
  generation : Nat
  revision : Nat
  nonce : Nat
  deriving DecidableEq

structure Input where
  op : Op
  current : Guard
  expected : Guard
  locked : Bool
  authorized : Bool
  now : Nat
  expiry : Nat
  caller : Bool

inductive Outcome where
  | busy | stale | accepted (w : Writes)
  deriving DecidableEq

def applyRow (r : Input) : Outcome :=
  if !r.locked then .busy
  else if r.authorized && r.expected == r.current && decide (r.now < r.expiry) &&
      (!r.caller || r.op == .enqueue)
    then .accepted (columns r.op)
    else .stale

theorem guarded {r w} : applyRow r = .accepted w ↔
    r.locked = true ∧ r.authorized = true ∧ r.expected = r.current ∧
    r.now < r.expiry ∧ (r.caller = false ∨ r.op = .enqueue) ∧ spec r.op = w := by
  simp [applyRow, matrix, and_assoc]
  cases h : r.locked <;> simp
  split <;> simp_all [← and_assoc]

theorem localStep {p m b d i tick x r w} (path : Path p i)
    (bound : r.authorized = authorize p m b d i tick x)
    (opcode : r.op = x.op) (ok : applyRow r = .accepted w) :
    (∀ f ∈ x.facts, b f.2 = some d) ∧ r.now < r.expiry ∧ w = spec x.op := by
  obtain ⟨_,auth,_,clock,_,cols⟩ := guarded.mp ok
  exact ⟨(sound path (bound.symm.trans auth)).2.2.1,clock,opcode ▸ cols.symm⟩

-- The SQL RETURNING relation is normalized to input order after locking.
-- Rows already receipted, including later occurrences, contribute no delta.
abbrev Item := Nat × Input
abbrev Image := Nat → Option Writes

def put (s : Image) (i : Item) : Image :=
  fun k => if k = i.1 ∧ s k = none then
    match applyRow i.2 with
    | .accepted w => some w
    | _ => none
  else s k

def contributions (s : Image) : List Item → Nat
  | [] => 0
  | i :: rest =>
    (if s i.1 = none ∧ applyRow i.2 = .accepted (spec .settle) then 1 else 0) +
      contributions (put s i) rest

theorem immutable {s : Image} {k w} (prior : s k = some w) (xs : List Item) :
    xs.foldl put s k = some w := by
  induction xs generalizing s with
  | nil => exact prior
  | cons i rest ih => exact ih (by simp [put,prior])

theorem rejected {s : Image} {i : Item}
    (no : ∀ w, applyRow i.2 ≠ .accepted w) : put s i = s := by
  funext k
  unfold put
  split
  · rename_i h
    cases eq : applyRow i.2 with
    | accepted w => exact False.elim (no w eq)
    | _ => exact h.2.symm
  · rfl

-- A separate parent planner consumes the unique wake. No parent state
-- change here. Count is the number of remaining unsettled arms.
structure Barrier where
  left : Nat
  wakes : Nat
  deriving DecidableEq

def grouped (b : Barrier) (n : Nat) : Barrier :=
  ⟨b.left - n, b.wakes + if 0 < b.left ∧ b.left ≤ n then 1 else 0⟩

theorem groupAdd (b : Barrier) (n m : Nat) :
    grouped (grouped b n) m = grouped b (n+m) := by
  obtain ⟨k,w⟩ := b
  dsimp [grouped]
  simp only [Barrier.mk.injEq]
  split <;> split <;> split <;> omega

def single (z : Image × Barrier) (i : Item) : Image × Barrier :=
  (put z.1 i, grouped z.2 (contributions z.1 [i]))

def transaction (s : Image) (b : Barrier) (xs : List Item) (commit : Bool) :=
  let n := contributions s xs
  if commit && decide (n ≤ b.left) then (xs.foldl put s, grouped b n) else (s,b)

theorem serial (s : Image) (b : Barrier) (xs : List Item) :
    xs.foldl single (s,b) = (xs.foldl put s, grouped b (contributions s xs)) := by
  induction xs generalizing s b with
  | nil => cases b with | mk n w => cases n <;> simp [grouped, contributions]
  | cons i rest ih =>
    simp only [List.foldl_cons, single, ih, groupAdd, contributions, Nat.add_zero]

theorem refine (s b xs commit) :
    transaction s b xs commit =
      if commit = true ∧ contributions s xs ≤ b.left then xs.foldl single (s,b)
      else (s,b) := by simp [transaction, serial]

theorem lastWake {s b xs} (positive : 0 < b.left) (full : contributions s xs = b.left) :
    (transaction s b xs true).2 = ⟨0,b.wakes+1⟩ := by simp [transaction,full,grouped,positive]

theorem duplicate (s : Image) (i : Item) (rest : List Item) :
    contributions s (i :: i :: rest) = contributions s (i :: rest) := by
  have idem : put (put s i) i = put s i := by
    funext k
    by_cases h : k = i.1
    · subst k
      cases eq : applyRow i.2 <;> cases es : s i.1 <;> simp [put,eq,es]
    · simp [put,h]
  simp only [contributions, idem]
  by_cases h : applyRow i.2 = .accepted (spec .settle)
  · by_cases h' : s i.1 = none <;> simp [put,h,h']
  · simp [h]

end Bifrost.Kernel
