import Escrow

/- Composition for one movable receiver bucket, a fixed origin and one
   numbered permit. Logical call ids survive migration. No finiteness
   assumption on cells, invocation ids, transfer ids or epoch counters. -/
namespace Bifrost.Composition
open Escrow

variable {Cell Job Id : Type}
abbrev Ticket (Cell : Type) := Cell × Nat

inductive Phase (Cell : Type) where
  | fresh | waiting | queued
  | visible (p : Ticket Cell) | granted (p : Ticket Cell)
  | running (p : Ticket Cell) | uncertain (p : Ticket Cell)
  | terminal | delivered | applied

open Phase

structure Run (Cell : Type) where
  phase : Phase Cell
  starts : Nat
  wakes : Nat
  applications : Nat
  durable : Bool
  exposed : Bool

def charge (r : Run Cell) : Option (Ticket Cell) :=
  match r.phase with
  | visible p | granted p | running p | uncertain p => some p
  | _ => none

-- The counters are historical, independent of the cursor. In particular
-- a pre-start cancellation has zero starts but still yields one result.
def Good (r : Run Cell) : Prop :=
  (r.exposed = true → r.durable = true) ∧
  match r.phase with
  | fresh | waiting => r.starts = 0 ∧ r.wakes = 0 ∧ r.applications = 0
  | queued | visible _ => r.starts = 1 ∧ r.wakes = 0 ∧ r.applications = 0
  | granted _ => r.starts = 1 ∧ r.wakes = 0 ∧ r.applications = 0 ∧ r.durable = true
  | running _ | uncertain _ =>
    r.starts = 1 ∧ r.wakes = 0 ∧ r.applications = 0 ∧ r.exposed = true
  | terminal => r.starts ≤ 1 ∧ r.wakes = 0 ∧ r.applications = 0
  | delivered => r.starts ≤ 1 ∧ r.wakes = 1 ∧ r.applications = 0
  | applied => r.starts ≤ 1 ∧ r.wakes = 1 ∧ r.applications = 1

-- none is an origin-only action. A target operation supplies its route.
-- free is supplied by the enclosing machine, never by a remote caller.
inductive Flow (free : Prop) : Option (Ticket Cell) → Run Cell → Run Cell → Prop where
  | issue : Flow free none ⟨fresh,n,w,k,d,x⟩ ⟨waiting,n,w,k,d,x⟩
  | accept : Flow free (some p) ⟨waiting,n,w,k,d,x⟩ ⟨queued,n+1,w,k,d,x⟩
  | tombstone : Flow free (some p) ⟨waiting,n,w,k,d,x⟩ ⟨terminal,n,w,k,d,x⟩
  | cancelQueue : Flow free (some p) ⟨queued,n,w,k,d,x⟩ ⟨terminal,n,w,k,d,x⟩
  | stage (ok : free) :
      Flow free (some p) ⟨queued,n,w,k,d,x⟩ ⟨visible p,n,w,k,d,x⟩
  | confirm : Flow free (some p) ⟨visible p,n,w,k,d,x⟩ ⟨granted p,n,w,k,true,x⟩
  | expose : Flow free (some p) ⟨granted p,n,w,k,d,x⟩ ⟨running p,n,w,k,d,true⟩
  | finish : Flow free (some p) ⟨running p,n,w,k,d,x⟩ ⟨terminal,n,w,k,d,x⟩
  -- This event represents positive provider evidence, never a timeout.
  | reconcile : Flow free (some p) ⟨uncertain p,n,w,k,d,x⟩ ⟨terminal,n,w,k,d,x⟩
  | deliver : Flow free none ⟨terminal,n,w,k,d,x⟩ ⟨delivered,n,w+1,k,d,x⟩
  | applyResult : Flow free none ⟨delivered,n,w,k,d,x⟩ ⟨applied,n,w,k+1,d,x⟩

theorem flowGood {f : Prop} {p} {r t : Run Cell} (h : Flow f p r t)
    (g : Good r) : Good t := by
  cases h <;> simp [Good] at * <;> grind

theorem flowCharge {f : Prop} {p q} {r t : Run Cell} (h : Flow f p r t)
    (held : charge t = some q) : charge r = some q ∨ (p = some q ∧ f) := by
  cases h <;> simp [charge] at * <;> grind

def fail (keep : Bool) (r : Run Cell) : Run Cell :=
  match r.phase with
  | visible p => if keep then {r with phase := granted p, durable := true}
                 else {r with phase := queued}
  | running p => {r with phase := uncertain p}
  | _ => r

theorem crashGood (keep : Bool) (r : Run Cell) (g : Good r) : Good (fail keep r) := by
  rcases r with ⟨ph,_,_,_,_,_⟩
  cases ph <;> cases keep <;> simp [Good, fail] at * <;> grind

theorem crashHold (keep : Bool) (r : Run Cell) (p)
    (h : charge (fail keep r) = some p) : charge r = some p := by
  rcases r with ⟨ph,_,_,_,_,_⟩
  cases ph <;> cases keep <;> simp [charge, fail] at * <;> assumption

inductive Move where
  | serving | sealed | copied | decided

structure State (Cell Job Id : Type) where
  home : Cell
  epoch : Nat
  gate : Ticket Cell → Prop
  move : Move
  online : Bool
  ledger : Ledger Cell Id
  runs : Job → Run Cell

variable {s t : State Cell Job Id}

def Idle (s : State Cell Job Id) : Prop := ∀ j p, charge (s.runs j) ≠ some p

def FreeAt (s : State Cell Job Id) (p : Option (Ticket Cell)) : Prop :=
  Idle s ∧ ∀ q, p = some q → s.ledger.owns q.1

def SafeState (s : State Cell Job Id) : Prop :=
  Escrow.Safe s.ledger ∧
  (∀ p, s.gate p ↔ s.move = .serving ∧ p = (s.home, s.epoch)) ∧
  (∀ j, Good (s.runs j)) ∧
  (∀ j p, charge (s.runs j) = some p → s.gate p ∧ s.ledger.owns p.1) ∧
  (∀ i j p q, charge (s.runs i) = some p → charge (s.runs j) = some q → i = j)

def start (issuer home : Cell) : State Cell Job Id :=
  ⟨home, 0, fun p => p = (home, 0), .serving, true, initial issuer,
   fun _ => ⟨fresh, 0, 0, 0, false, false⟩⟩

theorem startSafe (issuer home : Cell) :
    SafeState (start (Job := Job) (Id := Id) issuer home) := by
  refine ⟨initSafe issuer, ?_, ?_, ?_, ?_⟩ <;> simp [start, charge, Good]

-- A move preserves the entire runs map, including receipts and waiting
-- obligations. Commit or abort selects a home with a strictly new epoch.
inductive Next [DecidableEq Job] : State Cell Job Id → State Cell Job Id → Prop where
  | process (s : State Cell Job Id) (j : Job) (p : Option (Ticket Cell)) (r : Run Cell)
      (route : ∀ q, p = some q → s.online = true ∧ s.gate q)
      (h : Flow (FreeAt s p) p (s.runs j) r) :
      Next s {s with runs := fun i => if i = j then r else s.runs i}
  | transfer (s : State Cell Job Id) (l : Ledger Cell Id)
      (up : s.online = true) (idle : Idle s) (step : Escrow.Step s.ledger l) :
      Next s {s with ledger := l}
  | closeGate (s : State Cell Job Id) (up : s.online = true)
      (openGate : s.move = .serving) (idle : Idle s) :
      Next s {s with gate := fun _ => False, move := .sealed}
  | copy (s : State Cell Job Id) (up : s.online = true) (closed : s.move = .sealed) :
      Next s {s with move := .copied}
  | decide (s : State Cell Job Id) (b : Cell) (up : s.online = true)
      (ok : s.move = .copied ∨ (s.move = .sealed ∧ b = s.home)) :
      Next s {s with move := .decided, home := b, epoch := s.epoch+1}
  | enable (s : State Cell Job Id) (up : s.online = true) (ready : s.move = .decided) :
      Next s {s with move := .serving, gate := fun p => s.gate p ∨ p = (s.home,s.epoch)}
  | crash (s : State Cell Job Id) (keep : Bool) (up : s.online = true) :
      Next s {s with online := false, runs := fun j => fail keep (s.runs j)}
  | recover (s : State Cell Job Id) (down : s.online = false) :
      Next s {s with online := true}
  | retry (s : State Cell Job Id) : Next s s

variable [DecidableEq Job]

theorem preserve (safe : SafeState s) (step : Next s t) : SafeState t := by
  obtain ⟨ledger, gates, good, backed, unique⟩ := safe
  cases step with
  | retry | recover => exact ⟨ledger, gates, good, backed, unique⟩
  | crash keep _ =>
    exact ⟨ledger, gates, fun j => crashGood keep _ (good j),
      fun j p h => backed j p (crashHold keep _ p h),
      fun i j p q a b => unique i j p q (crashHold keep _ p a) (crashHold keep _ q b)⟩
  | transfer l _ idle trans =>
    exact ⟨Escrow.preserve ledger trans, gates, good,
      fun j p h => False.elim (idle j p h), unique⟩
  | closeGate _ _ idle =>
    exact ⟨ledger, by simp, good, fun j p h => False.elim (idle j p h), unique⟩
  | copy _ closed =>
    exact ⟨ledger, by simp [gates, closed], good, backed, unique⟩
  | decide b _ ok =>
    refine ⟨ledger, ?_, good, backed, unique⟩
    rcases ok with h | ⟨h, _⟩ <;> simp [gates, h]
  | enable _ ready =>
    exact ⟨ledger, by simp [gates, ready], good,
      fun j p h => ⟨Or.inl (backed j p h).1, (backed j p h).2⟩, unique⟩
  | process j p r route h =>
    refine ⟨ledger, gates, ?_, ?_, ?_⟩
    · intro i
      simp only
      split
      · exact flowGood h (good j)
      · exact good i
    · intro i q held
      simp only at held
      split at held
      · rcases flowCharge h held with prev | ⟨eq, _, owned⟩
        · exact backed j q prev
        · exact ⟨(route q eq).2, owned q eq⟩
      · exact backed i q held
    · intro a b u v ha hb
      simp only at ha hb
      by_cases aj : a = j <;> by_cases bj : b = j <;> simp [aj, bj] at ha hb ⊢
      · rcases flowCharge h ha with prev | ⟨_, idle, _⟩
        · exact unique j b u v prev hb
        · exact False.elim (idle b v hb)
      · rcases flowCharge h hb with prev | ⟨_, idle, _⟩
        · exact aj (unique a j u v ha prev)
        · exact False.elim (idle a u ha)
      · exact unique a b u v ha hb

inductive Reach : State Cell Job Id → Prop where
  | init (issuer home : Cell) : Reach (start issuer home)
  | step {s t : State Cell Job Id} : Reach s → Next s t → Reach t

theorem invariant (h : Reach s) : SafeState s := by
  induction h with
  | init issuer home => exact startSafe issuer home
  | step _ action ih => exact preserve ih action

theorem singleWriter (h : Reach s) {p q} (a : s.gate p) (b : s.gate q) : p = q := by
  have g := (invariant h).2.1
  exact ((g p).mp a).2.trans ((g q).mp b).2.symm

theorem epochMonotone (step : Next s t) : s.epoch ≤ t.epoch := by
  cases step <;> simp

-- No number of crashes, credits, retries or return moves can reopen a
-- ticket that was already stale. The cell name may be the same again.
inductive Later : State Cell Job Id → State Cell Job Id → Prop where
  | now (a : State Cell Job Id) : Later a a
  | more {a b c : State Cell Job Id} : Later a b → Next b c → Later a c

theorem staleForever (h : Reach s) (path : Later s t) (p : Ticket Cell)
    (old : p.2 < s.epoch) : ¬ t.gate p := by
  have future : Reach t ∧ s.epoch ≤ t.epoch := by
    induction path with
    | now => exact ⟨h, Nat.le_refl _⟩
    | more _ action ih =>
      obtain ⟨r, lt⟩ := ih
      exact ⟨.step r action, Nat.le_trans lt (epochMonotone action)⟩
  intro enabled
  have eq := (((invariant future.1).2.1 p).mp enabled).2
  exact (Nat.ne_of_lt (Nat.lt_of_lt_of_le old future.2)) (congrArg Prod.snd eq)

theorem chargedAuthority (h : Reach s) (j : Job) (p)
    (holds : charge (s.runs j) = some p) :
    s.move = .serving ∧ p = (s.home, s.epoch) ∧ s.ledger.owns p.1 := by
  obtain ⟨_, gate, _, backed, _⟩ := invariant h
  obtain ⟨enabled, owner⟩ := backed j p holds
  exact ⟨((gate p).mp enabled).1, ((gate p).mp enabled).2, owner⟩

theorem oneCharge (h : Reach s) (i j : Job) (p q)
    (a : charge (s.runs i) = some p) (b : charge (s.runs j) = some q) :
    i = j := (invariant h).2.2.2.2 i j p q a b

-- A local free check suffices at a proven owner. Any competing charge
-- would have to be visible in precisely that owner's ledger projection.
theorem localIdle (h : Reach s) (c : Cell) (owner : s.ledger.owns c) :
    Idle s ↔ ∀ j p, charge (s.runs j) = some p → p.1 ≠ c := by
  constructor
  · exact fun idle j p held => False.elim (idle j p held)
  · intro localClear j p held
    have other := (chargedAuthority h j p held).2.2
    cases (invariant h).1.2 with
    | owned a only _ =>
      exact localClear j p held (((only p.1).mp other).trans ((only c).mp owner).symm)
    | transit _ _ empty _ => exact empty c owner

-- Lift per-unit exclusion to a fixed issued budget. Each projection
-- records a charge for the actual job using that numbered unit.
private theorem countBound {n : Nat} (units : Fin n → State Cell Job Id)
    (valid : ∀ u, Reach (units u)) (jobs : List Job) (slots : List (Fin n))
    (distinct : jobs.Nodup)
    (bound : ∀ j ∈ jobs, ∃ u ∈ slots, ∃ p, charge ((units u).runs j) = some p) :
    jobs.length ≤ slots.length := by
  induction jobs generalizing slots with
  | nil => simp
  | cons j js ih =>
    obtain ⟨absent, rest⟩ := List.nodup_cons.mp distinct
    obtain ⟨u, mem, p, hj⟩ := bound j (by simp)
    have smaller : js.length ≤ (slots.erase u).length := by
      apply ih _ rest
      intro i hi
      obtain ⟨v, hv, q, held⟩ := bound i (List.mem_cons_of_mem _ hi)
      have ne : v ≠ u := by
        intro eq
        subst v
        exact absent ((oneCharge (valid u) i j q p held hj) ▸ hi)
      exact ⟨v, (List.mem_erase_of_ne ne).mpr hv, q, held⟩
    rw [List.length_erase_of_mem mem] at smaller
    have pos := List.length_pos_of_mem mem
    simp only [List.length_cons]
    omega

theorem budgetBound {n : Nat} (units : Fin n → State Cell Job Id)
    (valid : ∀ u, Reach (units u)) (jobs : List Job) (distinct : jobs.Nodup)
    (bound : ∀ j ∈ jobs, ∃ u p, charge ((units u).runs j) = some p) :
    jobs.length ≤ n := by
  have result := countBound units valid jobs (List.finRange n) distinct (by
    intro j hj
    obtain ⟨u,p,held⟩ := bound j hj
    exact ⟨u, List.mem_finRange u, p, held⟩)
  simpa using result

theorem replaySafety (h : Reach s) (j : Job) :
    (s.runs j).starts ≤ 1 ∧ (s.runs j).wakes ≤ 1 ∧
    (s.runs j).applications ≤ (s.runs j).wakes ∧
    ((s.runs j).exposed = true → (s.runs j).durable = true) := by
  have g := (invariant h).2.2.1 j
  unfold Good at g
  split at g <;> grind

omit [DecidableEq Job] in
theorem uncertaintyRetainsCharge (s : State Cell Job Id) (j : Job) (p : Ticket Cell)
    (runningJob : (s.runs j).phase = running p) (keep : Bool) :
    charge (fail keep (s.runs j)) = some p := by
  simp [fail, runningJob, charge]

end Bifrost.Composition
