import Multi

namespace Bifrost.Shared

/- All calls in a bucket consult a single ticket and an immutable pin.
   The combiner collapses exact duplicates. Each logical ID has one
   admissible attempt at this snapshot. A stale attempt is a no-op. -/
structure Row where
  attempt : Nat
  pin : Nat
  outstanding : Bool
  receipts : Nat

structure Proposal where
  id : Nat
  ticket : Nat
  attempt : Nat
  pin : Nat

abbrev Rows := Nat → Row

def accepts (ticket : Nat) (r : Row) (p : Proposal) : Bool :=
  p.ticket == ticket && p.attempt == r.attempt && p.pin == r.pin && r.outstanding

def acceptOne (ticket : Nat) (rs : Rows) (p : Proposal) : Rows :=
  fun i => if i = p.id ∧ accepts ticket (rs i) p then
    {rs i with outstanding := false, receipts := (rs i).receipts+1} else rs i

def combine (ticket : Nat) (rs : Rows) (ps : List Proposal) : Rows :=
  fun i => if ps.any (fun p => i == p.id && accepts ticket (rs i) p) then
    {rs i with outstanding := false, receipts := (rs i).receipts+1} else rs i

-- Includes stale, conflicting and repeated ordinals. No ordering premise.
theorem serial (t : Nat) (rs : Rows) (ps : List Proposal) :
    combine t rs ps = ps.foldl (acceptOne t) rs := by
  induction ps generalizing rs with
  | nil => funext i; simp [combine]
  | cons p ps ih =>
    rw [List.foldl_cons, ← ih]
    funext i
    by_cases ok : i = p.id ∧ accepts t (rs i) p
    · have yes : (i == p.id && accepts t (rs i) p) = true := by
        simpa only [Bool.and_eq_true, beq_iff_eq] using ok
      simp only [combine,List.any_cons,acceptOne,ite_eq_left ok,yes]
      simp [accepts]
    · have no : (i == p.id && accepts t (rs i) p) = false := by
        apply Bool.eq_false_iff.mpr
        intro h; apply ok; simpa only [Bool.and_eq_true, beq_iff_eq] using h
      simp only [combine,List.any_cons,acceptOne,ite_eq_right ok,no,Bool.false_or]

theorem stale (t : Nat) (rs : Rows) (p : Proposal)
    (bad : p.ticket ≠ t ∨ p.pin ≠ (rs p.id).pin ∨ p.attempt ≠ (rs p.id).attempt) :
    acceptOne t rs p = rs := by
  funext i
  unfold acceptOne
  apply ite_eq_right
  simp [accepts]
  grind

theorem independent (t : Nat) (rs : Rows) (a b : Proposal) (diff : a.id ≠ b.id) :
    acceptOne t (acceptOne t rs a) b = acceptOne t (acceptOne t rs b) a := by
  funext i
  by_cases e : i = a.id
  · simp [acceptOne,e,diff]
  · simp [acceptOne,e]

-- A disabled target can be opened only after every sibling has been
-- checked against the sealed manifest. Chunk order and overlap are free.
def copy (src dst : Rows) (chunks : List Nat) : Rows :=
  fun i => if i ∈ chunks then src i else dst i

theorem manifest (src dst : Rows) (xs ys : List Nat) :
    copy src (copy src dst xs) ys = copy src dst (ys ++ xs) := by
  funext i
  by_cases e : i ∈ ys <;> simp [copy,e]

theorem complete (src dst : Rows) (ids chunks : List Nat) (covered : ids ⊆ chunks) :
    ∀ i ∈ ids, copy src dst chunks i = src i := by
  intro i mem
  simp [copy,covered mem]

-- A credit cannot be reused after an arbitrary number of onward moves.
open Escrow
theorem onward {s t : Unified.Wallet} {serial dest : Nat}
    (receipt : s.credited serial dest) (step : Step s t) : t.credited serial dest := by
  cases step with
  | receive => exact Or.inl receipt
  | _ => exact receipt

inductive Chain : Unified.Wallet → Unified.Wallet → Prop where
  | start (s) : Chain s s
  | next {s t u} : Chain s t → Step t u → Chain s u

theorem noReplay {s t : Unified.Wallet} {serial dest : Nat}
    (safe : Safe s) (receipt : s.credited serial dest) (path : Chain s t) :
    Safe t ∧ ¬ pending t serial dest := by
  have h : Safe t ∧ t.credited serial dest := by
    induction path with
    | start => exact ⟨safe,receipt⟩
    | next _ step ih => exact ⟨preserve ih.1 step, onward ih.2 step⟩
  exact ⟨h.1,fun p => p.2 h.2⟩

-- One control row for the protected timeline and term. Zero means unclaimed.
def claim (winner candidate fence requiredLSN replayLSN : Nat) : Option Nat :=
  if winner = 0 ∧ candidate ≠ 0 ∧ fence = 2 ∧ requiredLSN ≤ replayLSN then
    some candidate else none

theorem uniqueWinner {w c f need seen x} (ok : claim w c f need seen = some x) :
    f = 2 ∧ need ≤ seen ∧ x = c ∧ ∀ d g l m, claim x d g l m = none := by
  unfold claim at *
  split at ok <;> simp_all

-- A sync boundary ends one implicit transaction. A failed group cannot
-- publish even its successful prefix. Earlier confirmed groups survive.
def sync (confirmed group : List Nat) (failed : Bool) :=
  if failed then confirmed else confirmed ++ group

theorem pipeline (before good failed after : List Nat) :
    sync (sync (sync before good false) failed true) after false =
    before ++ good ++ after := rfl

-- Once a query has failed, the remainder of this implicit transaction
-- is skipped. Prefix results in its buffer are still provisional.
structure Group where
  pending : List Nat
  aborted : Bool

def submit (g : Group) (q : Option Nat) : Group :=
  if g.aborted then g else
    match q with
    | none => {g with aborted := true}
    | some id => {g with pending := g.pending ++ [id]}

theorem discard (confirmed pending : List Nat) (suffix : List (Option Nat)) :
    let g := (none :: suffix).foldl submit ⟨pending,false⟩
    sync confirmed g.pending g.aborted = confirmed := by
  have skip : suffix.foldl submit ⟨pending,true⟩ = ⟨pending,true⟩ := by
    induction suffix with
    | nil => rfl
    | cons _ _ ih => exact ih
  change sync confirmed (suffix.foldl submit ⟨pending,true⟩).pending
    (suffix.foldl submit ⟨pending,true⟩).aborted = confirmed
  rw [skip]
  rfl


-- Executable two-ID refinement for the shared PostgreSQL recording.
-- A mask uses 1 and 2 for the calls/candidates, 4 for cell zero.
structure State where
  gate : Nat := 0
  chunks : Nat := 0
  hop : Nat := 0
  cut : Nat := 0
  ha : Nat := 0
  ready : Nat := 1
  winner : Nat := 0
  plan : Nat := 0
  started : Nat := 0
  unknown : Nat := 0
  queued : Nat := 0
  leader : Nat := 0
  active : Nat := 0
  done : Nat := 0
  applied : Nat := 0
  wakes : Nat := 0

def State.frame (s : State) : List Nat :=
  [s.gate,s.chunks,s.hop,s.cut,s.ha,s.ready,s.winner,s.plan,s.started,s.unknown,
   s.queued,s.leader,s.active,s.done,s.applied,s.wakes,
   if s.hop < 2 then 0 else if s.hop < 4 then 1 else 3,
   match s.hop with | 0 => 4 | 2 => 1 | 4 => 2 | _ => 0]

inductive Cmd where
  | seal | copyRow (i : Nat) | enable | transfer | resize
  | catchUp | fail | elect (i : Nat) | promote | readPlan | grant (i : Nat)
  | post (i : Nat) | take | commit | relay (mask : Nat)

def State.live (s : State) := s.ha == 0 || s.ha == 3
def State.ticket (s : State) := if s.gate < 2 then 1 else if s.ha = 3 then 3 else 2
def member (i mask : Nat) : Bool := (i == 1 || i == 2) && (mask &&& i) == i
def handoff (leader queued : Nat) := if queued = 0 then 0 else 3-leader

theorem noLostWake (leader queued : Nat) (valid : leader = 1 ∨ leader = 2) :
    handoff leader queued = 0 ↔ queued = 0 := by
  unfold handoff
  split <;> omega

def step (s : State) (cmd : Cmd) : Option State := do
  match cmd with
  | .seal =>
    guard (s.gate == 0)
    return {s with gate := 1}
  | .copyRow i =>
    guard (s.gate == 1 && member i 3 && !member i s.chunks)
    return {s with chunks := s.chunks ||| i}
  | .enable =>
    guard (s.gate == 1 && s.chunks == 3)
    return {s with gate := 2}
  | .transfer =>
    guard (s.hop < 4 && (if s.hop % 2 == 0 then s.cut == 0 else s.live))
    return {s with hop := s.hop+1}
  | .resize =>
    guard (s.live && s.gate == 2 && ((s.cut == 0 && s.hop >= 3) || (s.cut == 1 && s.hop == 4)))
    return {s with cut := s.cut+1}
  | .catchUp =>
    guard (s.ha != 3 && s.ready != 3)
    return {s with ready := 3}
  | .fail =>
    guard (s.gate == 2 && s.ha < 2)
    return {s with ha := s.ha+1, queued := 0, leader := 0, active := 0}
  | .elect i =>
    let winner ← claim s.winner i s.ha 1 (if member i s.ready then 1 else 0)
    return {s with winner}
  | .promote =>
    guard (s.ha == 2 && s.winner != 0)
    return {s with ha := 3, unknown := s.started - s.done}
  | .readPlan =>
    guard (s.live && s.plan != s.ticket)
    return {s with plan := s.ticket}
  | .grant i =>
    guard (s.live && s.plan == s.ticket && s.gate == 2 && s.cut != 1 && s.hop == 4 &&
      i > 0 && i <= 3 && (s.started &&& i) == 0)
    return {s with started := s.started ||| i}
  | .post i =>
    guard (s.live && member i s.started && !member i (s.done ||| s.active ||| s.queued))
    return {s with queued := s.queued ||| i, leader := if s.leader == 0 then i else s.leader}
  | .take =>
    guard (s.leader != 0 && s.active == 0 && s.queued != 0)
    return {s with active := s.queued, queued := 0}
  | .commit =>
    guard (s.live && s.active != 0)
    return {s with leader := handoff s.leader s.queued, active := 0, unknown := s.unknown - (s.unknown &&& s.active), done := s.done ||| s.active}
  | .relay mask =>
    guard (mask != 0 && (mask &&& (s.done - s.applied)) == mask)
    let a := s.applied ||| mask
    return {s with applied := a, wakes := if a == 3 then 1 else 0}

-- Grouped application uses the union of newly received identities.
def relayIDs (seen : Nat → Prop) (ids : List Nat) : Nat → Prop :=
  fun i => seen i ∨ i ∈ ids

theorem relayOnce (seen : Nat → Prop) (xs ys : List Nat) :
    relayIDs (relayIDs seen xs) (xs ++ ys) = relayIDs seen (xs ++ ys) := by
  funext i
  simp [relayIDs]
  grind

def replay (s : State) : List (Cmd × List Nat) → Bool
  | [] => s.applied == 3 && s.wakes == 1 && s.unknown == 0
  | (c,obs)::rest => match step s c with
    | none => false
    | some t => t.frame == obs && replay t rest

-- The grant, migration, wallet and election barriers hold together over
-- any finite command history, irrespective of the observed SQL schedule.
def Barriers (s : State) : Prop :=
  (s.gate = 2 → s.chunks = 3) ∧
  (s.started ≠ 0 → s.gate = 2 ∧ s.hop = 4) ∧
  (s.cut = 2 → s.hop = 4) ∧
  (s.winner ≠ 0 → s.ha ≥ 2) ∧
  (s.ha = 3 → s.winner ≠ 0)

theorem stable {s t : State} {c : Cmd} (h : Barriers s) (ok : step s c = some t) :
    Barriers t := by
  cases c <;> simp [step,guard,claim] at ok <;> split at ok <;> simp_all [Barriers, failure] <;> grind

-- Publishing, copying, a crash and even promotion cannot manufacture
-- a receipt or erase an unsettled charge. This is independent of liveness.
theorem settlementOnly {s t : State} {c : Cmd} (ok : step s c = some t)
    (changed : s.done ≠ t.done) :
    c = .commit ∧ s.live ∧ s.active ≠ 0 ∧ t.done = s.done ||| s.active := by
  cases c <;> simp [step,guard,claim] at ok <;> split at ok <;>
    simp_all [failure] <;> grind

theorem promotion {s t : State} (ok : step s .promote = some t) :
    s.ha = 2 ∧ s.winner ≠ 0 ∧ t.unknown = s.started - s.done ∧
    t.started = s.started ∧ t.done = s.done := by
  simp [step,guard] at ok
  split at ok <;> simp_all [failure] <;> grind


inductive Reach : State → Prop where
  | start : Reach {}
  | next {s c t} : Reach s → step s c = some t → Reach t

theorem safe {s : State} (h : Reach s) : Barriers s := by
  induction h with
  | start => simp [Barriers]
  | next _ stepOk ih => exact stable ih stepOk

theorem replaySound {s : State} {xs : List (Cmd × List Nat)} (h : Reach s)
    (ok : replay s xs = true) :
    ∃ t, Reach t ∧ Barriers t ∧ t.applied = 3 ∧ t.wakes = 1 ∧ t.unknown = 0 := by
  induction xs generalizing s with
  | nil => exact ⟨s,h,safe h,by simpa [replay,and_assoc] using ok⟩
  | cons x xs ih =>
    obtain ⟨cmd,obs⟩ := x
    simp only [replay] at ok
    cases e : step s cmd with
    | none => simp [e] at ok
    | some t =>
      simp [e] at ok
      exact ih (.next h e) ok.2


end Bifrost.Shared
