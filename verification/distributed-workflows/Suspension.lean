import Kernel
import Continuity

/- A lifecycle controller can disappear. Its alarm and the storage transaction
   have independent failure boundaries. All times below are storage samples. -/
namespace Bifrost.Suspension
open Kernel

inductive Duty where
  | due (atTime : Nat)
  | ingress
  | operator
  | missing
  deriving DecidableEq, Repr

-- A handoff to another actor must either name the actor's timer or have
-- durable ingress. An unknown successor is never treated as idle.
def project (w : Writes) (next : Nat) : List Duty :=
  let body := match w.work with
    | 0 => []
    | 1 | 2 | 3 | 4 | 8 | 9 | 10 => [.due next]
    | 5 | 6 | 7 => [.ingress]
    | 11 => [.operator]
    | _ => [.missing]
  if w.outbox = 0 then body else .due next :: body

def Covered (w : Writes) : Prop :=
  ∀ n, Duty.missing ∉ project w n ∧ (project w n = [] → w.work = 0 ∧ w.outbox = 0)

theorem successor (op : Locality.Op) : Covered (spec op) := by
  intro n
  cases op <;> simp [spec, project]

def Valid (s : Image) : Prop := ∀ k w, s k = some w → Covered w

private theorem preserve {s : Image} (valid : Valid s) (i : Item) : Valid (put s i) := by
  intro k w h
  unfold put at h
  split at h
  · cases e : applyRow i.2 with
    | accepted v =>
      simp [e] at h
      rw [← h, ← (guarded.mp e).2.2.2.2.2]
      exact successor _
    | _ => simp [e] at h
  · exact valid k w h

theorem committed {s : Image} (valid : Valid s) (b xs commit) :
    Valid (transaction s b xs commit).1 := by
  simp only [transaction]
  split
  · rename_i cond
    clear cond
    show Valid (xs.foldl put s)
    induction xs generalizing s with
    | nil => exact valid
    | cons i xs ih => exact ih (preserve valid i)
  · exact valid

-- A NULL not_before maps to the sample, a lease maps to expiry even
-- when owned by the departing process. Never filter on process identity.
def earliest : List Duty → Option Nat
  | [] => none
  | .due t :: tail => some (min t ((earliest tail).getD t))
  | _ :: tail => earliest tail

theorem minimum (xs : List Duty) (n : Nat) :
    (∃ t, earliest xs = some t ∧ t ≤ n) ↔ ∃ t ≤ n, Duty.due t ∈ xs := by
  induction xs with
  | nil => simp [earliest]
  | cons d tail ih =>
    cases d with
    | due t =>
      have add : (∃ u ≤ n, Duty.due u ∈ Duty.due t :: tail) ↔
          (t ≤ n ∨ ∃ u ≤ n, Duty.due u ∈ tail) := by
        constructor
        · rintro ⟨u, le, mem⟩
          simp only [List.mem_cons, Duty.due.injEq] at mem
          rcases mem with rfl | m
          · exact .inl le
          · exact .inr ⟨u, le, m⟩
        · rintro (le | ⟨u, le, mem⟩)
          · exact ⟨t, le, by simp⟩
          · exact ⟨u, le, by simp [mem]⟩
      rw [add, ← ih]
      cases e : earliest tail <;> simp [earliest, e] <;> omega
    | _ => simpa [earliest] using ih

inductive Plan where
  | unavailable | ready | scheduled (deadline : Nat) | idle
  deriving DecidableEq, Repr

def read (now : Nat) (xs : List Duty) : Plan :=
  if .missing ∈ xs then .unavailable else
  match earliest xs with
  | none => .idle
  | some t => if t ≤ now then .ready else .scheduled t

-- An unclaimed slot is a pool-wide cleanup obligation. A live slot
-- belongs to its own service until that service can recover the lease.
def slotDuties (now : Nat) (matchesRun inScope : Bool) (expiry : Option Nat) : List Duty :=
  match matchesRun, expiry with
  | true, some t => if inScope then [.due t] else []
  | _, _ => [.due now]

theorem orphanWakes (now : Nat) (matchesRun inScope : Bool) (expiry : Option Nat) (xs : List Duty)
    (orphan : matchesRun = false ∨ expiry = none) (complete : Duty.missing ∉ xs) :
    read now (slotDuties now matchesRun inScope expiry ++ xs) = .ready := by
  have repair : slotDuties now matchesRun inScope expiry = [.due now] := by
    cases matchesRun <;> cases expiry <;> simp_all [slotDuties]
  rw [repair]
  simp [read, complete, earliest]
  exact Nat.min_le_left _ _

theorem liveSlot (now expiry : Nat) (inScope : Bool) :
    read now (slotDuties now true inScope (some expiry)) =
      (if inScope then (if expiry ≤ now then .ready else .scheduled expiry) else .idle) := by
  cases inScope <;> simp [read, slotDuties, earliest]

-- The queue planner can skip the tenant lookup at a non-binding tenant
-- limit. Compare against adding this grant to both counters. Queue depth
-- and pending limits are irrelevant after the work has been accepted.
abbrev room (slots perTenant used owned : Nat) : Prop :=
  used < slots ∧ (slots ≤ perTenant ∨ owned < perTenant)

theorem executionRoom {slots perTenant used owned : Nat} (subset : owned ≤ used) :
    room slots perTenant used owned ↔ used + 1 ≤ slots ∧ owned + 1 ≤ perTenant := by
  unfold room
  omega

-- A switch to carriers cannot take over a direct lease. Refuse an
-- incompatible owner before serving, even after its deadline. A missing
-- release is the only case in which startup reduces occupancy.
def afterSwitch (matchesRun inScope : Bool) (expiry : Option Nat) (used : Nat) : Option Nat :=
  match matchesRun, expiry with
  | true, some _ => if inScope then none else some used
  | _, _ => some (used - 1)

theorem keepDirect (inScope : Bool) (expiry used : Nat) :
    afterSwitch true inScope (some expiry) used = (if inScope then none else some used) := by
  rfl

theorem freeLastSlot {slots : Nat} (positive : 0 < slots) (matchesRun inScope : Bool)
    (expiry : Option Nat) (lost : matchesRun = false ∨ expiry = none) :
    ¬room slots slots slots slots ∧
    ∃ used, afterSwitch matchesRun inScope expiry slots = some used ∧
      used + 1 = slots ∧ room slots slots used used := by
  have release : afterSwitch matchesRun inScope expiry slots = some (slots - 1) := by
    cases matchesRun <;> cases expiry <;> simp_all [afterSwitch]
  unfold room
  refine ⟨?_, slots - 1, release, ?_, ?_⟩ <;> omega

theorem noFalseIdle {now xs} (h : read now xs = .idle) :
    Duty.missing ∉ xs ∧ ∀ t, Duty.due t ∉ xs := by
  unfold read at h
  split at h
  · contradiction
  · rename_i ok
    refine ⟨ok, fun t mem => ?_⟩
    obtain ⟨u, e, _⟩ := (minimum xs t).mpr ⟨t, Nat.le_refl _, mem⟩
    simp [e] at h
    split at h <;> contradiction

theorem noLateAlarm {now xs t} (h : read now xs = .scheduled t) :
    Duty.missing ∉ xs ∧ now < t ∧ ∀ u, Duty.due u ∈ xs → t ≤ u := by
  unfold read at h
  split at h
  · contradiction
  · rename_i ok
    cases e : earliest xs with
    | none => simp [e] at h
    | some v =>
      simp [e] at h
      split at h
      · contradiction
      · rename_i future
        injection h with ht
        subst t
        refine ⟨ok, Nat.lt_of_not_ge future, fun u mem => ?_⟩
        obtain ⟨x, hx, le⟩ := (minimum xs u).mpr ⟨u, Nat.le_refl _, mem⟩
        rw [e] at hx
        exact Option.some.inj hx ▸ le

-- The run or the latest checkpoint may carry the staged dispatch.
-- A queue, slot or open intent has a separate wake source.
def checkpointDuties (onRun latest owned : Bool) (updated grace : Nat) : List Duty :=
  if (onRun || latest) && !owned then [.due (updated + grace)] else []

theorem checkpointEligible (onRun latest owned : Bool) (updated grace now : Nat) :
    read now (checkpointDuties onRun latest owned updated grace) = .ready ↔
      (onRun = true ∨ latest = true) ∧ owned = false ∧ updated + grace ≤ now := by
  cases onRun <;> cases latest <;> cases owned <;>
    simp [checkpointDuties, read, earliest] <;> split <;> simp_all

theorem checkpointCovered {onRun latest : Bool} (staged : onRun = true ∨ latest = true)
    (updated grace now : Nat) (other : List Duty) :
    read now (checkpointDuties onRun latest false updated grace ++ other) ≠ .idle := by
  intro idle
  apply (noFalseIdle idle).2 (updated + grace)
  rcases staged with h | h <;> simp [checkpointDuties, h]

-- Admission linearizes under one lock. An admitted writer keeps its
-- ticket until its transaction ends, even if the handler has returned.
structure Gate where
  closed : Bool
  writers : Nat
  permits : Nat
  deriving DecidableEq, Repr

inductive Callback where
  | enter | close | commit | rollback

def callback (g : Gate) : Callback → Gate
  | .enter => if g.closed then g else {g with writers := g.writers + 1}
  | .close => {g with closed := true}
  | .commit => if g.writers = 0 then g else
      {g with writers := g.writers - 1, permits := g.permits + 1}
  | .rollback => {g with writers := g.writers - 1}

def ledger (g : Gate) : Option Nat :=
  if g.closed && g.writers == 0 then some g.permits else none

theorem finalLedger {g : Gate} {n : Nat} (sample : ledger g = some n) (events : List Callback) :
    events.foldl callback g = g ∧ g.permits = n := by
  simp [ledger] at sample
  obtain ⟨⟨closed, drained⟩, permits⟩ := sample
  refine ⟨?_, permits⟩
  induction events with
  | nil => rfl
  | cons event rest ih =>
    have same : callback g event = g := by
      cases g
      cases event <;> simp_all [callback]
    rw [List.foldl_cons, same, ih]

-- A single fired timer remains owned while the decision is unknown.
inductive Sweep where
  | waiting | localOwner | transferred
  deriving DecidableEq, Repr

def wakeOwner : Option Bool → Sweep
  | none => .waiting
  | some false => .localOwner
  | some true => .transferred

theorem wakeRetained (decision : Option Bool) :
    (wakeOwner decision = .waiting ↔ decision = none) ∧
    (wakeOwner decision = .localOwner ↔ decision = some false) ∧
    (wakeOwner decision = .transferred ↔ decision = some true) := by
  cases decision with
  | none => simp [wakeOwner]
  | some accepted => cases accepted <;> simp [wakeOwner]

-- One key, permanently bound to the request digest. Delivery can be
-- repeated after loss of either acknowledgement. The pending copy can
-- be dropped only after the transactional receipt exists.
structure Inbox where
  pending : Bool
  receipt : Bool
  admits : Nat
  deriving DecidableEq

inductive Delivery where
  | retry | commit | forget | crash

def deliver (s : Inbox) : Delivery → Inbox
  | .commit => if s.pending && !s.receipt then { s with receipt := true, admits := s.admits + 1 } else s
  | .forget => if s.receipt then { s with pending := false } else s
  | _ => s

def Retained (s : Inbox) : Prop :=
  (s.pending = true ∨ s.receipt = true) ∧ s.admits = (if s.receipt then 1 else 0)

theorem retained (events : List Delivery) :
    Retained (events.foldl deliver ⟨true, false, 0⟩) := by
  suffices ∀ s, Retained s → Retained (events.foldl deliver s) from
    this _ (by simp [Retained])
  induction events with
  | nil => exact fun _ h => h
  | cons d events ih =>
    rintro ⟨p,r,n⟩ h
    apply ih
    cases d <;> cases p <;> cases r <;> simp_all [Retained, deliver]

-- Generation changes on start, on accepted ingress, and on any earlier hint.
-- Each successful install consumes its ticket, including an idle plan.
structure Control where
  generation : Nat
  enabled : Bool
  pending : Bool
  alarm : Option Nat
  deriving DecidableEq

def arm (c : Control) (t : Nat) : Control :=
  { c with generation := c.generation + 1, alarm := some (min t (c.alarm.getD t)) }

def install (c : Control) (ticket inFlight : Nat) (p : Plan) : Option Control :=
  if ticket ≠ c.generation ∨ !c.enabled ∨ c.pending ∨ inFlight ≠ 0 then none else
  match p with
  | .idle => some { c with generation := ticket + 1, alarm := none }
  | .scheduled t => some { c with generation := ticket + 1, alarm := some t }
  | _ => none

theorem handoff {c t n p next} (ok : install c t n p = some next) :
    t = c.generation ∧ c.enabled = true ∧ c.pending = false ∧ n = 0 ∧
    next.generation = t+1 ∧
    ((p = .idle ∧ next.alarm = none) ∨ ∃ u, p = .scheduled u ∧ next.alarm = some u) := by
  unfold install at ok
  split at ok
  · contradiction
  · rename_i h
    cases p <;> simp_all <;> subst next <;> simp

-- Compose a real sample and the controller commit. In particular, the
-- existence of a ticket alone never licenses exit with overdue work.
theorem sampledExit {c ticket count now xs next}
    (ack : install c ticket count (read now xs) = some next) :
    Duty.missing ∉ xs ∧
    ∀ due, Duty.due due ∈ xs → now < due ∧ ∃ target, next.alarm = some target ∧ target ≤ due := by
  rcases handoff ack with ⟨_, _, _, _, _, (⟨idle, _⟩ | ⟨t, scheduled, target⟩)⟩
  · have h := noFalseIdle idle
    exact ⟨h.1, fun due mem => False.elim (h.2 due mem)⟩
  · obtain ⟨complete, future, first⟩ := noLateAlarm scheduled
    exact ⟨complete, fun due mem =>
      ⟨Nat.lt_of_lt_of_le future (first due mem), t, target, first due mem⟩⟩

-- The durable stop receipt is independent of the mutable alarm. At a
-- stopping controller an unrelated reply cannot authorize admission.
structure StopRequest where
  host : Nat
  ticket : Nat
  plan : Plan
  deriving DecidableEq

inductive Admission where
  | openHost | paused | draining
  deriving DecidableEq

inductive DuringReply where
  | lost | earlier (atTime : Nat) | accept | reply (request : StopRequest)

def reconcile (sent : StopRequest) (stored : Option StopRequest)
    (s : Admission × Control) : DuringReply → Admission × Control
  | .lost => s
  | .earlier t => (s.1, arm s.2 t)
  | .accept => (s.1, { s.2 with pending := true })
  | .reply request =>
    if request ≠ sent then s else
    match stored with
    | none => (.openHost, s.2)
    | some receipt => if receipt = request then (.draining, s.2) else s

-- An arbitrary prefix of lost replies, foreign replies, arrivals, alarm
-- changes and exact retries cannot reopen a committed stop. The matching
-- replay always acknowledges it without changing any intervening state.
theorem retryAfterLoss {c t n p next} (ok : install c t n p = some next)
    (host : Nat) (events : List DuringReply) :
    let request : StopRequest := ⟨host, t, p⟩
    let step := reconcile request (some request)
    let after := events.foldl step (.paused, next)
    after.1 ≠ .openHost ∧ step after (.reply request) = (.draining, after.2) ∧
      next.generation = t + 1 := by
  let request : StopRequest := ⟨host, t, p⟩
  let step := reconcile request (some request)
  have closed : ∀ state : Admission × Control, state.1 ≠ .openHost →
      (events.foldl step state).1 ≠ .openHost := by
    induction events with
    | nil => exact fun _ h => h
    | cons e _ ih =>
      intro s h
      rw [List.foldl_cons]
      apply ih
      cases e with
      | reply r =>
        by_cases same : r = request
        · subst r
          simp [step, reconcile]
        · simpa [step, reconcile, same] using h
      | _ => exact h
  exact ⟨closed (.paused, next) (by simp), by simp [reconcile], (handoff ok).2.2.2.2.1⟩

theorem rejectedStop (sent : StopRequest) (c : Control) :
    reconcile sent none (.paused, c) (.reply sent) = (.openHost, c) := by
  simp [reconcile]

-- SQL takes the greatest prerequisite time within an item and the least
-- across items. Reversing either comparison breaks this equivalence.
def eligibleAfter (bounds : List Nat) : Nat := bounds.foldr max 0

theorem prerequisites (bounds : List Nat) (now : Nat) :
    eligibleAfter bounds ≤ now ↔ ∀ bound ∈ bounds, bound ≤ now := by
  induction bounds with
  | nil => simp [eligibleAfter]
  | cons a rest ih =>
    change max a (eligibleAfter rest) ≤ now ↔ _
    rw [List.forall_mem_cons, ← ih]
    omega

theorem earlierHint (c : Control) (u n p) :
    install (arm c u) c.generation n p = none ∧
    ∃ t ≤ u, (arm c u).alarm = some t ∧ ∀ prev, c.alarm = some prev → t ≤ prev := by
  simp [arm, install]
  cases c.alarm with
  | none => simp
  | some v => exact ⟨min u v, by omega, rfl, by simp; omega⟩

inductive Effect where
  | fresh | uncertain | observed | review
  deriving DecidableEq

-- Unknown provider outcome survives a host crash. The caller needs either
-- an authoritative reconciliation or a provider idempotency guarantee.
def permit (r : Input) (enabled : Bool) (state : Effect) (safe : Bool) : Bool :=
  enabled && (state == .fresh || (state == .uncertain && safe)) &&
    match applyRow r with
    | .accepted _ => true
    | _ => false

theorem fenced {r enabled state safe} (h : permit r enabled state safe = true) :
    enabled = true ∧ r.current = r.expected ∧ r.authorized = true ∧ r.now < r.expiry ∧
    (state = .uncertain → safe = true) := by
  cases e : applyRow r with
  | accepted w =>
    obtain ⟨_,a,g,l,_⟩ := guarded.mp e
    cases state <;> simp_all [permit]
  | _ => simp [permit,e] at h

-- Once a probe can read a continuously due item, the next successful
-- probe, start and service turns strictly reduce its remaining distance.
inductive Stage where
  | asleep | requested | running | selected
  deriving DecidableEq

def distance : Stage → Nat
  | .asleep => 3
  | .requested => 2
  | .running => 1
  | .selected => 0

def turn : Stage → Stage
  | .asleep => .requested
  | .requested => .running
  | _ => .selected

theorem recoveryTurn {s} (pending : s ≠ Stage.selected) :
    distance (turn s) < distance s := by cases s <;> simp_all [distance, turn]

theorem service (run : Nat → Continuity.State) (ready : Nat → Nat → Prop)
    (slot : Nat → Option Nat)
    (moves : ∀ n, Continuity.Step (run n) (ready n) (slot n) (run (n+1)))
    (productive : ∀ k, ∃ n, k < Continuity.count slot n)
    (i start : Nat) (member : i ∈ (run start).durable.order)
    (obligations : Nat → List Duty)
    (due : ∀ n ≥ start, ∃ t ≤ n, Duty.due t ∈ obligations n)
    (eligible : ∀ n, (∃ t, earliest (obligations n) = some t ∧ t ≤ n) → ready n i) :
    ∃ n ≥ start, slot n = some i :=
  Continuity.noStarvation run ready slot moves productive i start member
    (fun n hn => eligible n ((minimum _ _).mpr (due n hn)))

end Bifrost.Suspension
