import Persistence
import Continuity

/- A logical cut of the proposed protocol. An entry is a confirmed transition
at ONE endpoint. Remote guards read immutable evidence carried by a packet.
We retain evidence indefinitely. A move changes the installation, never the
logical key. Units are identified by (dimension, serial) within a tenant. -/
namespace Bifrost.Five

abbrev UnitId := Nat × Nat
structure Request where
  src : Nat
  dst : Nat
  visit : Nat
  pin : Nat
  bytes : List Nat
  needs : List UnitId
  deriving DecidableEq

-- A fixed namespace of original requests. Only send makes a key visible.
-- Rebinding the same logical ID to a second fingerprint is a conflict.
abbrev Book := Nat → Request

inductive Phase where
  | absent | sent | running | uncertain
  | answered (result : Nat) | ready (result : Nat)
  | applied (result : Nat) | late (result : Nat)
  deriving DecidableEq, Repr

open Phase

def charged : Phase → Prop
  | running | uncertain => True
  | _ => False

def result : Phase → Option Nat
  | answered n | ready n | applied n | late n => some n
  | _ => none

def level : Phase → Nat
  | absent => 0 | sent => 1 | running => 2 | uncertain => 3
  | answered _ => 4 | ready _ => 5 | applied _ | late _ => 6

inductive Work where
  | retransmit | execution | reconcile | reply | wake
  deriving DecidableEq

def successor : Phase → Option Work
  | sent => some .retransmit
  | running => some .execution
  | uncertain => some .reconcile
  | answered _ => some .reply
  | ready _ => some .wake
  | _ => none

structure Route where
  site : Nat
  epoch : Nat
  enabled : Bool
  deriving DecidableEq

structure Ticket where
  site : Nat
  epoch : Nat
  policy : Nat
  owner : Nat
  deriving DecidableEq

-- The balance is derived from leases, never from cached free counts.
-- A retired serial cannot be minted again.
inductive UnitState where
  | unused | owned (version site : Nat) | flying (version dest : Nat) | retired
  deriving DecidableEq

structure Store where
  route : Nat → Route
  policy : Nat
  owner : Nat
  visit : Nat → Nat
  phase : Nat → Phase
  todo : Nat → Option Work
  units : UnitId → UnitState
  frozen : Bool

def initial (placements : Nat → Nat) : Store :=
  ⟨fun b => ⟨placements b,0,true⟩,0,0,fun _ => 0, fun _ => absent,
   fun _ => none, fun _ => .unused,false⟩

def put {K V : Type} [DecidableEq K] (f : K → V) (i : K) (v : V) :=
  fun j => if j = i then v else f j

def authorized (s : Store) (b : Nat) (t : Ticket) : Prop :=
  s.route b = ⟨t.site,t.epoch,true⟩ ∧ s.policy = t.policy ∧ s.owner = t.owner

theorem exclusive {s b x y} (a : authorized s b x) (d : authorized s b y) : x = y := by
  cases x; cases y
  simp only [authorized] at *
  grind

def holds (m : Book) (s : Store) (i : Nat) (u : UnitId) :=
  charged (s.phase i) ∧ u ∈ (m i).needs

def free (m : Book) (s : Store) (u : UnitId) := ∀ i, ¬ holds m s i u

def available (m : Book) (s : Store) (i : Nat) :=
  s.frozen = false ∧ (m i).needs ≠ [] ∧
  ∀ u ∈ (m i).needs, free m s u ∧
    ∃ v, s.units u = .owned v (s.route (m i).dst).site

structure Safe (m : Book) (s : Store) : Prop where
  discover : ∀ i, s.todo i = successor (s.phase i)
  backed : ∀ i, charged (s.phase i) →
    (s.route (m i).dst).enabled = true ∧ (m i).needs ≠ [] ∧
      ∀ u ∈ (m i).needs, ∃ v, s.units u = .owned v (s.route (m i).dst).site
  disjoint : ∀ i j u, holds m s i u → holds m s j u → i = j

-- The endpoint writing is explicit. Reply delivery never writes the target.
-- 0 denotes cancellation. Loss of a worker can only quarantine its charge.
inductive Flow (r : Request) (current : Nat) : Nat → Phase → Phase → Prop where
  | send : Flow r current r.src absent sent
  | start : Flow r current r.dst sent running
  | cancel : Flow r current r.dst sent (answered 0)
  | lost : Flow r current r.dst running uncertain
  | finish (n) : Flow r current r.dst running (answered n)
  | resolve (n) : Flow r current r.dst uncertain (answered n)
  | receive (n) (same : current = r.visit) :
      Flow r current r.src (answered n) (ready n)
  | apply (n) (same : current = r.visit) :
      Flow r current r.src (ready n) (applied n)
  | old (n) (replaced : current ≠ r.visit) :
      Flow r current r.src (answered n) (late n)
  | superseded (n) (replaced : current ≠ r.visit) :
      Flow r current r.src (ready n) (late n)

theorem increasing {r g b p q} (h : Flow r g b p q) :
    level p < level q ∧ (∀ n, result p = some n → result q = some n) := by
  cases h <;> simp [level,result]

-- No ACK transition restores ownership. Exact serial, receiver and
-- predecessor are checked even on retries. Credit stays enabled in freeze.
inductive Funds : Bool → UnitState → UnitState → Prop where
  | issue (c) : Funds true .unused (.owned 0 c)
  | debit (v c d) : Funds false (.owned v c) (.flying (v+1) d)
  | credit (f v d) : Funds f (.flying v d) (.owned v d)
  | retire (v c) : Funds true (.owned v c) .retired

def update (s : Store) (i : Nat) (p : Phase) :=
  {s with phase := put s.phase i p, todo := put s.todo i (successor p)}

def relocate (s : Store) (b : Nat) (r : Route) :=
  {s with route := put s.route b r}

-- The transition that charges acquires the entire vector by one update.
-- The transition that settles a holder is keyed by the original invocation.
-- A replacement has a new ID. Provider resolution is trusted, never a timer.
inductive Step (m : Book) : Store → Option Nat → Store → Prop where
  | call (s : Store) (i b : Nat) (t : Ticket) (packet : Request) (q : Phase)
      (key : packet = m i) (auth : authorized s b t)
      (flow : Flow packet (s.visit packet.src) b (s.phase i) q)
      (fresh : s.phase i = absent → packet.visit = s.visit packet.src ∧ packet.pin = s.policy)
      (funding : q = running → available m s i)
      (gate : q = running → (s.route packet.dst).enabled = true) :
      Step m s (some i) (update s i q)
  | balance (s : Store) (u x) (idle : free m s u)
      (move : Funds s.frozen (s.units u) x) :
      Step m s none {s with units := put s.units u x}
  | freeze (s : Store) (openBudget : s.frozen = false) :
      Step m s none {s with frozen := true}
  | resize (s : Store) (stopped : s.frozen = true)
      (drained : ∀ u n c, s.units u ≠ .flying n c) :
      Step m s none {s with frozen := false}
  | closeGate (s : Store) (b : Nat) (t : Ticket) (auth : authorized s b t)
      (empty : ∀ i, (m i).dst = b → ¬ charged (s.phase i)) :
      Step m s none (relocate s b {s.route b with enabled := false})
  | install (s : Store) (b e c pol : Nat)
      (closed : (s.route b).enabled = false) (expected : e = (s.route b).epoch)
      (current : pol = s.policy) :
      Step m s none (relocate s b ⟨c,e+1,true⟩)
  | cut (s : Store) (readyCut : ∀ b, (s.route b).enabled = true) :
      Step m s none {s with policy := s.policy+1}
  | replace (s : Store) (b t) (auth : authorized s b t) :
      Step m s none {s with visit := put s.visit b (s.visit b+1)}
  | restart (s : Store) : Step m s none {s with owner := s.owner+1}

variable {m : Book} {s t : Store} {slot : Option Nat}

theorem boot (m : Book) (p) : Safe m (initial p) := by
  constructor <;> simp [initial,holds,charged,successor]

private theorem moveSafe (h : Safe m s) (b : Nat) (r : Route)
    (empty : ∀ i, (m i).dst = b → ¬charged (s.phase i)) :
    Safe m (relocate s b r) := by
  refine ⟨h.discover,?_,h.disjoint⟩
  intro i held
  have ne : (m i).dst ≠ b := fun eq => empty i eq held
  simpa [relocate,put,ne] using h.backed i held

private theorem callSafe (h : Safe m s) (i : Nat) (q : Phase)
    (g : (s.route (m i).dst).enabled = true ∨ ¬charged q)
    (fund : charged q → charged (s.phase i) ∨ available m s i) :
    Safe m (update s i q) := by
  have keep (k : Nat) (u : UnitId) (a : holds m (update s i q) k u) :
      holds m s k u ∨ (k = i ∧ free m s u) := by
    by_cases e : k = i
    · subst k
      have x : charged q := by simpa [update,put] using a.1
      rcases fund x with old | new
      · exact Or.inl ⟨old,a.2⟩
      · exact Or.inr ⟨rfl,(new.2.2 u a.2).1⟩
    · exact Or.inl (by simpa [holds,update,put,e] using a)
  constructor
  · intro k
    by_cases e : k = i <;> simp [update,put,e,h.discover]
  · intro k held
    by_cases e : k = i
    · subst k
      have x : charged q := by simpa [update,put] using held
      rcases fund x with old | new
      · exact h.backed i old
      · exact ⟨g.resolve_right (fun n => n x),new.2.1,fun u mem => (new.2.2 u mem).2⟩
    · exact h.backed k (by simpa [update,put,e] using held)
  · intro j k u a b
    rcases keep j u a with aj | ⟨ej,fj⟩ <;> rcases keep k u b with ak | ⟨ek,fk⟩
    · exact h.disjoint j k u aj ak
    · exact (fk j aj).elim
    · exact (fj k ak).elim
    · exact ej.trans ek.symm

private theorem retainedCharge {r g b p q} (f : Flow r g b p q) (ne : q ≠ running) (c : charged q) :
    charged p := by cases f <;> simp_all [charged]

theorem preserve (h : Safe m s) (step : Step m s slot t) : Safe m t := by
  cases step with
  | call i b ticket packet q key auth flow fresh funding gate =>
    subst packet
    apply callSafe h
    · by_cases e : q = running
      · exact .inl (gate e)
      · by_cases c : charged q
        · have old : charged (s.phase i) := retainedCharge flow e c
          exact .inl (h.backed i old).1
        · exact .inr c
    · intro a
      by_cases e : q = running
      · exact .inr (funding e)
      · exact .inl (retainedCharge flow e a)
  | balance u x idle =>
    refine ⟨h.discover,?_,h.disjoint⟩
    intro i held
    obtain ⟨op,n,owns⟩ := h.backed i held
    refine ⟨op,n,fun v mem => ?_⟩
    have ne : v ≠ u := fun eq => idle i ⟨held,eq ▸ mem⟩
    simpa [put,ne] using owns v mem
  | closeGate b _ _ empty => exact moveSafe h b _ empty
  | install b _ _ _ closed =>
    apply moveSafe h
    intro i eq held
    have good := (h.backed i held).1
    simp [eq,closed] at good
  | _ => exact ⟨h.discover,h.backed,h.disjoint⟩


-- Phase rank counts irreversible milestones. A start, choice of result
-- and application each cross a different threshold, at most once.
theorem effect (a : Step m s slot t) (i : Nat) :
    (slot = some i → level (s.phase i) < level (t.phase i)) ∧
    (slot ≠ some i → t.phase i = s.phase i) ∧
    (∀ n, result (s.phase i) = some n → result (t.phase i) = some n) := by
  cases a with
  | call j _ _ _ _ _ _ flow =>
    by_cases e : i = j
    · subst j
      simpa [update,put] using increasing flow
    · simp [update,put,e,Ne.symm e]
  | _ => simp [relocate]

theorem mandate (a : Step m s slot t) (b : Nat) :
    (s.route b).epoch ≤ (t.route b).epoch ∧ s.policy ≤ t.policy ∧ s.owner ≤ t.owner ∧
    ((s.route b).site ≠ (t.route b).site → (s.route b).epoch < (t.route b).epoch) := by
  cases a with
  | install k _ _ _ _ e =>
    by_cases eq : b = k <;> simp [relocate,put,eq,e]
  | closeGate k =>
    by_cases eq : b = k <;> simp [relocate,put,eq]
  | _ => simp [update]

theorem current {i} (a : Step m s (some i) t) :
    ∃ b ticket, authorized s b ticket ∧
      Flow (m i) (s.visit (m i).src) b (s.phase i) (t.phase i) ∧
      (s.phase i = absent → (m i).visit = s.visit (m i).src ∧ (m i).pin = s.policy) := by
  cases a with
  | call _ b ticket packet q key auth flow fresh =>
    subst packet
    exact ⟨b,ticket,auth,by simpa [update,put] using flow,fresh⟩

-- The version is also a rank for in-flight certificates. An identical
-- credit cannot be applied twice, even after an onward transfer/retirement.
def past (v : Nat) : UnitState → Prop
  | .unused => False
  | .owned n _ => v ≤ n
  | .flying n _ => v < n
  | .retired => True

theorem noReplay (a : Step m s slot t) (u : UnitId) (v : Nat)
    (done : past v (s.units u)) : past v (t.units u) := by
  cases a with
  | balance k x _ f =>
    by_cases e : u = k
    · subst k
      simp only [put,↓reduceIte]
      generalize eq : s.units u = old at f done
      generalize s.frozen = frozen at f
      cases f <;> simp [past] at * <;> omega
    · simpa [put,e] using done
  | _ => exact done

-- A finite census of different holders for one dimension cannot exceed
-- the number of its issued units. U represents that dimension's inventory.
theorem budget (h : Safe m s) (ids : List Nat) (U : List UnitId)
    (distinct : ids.Nodup) (pick : Nat → UnitId)
    (inUse : ∀ i ∈ ids, holds m s i (pick i))
    (issued : ∀ i ∈ ids, pick i ∈ U) : ids.length ≤ U.length := by

  induction ids generalizing U with
  | nil => simp
  | cons i ids ih =>
    obtain ⟨absent,rest⟩ := List.nodup_cons.mp distinct
    have first := issued i (by simp)
    have less := ih (U.erase (pick i)) rest
      (fun j mem => inUse j (by simp [mem])) (by
        intro j mem
        have pair := inUse j (by simp [mem])
        have ne : pick j ≠ pick i := by
          intro eq
          have eqid := h.disjoint j i (pick j) pair (eq.symm ▸ inUse i (by simp))
          exact absent (eqid ▸ mem)
        exact (List.mem_erase_of_ne ne).mpr (issued j (by simp [mem])))
    rw [List.length_erase_of_mem first] at less
    have nonempty := List.length_pos_of_mem first
    simp only [List.length_cons]
    omega

theorem recover (h : Safe m s) (i : Nat)
    (unfinished : 0 < level (s.phase i) ∧ level (s.phase i) < 6) :
    ∃ work, s.todo i = some work := by
  rw [h.discover]
  generalize e : s.phase i = p at *
  cases p <;> simp_all [successor,level]

-- A charged invocation cannot move, even when its worker is unreachable.
theorem fixed (h : Safe m s) (a : Step m s slot t) (i : Nat)
    (used : charged (s.phase i)) : t.route (m i).dst = s.route (m i).dst := by
  cases a with
  | closeGate b _ _ empty =>
    have ne : (m i).dst ≠ b := fun e => empty i e used
    simp [relocate,put,ne]
  | install b _ _ _ closed =>
    have ne : (m i).dst ≠ b := by
      intro e
      have h' := (h.backed _ used).1
      simp [e,closed] at h'
    simp [relocate,put,ne]
  | _ => rfl


-- The original receiver can settle an outstanding debit even while the
-- budget is closed. No charged job can overlap this transition.
theorem creditDuringFreeze (h : Safe m s) {u v c} (sent : s.units u = .flying v c) :
    free m s u ∧ Step m s none {s with units := put s.units u (.owned v c)} := by
  have idle : free m s u := by
    intro i held
    obtain ⟨_,owned⟩ := (h.backed i held.1).2.2 u held.2
    rw [sent] at owned
    contradiction
  exact ⟨idle, .balance _ _ _ idle (by rw [sent]; exact .credit _ _ _)⟩

theorem receiver {f v c x} (a : Funds f (.flying v c) x) : x = .owned v c := by
  cases a
  rfl

-- A delayed completion on any other key cannot free an existing holder.
theorem staleRelease (a : Step m s slot t) (i : Nat) (u : UnitId)
    (held : holds m s i u) (other : slot ≠ some i) : holds m t i u :=
  ⟨by rw [(effect a i).2.1 other]; exact held.1,held.2⟩

end Bifrost.Five
