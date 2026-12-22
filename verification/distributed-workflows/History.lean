import Five

namespace Bifrost.Five
open Phase

-- Encoding of the dispatch decisions at one logical visit. Start is a
-- claim of a queued target. Uncertainty parks the effect for resolution.
def opcode : Phase → Locality.Op
  | absent | sent => .request
  | running => .rotate
  | uncertain => .review
  | answered _ => .reply
  | ready _ => .resumeCall
  | applied _ => .finish
  | late _ => .late

structure Entry where
  id : Nat
  bucket : Nat
  ticket : Ticket
  before : Phase
  after : Phase
  request : Persistence.Request
  image : Persistence.Receipt

-- Bind decoded data to the logical operation at the current installation.
def bound (m : Book) (e : Entry) :=
  let c := e.request.pinned
  c.scope = e.bucket ∧ c.call = e.id ∧ c.pin = (m e.id).pin ∧
  c.epoch = e.ticket.epoch ∧ c.term = e.ticket.owner ∧
  c.input = (m e.id).bytes ∧ c.visit = (m e.id).visit ∧
  c.rev = level e.before ∧ e.request.node.op = opcode e.after ∧
  (e.request.program.digest = c.pin ∧ e.request.index = c.pc ∧ c.peer = (m e.id).dst) ∧
  (∀ n, result e.after = some n → c.result = [n])

def check (m : Book) (s : Store) (e : Entry) :=
  authorized s e.bucket e.ticket ∧ bound m e ∧ e.before = s.phase e.id ∧
  Flow (m e.id) (s.visit (m e.id).src) e.bucket e.before e.after ∧
  (e.before = absent → (m e.id).visit = s.visit (m e.id).src ∧ (m e.id).pin = s.policy) ∧
  (e.after = running → available m s e.id) ∧
  Persistence.install e.request none = some e.image

def commit (s : Store) (e : Entry) := update s e.id e.after

theorem legal {m s e} (ok : check m s e) : Step m s (some e.id) (commit s e) := by
  obtain ⟨auth,_,eq,f,fresh,funding,_⟩ := ok
  refine .call _ _ e.bucket e.ticket (m e.id) _ rfl auth (eq ▸ f) (eq ▸ fresh) funding ?_
  intro run
  have dst {r : Request} {g b p q} (a : Flow r g b p q) (x : q = running) :
      b = r.dst := by cases a <;> simp_all
  rw [← dst f run,auth.1]

-- Facts tied to the precise state before the statement. No assertion
-- that its ticket, visit or lease is still current at observation time.
def Correct (m : Book) (e : Entry) :=
  let r := e.request
  (∃ s, check m s e) ∧ bound m e ∧ r.supplied = r.pinned ∧
  r.locked = true ∧ r.sample < r.expiry ∧
  r.proposed = Locality.plan r.node r.pinned.logical ∧
  (∀ a ∈ Payload.obligations r.node, r.bindings a.2 = some e.bucket) ∧
  e.image = Payload.reference r.pinned (opcode e.after)

theorem correct {m s e} (ok : check m s e) : Correct m e := by
  have b := ok.2.1
  obtain ⟨same,locked,_,clock,plan,scope,payload⟩ :=
    Persistence.accepted ok.2.2.2.2.2.2
  exact ⟨⟨s,ok⟩,b,same,locked,clock,plan,fun a h => by rw [← b.1]; exact scope a h,
    by rw [← b.2.2.2.2.2.2.2.2.1]; exact payload⟩

-- Each authority may separately have a locally visible suffix. We model
-- one outstanding transaction per site here. Prefix handles arbitrary
-- suffix lengths. An unobserved transaction linearizes only when covered.
structure World where
  db : Store
  tentative : Nat → Option Entry
  journal : Nat → List Entry
  published : Entry → Prop

def start (p : Nat → Nat) : World :=
  ⟨initial p,fun _ => none,fun _ => [],fun _ => False⟩

def recorded (w : World) (e : Entry) := e ∈ w.journal e.ticket.site

def confirm (w : World) (e : Entry) :=
  {w with
    db := commit w.db e, tentative := put w.tentative e.ticket.site none,
    journal := put w.journal e.ticket.site (e :: w.journal e.ticket.site)}

-- A commitment is atomic on its home. Confirmation of a speculative
-- attempt revalidates it at its serialization point. 'lose' discards
-- a branch only under the prefix and old-writer-exclusion contracts.
inductive Event (m : Book) : World → Option Nat → World → Prop where
  | admin (w db) (a : Step m w.db none db) : Event m w none {w with db}
  | stage (w e) (ok : check m w.db e) (idle : w.tentative e.ticket.site = none) :
      Event m w none {w with tentative := put w.tentative e.ticket.site (some e)}
  | lose (w : World) (site : Nat) :
      Event m w none {w with db := {w.db with owner := w.db.owner+1},
                               tentative := put w.tentative site none}
  | cover (w e) (staged : w.tentative e.ticket.site = some e) (ok : check m w.db e) :
      Event m w (some e.id) (confirm w e)
  | expose (w e) (seen : recorded w e) :
      Event m w none {w with published := fun x => x = e ∨ w.published x}
  | skip (w) : Event m w none w

variable {m : Book} {w z : World} {slot : Option Nat}

theorem project (a : Event m w slot z) : Step m w.db slot z.db ∨
    (slot = none ∧ w.db = z.db) := by
  cases a with
  | admin _ s => exact .inl s
  | lose => exact .inl (.restart _)
  | cover _ _ ok => exact .inl (legal ok)
  | _ => exact .inr ⟨rfl,rfl⟩

structure Invariant (m : Book) (w : World) : Prop where
  safe : Safe m w.db
  valid : ∀ e, recorded w e → Correct m e ∧ level e.after ≤ level (w.db.phase e.id) ∧
    (∀ n, result e.after = some n → result (w.db.phase e.id) = some n)
  durable : ∀ e, w.published e → recorded w e

def Extends (w z : World) :=
  (∀ e, recorded w e → recorded z e) ∧ (∀ e, w.published e → z.published e) ∧
  (∀ i, level (w.db.phase i) ≤ level (z.db.phase i)) ∧
  (∀ i n, result (w.db.phase i) = some n → result (z.db.phase i) = some n) ∧
  (∀ b, (w.db.route b).epoch ≤ (z.db.route b).epoch) ∧
  w.db.policy ≤ z.db.policy ∧ w.db.owner ≤ z.db.owner ∧
  (∀ u v, past v (w.db.units u) → past v (z.db.units u))

theorem extendsOne (a : Event m w slot z) : Extends w z := by
  unfold Extends
  refine ⟨?_,?_,?_⟩
  · intro e old
    cases a with
    | cover x =>
      unfold recorded at *
      by_cases eq : e.ticket.site = x.ticket.site <;> simp_all [confirm,put]
    | _ => exact old
  · intro e old
    cases a with
    | expose => exact .inr old
    | _ => exact old
  · rcases project a with h | ⟨_,eq⟩
    · refine ⟨?_,fun i => (effect h i).2.2,fun b => (mandate h b).1,
             (mandate h 0).2.1,(mandate h 0).2.2.1,noReplay h⟩
      intro i
      by_cases eq : slot = some i
      · exact Nat.le_of_lt ((effect h i).1 eq)
      · rw [(effect h i).2.1 eq]; exact Nat.le_refl _
    · simp [eq]

theorem preserveAll (h : Invariant m w) (a : Event m w slot z) : Invariant m z := by
  obtain ⟨keep,_,mono,answer,_⟩ := extendsOne a
  constructor
  · rcases project a with step | ⟨_,eq⟩
    · exact preserve h.safe step
    · rw [← eq]; exact h.safe
  · intro e seen
    by_cases prior : recorded w e
    · obtain ⟨valid,lt,res⟩ := h.valid e prior
      exact ⟨valid,Nat.le_trans lt (mono _),fun n yes => answer _ n (res _ yes)⟩
    cases a with
    | cover x _ ok =>
      have same : e = x := by
        by_cases site : e.ticket.site = x.ticket.site <;>
          simp_all [recorded,confirm,put]
      subst e
      simp [correct ok,confirm,commit,update,put]
    | _ => exact (prior seen).elim
  · intro e sent
    by_cases old : w.published e
    · exact keep e (h.durable _ old)
    cases a with
    | expose x seen =>
      have eq : e = x := Or.resolve_right sent old
      exact eq.symm ▸ seen
    | _ => exact (old sent).elim

inductive History (m : Book) (w : World) : World → Prop where
  | nil : History m w w
  | next {x y slot} : History m w x → Event m x slot y → History m w y

theorem composition (h : Invariant m w) (r : History m w z) :
    Invariant m z ∧ Extends w z := by
  induction r with
  | nil => exact ⟨h,by simp [Extends]⟩
  | next _ step ih =>
    obtain ⟨valid,a,b,c,d,e,f,g,k⟩ := ih
    obtain ⟨a',b',c',d',e',f',g',k'⟩ := extendsOne step
    exact ⟨preserveAll valid step, fun x p => a' x (a x p), fun x p => b' x (b x p),
      fun i => Nat.le_trans (c i) (c' i), fun i n p => d' i n (d i n p),
      fun i => Nat.le_trans (e i) (e' i), Nat.le_trans f f',Nat.le_trans g g',
      fun u v p => k' u v (k u v p)⟩

theorem safety {placements} (r : History m (start placements) w) : Invariant m w :=
  (composition ⟨boot m placements,by simp [recorded,start],by simp [start]⟩ r).1


-- A published decision is justified in its original home and survives
-- any later cut. Applying an old packet after a move cannot undo the reply.
theorem survives {p e} (r : History m (start p) w) (sent : w.published e)
    (more : History m w z) :
    recorded z e ∧ Correct m e ∧
    (∀ n, result e.after = some n → result (z.db.phase e.id) = some n) := by
  obtain ⟨safe,_,released,_⟩ := composition (safety r) more
  have kept := safe.durable _ (released _ sent)
  exact ⟨kept,(safe.valid _ kept).1,(safe.valid _ kept).2.2⟩

theorem fenced {p b ticket} (r : History m (start p) w) (more : History m w z)
    (expired : ticket.epoch < (w.db.route b).epoch ∨ ticket.policy < w.db.policy ∨
      ticket.owner < w.db.owner) : ¬authorized z.db b ticket := by
  obtain ⟨_,_,_,_,_,routes,policy,owner,_⟩ := composition (safety r) more
  rintro ⟨same,pol,host⟩
  have le := routes b
  rw [same] at le
  simp only at le
  omega

-- Crossing a milestone twice would require the intervening history to
-- decrease its rank. 2 = target start, 4 = decision, 5 = wake, 6 = finish.
-- A cancellation can skip milestones. It cannot revive the target.
theorem once {p x y i k} (r : History m (start p) w)
    (first : Event m w (some i) x) (mid : History m x y)
    (second : Event m y (some i) z)
    (pastFirst : k ≤ level (x.db.phase i)) :
    k ≤ level (y.db.phase i) ∧ k < level (z.db.phase i) := by
  have kept := Nat.le_trans pastFirst
    ((composition (preserveAll (safety r) first) mid).2.2.2.1 i)
  rcases project second with step | ⟨impossible,_⟩
  · exact ⟨kept, Nat.lt_of_le_of_lt kept ((effect step i).1 rfl)⟩
  · contradiction

-- Stronger than key uniqueness: there is no second committed entry with
-- the same predecessor position, even on another site.
theorem noDuplicate {e p} (r : History m (start p) w)
    (seen : recorded w e) (more : History m w z) (retry : Entry)
    (same : retry.id = e.id) (atRevision : retry.before = e.before) :
    ¬check m z.db retry := by
  obtain ⟨ok,keep,_⟩ := composition (safety r) more
  obtain ⟨valid,bound,_⟩ := ok.valid _ (keep e seen)
  obtain ⟨_,_,_,_,flow,_⟩ := valid.1
  intro accepted
  have eq := accepted.2.2.1
  rw [same,atRevision] at eq
  rw [← eq] at bound
  exact Nat.not_lt_of_ge bound (increasing flow).1

-- The scheduler orders durable queue keys. Gate changes, rollbacks and
-- provisional stages do not rotate the turn. Service means an actual
-- confirmed transition of the chosen key, not an attempted callback.
structure Schedule (m : Book) where
  worlds : Nat → World
  lanes : Nat → Continuity.State
  eligible : Nat → Nat → Prop
  slot : Nat → Option Nat
  event : ∀ n, Event m (worlds n) (slot n) (worlds (n+1))
  turn : ∀ n, Continuity.Step (lanes n) (eligible n) (slot n) (lanes (n+1))

theorem advances {m} (h : Schedule m)
    (service : ∀ t, (∃ x, h.eligible t x) → ∃ j ≥ t, h.slot j ≠ none)
    (i n : Nat) (queued : i ∈ (h.lanes n).durable.order)
    (availableWhileWaiting : ∀ j ≥ n,
      (h.worlds j).db.phase i = (h.worlds n).db.phase i → h.eligible j i) :
    ∃ j ≥ n, level ((h.worlds n).db.phase i) < level ((h.worlds j).db.phase i) := by
  apply Classical.byContradiction
  intro noProgress
  have bad (j : Nat) (ge : n ≤ j) := Nat.le_of_not_lt (fun lt => noProgress ⟨j,ge,lt⟩)
  have same (j : Nat) (hj : n ≤ j) :
      (h.worlds j).db.phase i = (h.worlds n).db.phase i := by
    induction j with
    | zero => have : n = 0 := by omega
              rw [this]
    | succ j prev =>
      by_cases e : n = j + 1
      · rw [e]
      have le : n ≤ j := by omega
      have ih := prev le
      rcases project (h.event j) with a | ⟨_,eq⟩
      · by_cases served : h.slot j = some i
        · have lt := (effect a i).1 served
          rw [ih] at lt
          exact (Nat.not_lt_of_ge (bad _ (by omega)) lt).elim
        · exact ((effect a i).2.1 served).trans ih
      · rw [← eq,ih]
  have prod (k : Nat) : ∃ j ≥ n, k ≤ Continuity.count h.slot j := by
    induction k with
    | zero => exact ⟨n,Nat.le_refl _,Nat.zero_le _⟩
    | succ k ih =>
      obtain ⟨t,ge,bound⟩ := ih
      obtain ⟨j,le,yes⟩ := service t ⟨i,availableWhileWaiting t ge (same t ge)⟩
      have mono (l : Nat) (after : t ≤ l) : k ≤ Continuity.count h.slot l := by
        induction l with
        | zero => have : t = 0 := by omega
                  exact this ▸ bound
        | succ x prev =>
          by_cases e : t = x+1
          · exact e ▸ bound
          rw [Continuity.count]
          exact Nat.le_trans (prev (by omega)) (Nat.le_add_right _ _)
      refine ⟨j+1,by omega,?_⟩
      rw [Continuity.count]
      have := mono j le
      cases e : h.slot j with
      | none => contradiction
      | some => exact Nat.succ_le_succ this
  have productive (k : Nat) : ∃ j, k < Continuity.count h.slot j := by
    obtain ⟨j,_,hi⟩ := prod (k+1)
    exact ⟨j,hi⟩
  obtain ⟨j,ge,served⟩ := Continuity.noStarvation h.lanes h.eligible h.slot
    h.turn productive i n queued (fun k hk => availableWhileWaiting k hk (same k hk))
  rcases project (h.event j) with a | ⟨no,_⟩
  · have lt := (effect a i).1 served
    rw [same j ge,same (j+1) (by omega)] at lt
    exact (Nat.lt_irrefl _ lt)
  · simp [served] at no


-- After any finite interruption, an obligation that has not advanced must
-- eventually regain a queue position and stay eligible until its next
-- step. This is where positive capacity, retry and provider service enter.
-- Nothing requires a particular invocation to win a contested turn.
def Restored {m} (h : Schedule m) (i : Nat) :=
  ∀ n, 0 < level ((h.worlds n).db.phase i) → level ((h.worlds n).db.phase i) < 6 →
    (∀ j ≥ n, (h.worlds j).db.phase i = (h.worlds n).db.phase i) →
    ∃ t ≥ n, i ∈ (h.lanes t).durable.order ∧ ∀ j ≥ t, h.eligible j i

theorem completes {m} (h : Schedule m)
    (service : ∀ t, (∃ x, h.eligible t x) → ∃ j ≥ t, h.slot j ≠ none)
    (i n : Nat) (accepted : 0 < level ((h.worlds n).db.phase i))
    (restored : Restored h i) :
    ∃ j ≥ n, level ((h.worlds j).db.phase i) = 6 := by
  let rank (j : Nat) := level ((h.worlds j).db.phase i)
  have limit (j : Nat) : rank j ≤ 6 := by
    unfold rank
    cases (h.worlds j).db.phase i <;> simp [level]
  have climb (t : Nat) (lo : 0 < rank t) (hi : rank t < 6) :
      ∃ j ≥ t, rank t < rank j := by
    apply Classical.byContradiction
    intro never
    have same (j : Nat) (ge : j ≥ t) :
        (h.worlds j).db.phase i = (h.worlds t).db.phase i := by
      induction j with
      | zero => have : t = 0 := by omega
                rw [this]
      | succ j ih =>
        by_cases eq : t = j+1
        · rw [eq]
        have prev := ih (by omega)
        rcases project (h.event j) with a | ⟨_,eq'⟩
        · by_cases served : h.slot j = some i
          · have lt := (effect a i).1 served
            rw [prev] at lt
            exact (never ⟨j+1,ge,lt⟩).elim
          · exact ((effect a i).2.1 served).trans prev
        · rw [← eq',prev]
    obtain ⟨k,le,member,pending⟩ := restored t lo hi same
    obtain ⟨j,ge,lt⟩ := advances h service i k member (fun u a _ => pending u a)
    rw [same k le] at lt
    exact never ⟨j,by omega,lt⟩
  have finish (fuel t : Nat) (lo : 0 < rank t) (enough : 6 ≤ rank t + fuel) :
      ∃ j ≥ t, rank j = 6 := by
    have upper := limit t
    induction fuel generalizing t with
    | zero => exact ⟨t,Nat.le_refl _,by omega⟩
    | succ k ih =>
      by_cases atEnd : rank t = 6
      · exact ⟨t,Nat.le_refl _,atEnd⟩
      obtain ⟨j,le,high⟩ := climb t lo (by omega)
      obtain ⟨u,after,done⟩ := ih j (by omega) (by omega) (limit j)
      exact ⟨u,Nat.le_trans le after,done⟩
  exact finish 6 n accepted (by omega)

end Bifrost.Five
