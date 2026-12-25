import Fleet

/- A common history for the invocation, placement, capacity and WAL models.
   Each bucket index represents one logical invocation projection. The
   TLA+ model splits the two endpoints and their message schedules. -/
namespace Bifrost.Unified
open Composition
open Fleet (Lease View)

abbrev Wallet := Escrow.Ledger Nat Nat
abbrev Call := Run Nat

structure Image where
  call : Call
  program : Nat

-- Only the dormant copy is stored separately. The current image is read
-- under the directory key in view.routes. Copy cursor before evidence.
inductive Copy where
  | openGate
  | closed (dest : Nat)
  | partialRow (dest : Nat) (cursor : Phase Nat)
  | ready (dest : Nat) (image : Image)

inductive Cut where
  | idle | resize | activate

structure Store where
  view : View
  rows : Nat → Image
  copies : Nat → Copy
  wallets : Nat → Wallet
  cut : Cut

def setAt {A : Type} (f : Nat → A) (k : Nat) (a : A) : Nat → A :=
  fun i => if i = k then a else f i

def Staged (x : Image) (m : Copy) : Prop :=
  match m with
  | .openGate => True
  | .closed _ => charge x.call = none
  | .partialRow _ p => charge x.call = none ∧ p = x.call.phase
  | .ready _ y => charge x.call = none ∧ y = x

def Busy (w : Wallet) := ∃ i dst, Escrow.pending w i dst
def Drained (s : Store) := ∀ u, ¬ Busy (s.wallets u)
def OpenAll (s : Store) := ∀ b, s.copies b = .openGate

-- Both directions matter. A job without an invocation leaks capacity,
-- and an invocation without a job bypasses the fleet limit.
structure Safe (s : Store) : Prop where
  valid : Fleet.Valid s.view
  escrow : ∀ u, Escrow.Safe (s.wallets u)
  issued : ∀ u, Busy (s.wallets u) → u ∈ s.view.rights
  good : ∀ b, Good (s.rows b).call
  staged : ∀ b, Staged (s.rows b) (s.copies b)
  barrier : s.cut ≠ .idle → OpenAll s
  bound : ∀ b p, charge (s.rows b).call = some p →
    ∃ j ∈ s.view.jobs, j.bucket = b ∧ (j.cell,j.epoch) = p
  owner : ∀ j ∈ s.view.jobs, (s.wallets j.unit).owns j.cell ∧
    charge (s.rows j.bucket).call = some (j.cell,j.epoch)

def init (routes : List (Nat × Nat)) (issuer : Nat → Nat) : Store :=
  ⟨Fleet.initial routes, fun _ => ⟨⟨.fresh,0,0,0,false,false⟩,0⟩,
    fun _ => .openGate, fun u => Escrow.initial (issuer u), .idle⟩

theorem initialSafe (rs alloc) : Safe (init rs alloc) := by
  refine ⟨Fleet.initValid _,fun _ => Escrow.initSafe _,?_,?_,?_,?_,?_,?_⟩ <;>
    simp [init,Busy,Escrow.pending,Escrow.initial,Good,Staged,charge,Fleet.initial]

def free (s : Store) (u : Nat) := u ∉ s.view.jobs.map Lease.unit
def change (s : Store) (b : Nat) (r : Call) : Store :=
  {s with rows := setAt s.rows b ⟨r, if r.starts = (s.rows b).call.starts
                                      then (s.rows b).program else s.view.catalog⟩}

-- Only these rules change a call. A confirmed grant folds stage and
-- confirmation. The unconfirmed state belongs to the physical WAL tail.
inductive Step : Store → Store → Prop where
  | localCall (s : Store) (b : Nat) (p : Option (Ticket Nat)) (r : Call)
      (gate : s.copies b = .openGate)
      (route : ∀ q, p = some q → s.view.routes[b]? = some q)
      (flow : Flow False p (s.rows b).call r)
      (intake : r.starts ≠ (s.rows b).call.starts → s.cut = .idle)
      (same : charge r = charge (s.rows b).call) : Step s (change s b r)
  | grant (s : Store) (j : Lease) (mid r : Call)
      (gate : s.copies j.bucket = .openGate) (go : s.cut = .idle)
      (ticket : s.view.routes[j.bucket]? = some (j.cell,j.epoch))
      (pin : j.pin = s.view.catalog) (version : j.version = s.view.version)
      (issued : j.unit ∈ s.view.rights) (unused : free s j.unit)
      (idle : j.bucket ∉ s.view.jobs.map Lease.bucket) (fresh : j.attempt ∉ s.view.receipts)
      (atHome : (s.wallets j.unit).owns j.cell)
      (stage : Flow True (some (j.cell,j.epoch)) (s.rows j.bucket).call mid)
      (confirm : Flow False (some (j.cell,j.epoch)) mid r)
      (charged : charge r = some (j.cell,j.epoch)) :
      Step s {change s j.bucket r with view := {s.view with
          jobs := j :: s.view.jobs, receipts := j.attempt :: s.view.receipts}}
  | settle (s : Store) (j : Lease) (r : Call)
      (gate : s.copies j.bucket = .openGate)
      (held : j ∈ s.view.jobs)
      (single : j.bucket ∉ (s.view.jobs.erase j).map Lease.bucket)
      (flow : Flow False (some (j.cell,j.epoch)) (s.rows j.bucket).call r)
      (released : charge r = none) :
      Step s {change s j.bucket r with view := {s.view with jobs := s.view.jobs.erase j}}
  | send (s : Store) (u a b i : Nat) (go : s.cut = .idle)
      (issued : u ∈ s.view.rights) (unused : free s u)
      (owner : (s.wallets u).owns a) (fresh : ∀ c, ¬ (s.wallets u).sent i c) :
      Step s {s with wallets := setAt s.wallets u (Escrow.debit (s.wallets u) a b i)}
  -- No idle guard. This is the only way to complete a frozen debit.
  | receive (s : Store) (u b i : Nat) (pending : Escrow.pending (s.wallets u) i b) :
      Step s {s with wallets := setAt s.wallets u (Escrow.credit (s.wallets u) b i)}
  | freeze (s : Store) (k : Cut) (go : s.cut = .idle) (ready : OpenAll s) :
      Step s {s with cut := k}
  | shrink (s : Store) (u : Nat) (frozen : s.cut = .resize) (done : Drained s)
      (issued : u ∈ s.view.rights) (unused : free s u) :
      Step s {s with cut := .idle, view := {s.view with
                 version := s.view.version+1,
                 rights := s.view.rights.erase u}}
  | grow (s : Store) (frozen : s.cut = .resize) (done : Drained s) :
      Step s {s with cut := .idle, view := {s.view with
                 version := s.view.version+1,
                 rights := (s.view.high+1)::s.view.rights, high := s.view.high+1}}
  | activate (s : Store) (frozen : s.cut = .activate) :
      Step s {s with cut := .idle, view := {s.view with catalog := s.view.catalog+1}}
  | close (s : Store) (b d : Nat) (go : s.cut = .idle)
      (gate : s.copies b = .openGate) (empty : b ∉ s.view.jobs.map Lease.bucket) :
      Step s {s with copies := setAt s.copies b (.closed d)}
  | cursor (s : Store) (b d : Nat) (gate : s.copies b = .closed d) :
      Step s {s with copies := setAt s.copies b (.partialRow d (s.rows b).call.phase)}
  | evidence (s : Store) (b d : Nat) (p : Phase Nat)
      (gate : s.copies b = .partialRow d p) :
      Step s {s with copies := setAt s.copies b (.ready d
        ⟨{(s.rows b).call with phase := p},(s.rows b).program⟩)}
  | install (s : Store) (b c e d : Nat) (x : Image)
      (ticket : s.view.routes[b]? = some (c,e)) (different : c ≠ d)
      (gate : s.copies b = .ready d x) :
      Step s {s with
              copies := setAt s.copies b .openGate, rows := setAt s.rows b x,
              view := {s.view with routes := s.view.routes.set b (d,e+1)}}

variable {s t : Store}

private theorem walletStep (h : Safe s) (u : Nat) (w : Wallet)
    (issued : u ∈ s.view.rights) (unused : free s u)
    (a : Escrow.Step (s.wallets u) w) :
    Safe {s with wallets := setAt s.wallets u w} := by
  refine ⟨h.valid,?_,?_,h.good,h.staged,h.barrier,h.bound,?_⟩
  · intro k
    by_cases e : k = u
    · simpa [setAt,e] using Escrow.preserve (h.escrow u) a
    · simpa [setAt,e] using h.escrow k
  · intro k busy
    by_cases e : k = u
    · exact e.symm ▸ issued
    · exact h.issued k (by simpa [setAt,e] using busy)
  · intro j held
    have ne : j.unit ≠ u := fun e => unused (List.mem_map.mpr ⟨j,held,e⟩)
    simpa [setAt,ne] using h.owner j held

theorem transitUncharged (h : Safe s) {u} (flying : Busy (s.wallets u)) : free s u := by
  intro mem
  obtain ⟨j,hj,rfl⟩ := List.mem_map.mp mem
  obtain ⟨i,c,pending⟩ := flying
  cases (h.escrow j.unit).2 with
  | owned _ _ none => exact none i c pending
  | transit _ _ empty _ => exact empty j.cell (h.owner j hj).1

private theorem copying (h : Safe s) (b : Nat) (m : Copy)
    (go : s.cut = .idle) (ok : Staged (s.rows b) m) :
    Safe {s with copies := setAt s.copies b m} := by
  refine ⟨h.valid,h.escrow,h.issued,h.good,?_,by simp [go],h.bound,h.owner⟩
  intro k
  by_cases e : k = b
  · simpa [setAt,e] using ok
  · simpa [setAt,e] using h.staged k

theorem copyExact (h : Safe s) {b d x} (gate : s.copies b = .ready d x) :
    x = s.rows b ∧ b ∉ s.view.jobs.map Lease.bucket := by
  have pair := h.staged b
  simp [gate, Staged] at pair
  refine ⟨pair.2,?_⟩
  intro mem
  obtain ⟨j,hj,rfl⟩ := List.mem_map.mp mem
  have held := (h.owner j hj).2
  simp [pair.1] at held


private theorem rowFacts (h : Safe s) (b : Nat) (r : Call)
    (gate : s.copies b = .openGate) (g : Good r) :
    (∀ i, Good ((change s b r).rows i).call) ∧
    (∀ i, Staged ((change s b r).rows i) (s.copies i)) := by
  constructor
  · intro i
    by_cases e : i = b
    · simpa [change,setAt,e] using g
    · simpa [change,setAt,e] using h.good i
  · intro i
    by_cases e : i = b
    · simp [e,gate,Staged]
    · simpa [change,setAt,e] using h.staged i

theorem preserve (h : Safe s) (a : Step s t) : Safe t := by
  cases a with
  | localCall b p r gate _ flow _ same =>
    obtain ⟨g,st⟩ := rowFacts h b r gate (flowGood flow (h.good b))
    have eq : ∀ i, charge ((change s b r).rows i).call = charge (s.rows i).call := by
      intro i
      by_cases e : i = b <;> simp [e,change,setAt,same]
    exact ⟨h.valid,h.escrow,h.issued,g,st,h.barrier,
      fun i q held => h.bound i q ((eq i).symm.trans held),
      fun j hj => ⟨(h.owner j hj).1,(eq j.bucket).trans (h.owner j hj).2⟩⟩
  | grant j mid r gate _ ticket pin version issued unused idle fresh own st cn held =>
    obtain ⟨g,copy⟩ := rowFacts h j.bucket r gate
      (flowGood cn (flowGood st (h.good j.bucket)))
    refine ⟨Fleet.stable h.valid (.grant _ j ticket pin version issued unused idle fresh),
      h.escrow,h.issued,g,copy,h.barrier,?_,?_⟩
    · intro i q hi
      by_cases e : i = j.bucket
      · have same : (j.cell,j.epoch) = q := by simpa [change,setAt,e,held] using hi
        exact ⟨j,List.mem_cons_self,e.symm,same⟩
      · obtain ⟨k,hk,hb,ht⟩ := h.bound i q (by simpa [change,setAt,e] using hi)
        exact ⟨k,List.mem_cons_of_mem _ hk,hb,ht⟩
    · intro k hk
      rcases List.mem_cons.mp hk with eq | old
      · subst k
        exact ⟨own,by simpa [change,setAt] using held⟩
      · have ne : k.bucket ≠ j.bucket := fun e => idle (List.mem_map.mpr ⟨k,old,e⟩)
        simpa [change,setAt,ne] using h.owner k old
  | settle j r gate held single flow released =>
    obtain ⟨g,copy⟩ := rowFacts h j.bucket r gate (flowGood flow (h.good j.bucket))
    refine ⟨Fleet.stable h.valid (.settle _ _ held),h.escrow,h.issued,g,copy,h.barrier,?_,?_⟩
    · intro i q hi
      by_cases e : i = j.bucket
      · simp [change,setAt,e,released] at hi
      · obtain ⟨k,hk,hb,ht⟩ := h.bound i q (by simpa [change,setAt,e] using hi)
        have ne : k ≠ j := fun eq => e (hb.symm.trans (congrArg Lease.bucket eq))
        exact ⟨k,(List.mem_erase_of_ne ne).mpr hk,hb,ht⟩
    · intro k hk
      have ne : k.bucket ≠ j.bucket := fun e => single (List.mem_map.mpr ⟨k,hk,e⟩)
      simpa [change,setAt,ne] using h.owner k (List.mem_of_mem_erase hk)
  | send u src dest i _ issued unused owner fresh =>
    exact walletStep h u _ issued unused (.send _ src dest i owner fresh)
  | receive u b i pending =>
    have busy : Busy (s.wallets u) := ⟨i,b,pending⟩
    exact walletStep h u _ (h.issued u busy) (transitUncharged h busy) (.receive _ b i pending)
  | freeze k _ openAll =>
    exact ⟨h.valid,h.escrow,h.issued,h.good,h.staged,fun _ => openAll,h.bound,h.owner⟩
  | shrink u _ drained issued unused =>
    exact ⟨Fleet.stable h.valid (.retire _ _ issued unused),h.escrow,
      fun k busy => False.elim (drained k busy),h.good,h.staged,by simp,h.bound,h.owner⟩
  | grow _ drained =>
    exact ⟨Fleet.stable h.valid (.issue _),h.escrow,
      fun k busy => False.elim (drained k busy),h.good,h.staged,by simp,h.bound,h.owner⟩
  | activate _ =>
    exact ⟨Fleet.stable h.valid (.activate _),h.escrow,h.issued,h.good,h.staged,
      by simp,h.bound,h.owner⟩
  | close b d go _ empty =>
    apply copying h b _ go
    unfold Staged
    cases eq : charge (s.rows b).call with
    | none => rfl
    | some p =>
      obtain ⟨j,hj,atB,_⟩ := h.bound b p eq
      exact False.elim (empty (List.mem_map.mpr ⟨j,hj,atB⟩))
  | cursor b d gate =>
    have go : s.cut = .idle := by
      apply Classical.byContradiction
      intro ne
      have eq := h.barrier ne b
      simp [gate] at eq
    have ok := h.staged b
    simp [gate, Staged] at ok
    exact copying h b _ go ⟨ok,rfl⟩
  | evidence b d p gate =>
    have go : s.cut = .idle := by
      apply Classical.byContradiction
      intro ne
      have eq := h.barrier ne b
      simp [gate] at eq
    have ok := h.staged b
    simp [gate, Staged] at ok
    apply copying h b _ go
    simp [Staged,ok.1,ok.2]
  | install b c e d x ticket _ gate =>
    obtain ⟨exactRow,idle⟩ := copyExact h gate
    have eq : setAt s.rows b x = s.rows := by
      funext i
      by_cases same : i = b <;> simp [setAt,same,exactRow]
    rw [eq]
    refine ⟨Fleet.stable h.valid (.move _ b c e d ticket idle),h.escrow,h.issued,
      h.good,?_,?_,h.bound,h.owner⟩
    · intro i
      by_cases same : i = b
      · simp [setAt,same,Staged]
      · simpa [setAt,same] using h.staged i
    · intro ne
      have eq' := h.barrier ne b
      simp [gate] at eq'

-- Projection onto the earlier executable fleet reducer. Copying, messages
-- and transfers stutter there. Grants and settlements have one shared commit.
theorem projects (h : Safe s) (a : Step s t) :
    s.view = t.view ∨ ∃ cmd, Fleet.execute s.view cmd = some t.view := by
  cases a with
  | grant j _ _ _ _ ticket pin version issued unused idle fresh _ _ _ _ =>
    exact Or.inr ⟨.grant j, by
      simp only [Fleet.execute]
      rw [ite_eq_left ⟨ticket,pin,version,issued,unused,idle,fresh⟩]⟩
  | settle j _ _ held _ _ _ =>
    exact Or.inr ⟨.settle j, by simp [Fleet.execute,held]⟩
  | shrink u _ _ issued unused =>
    exact Or.inr ⟨.retire u s.view.version, by
      simp only [Fleet.execute]
      rw [ite_eq_left ⟨True.intro,issued,unused⟩]⟩
  | grow => exact Or.inr ⟨.issue s.view.version, by simp [Fleet.execute]⟩
  | activate => exact Or.inr ⟨.activate s.view.catalog, by simp [Fleet.execute]⟩
  | install b c e d x ticket _ gate =>
    have idle := (copyExact h gate).2
    exact Or.inr ⟨.move b c e d, by simp [Fleet.execute,ticket,idle]⟩
  | _ => exact Or.inl rfl

-- Failover takes the last confirmed prefix. Each exposed handler on the
-- affected cell becomes uncertain. Its ticket and capacity stay charged.
def lose (cell : Nat) (x : Image) : Image :=
  match x.call.phase with
  | .running p => if p.1 = cell then {x with call := {x.call with phase := .uncertain p}}
                  else x
  | _ => x

def restored (s : Store) (c : Nat) : Store :=
  {s with rows := fun b => lose c (s.rows b)}

private theorem sameCharge (c : Nat) (x : Image) :
    charge (lose c x).call = charge x.call := by
  rcases x with ⟨⟨ph,_,_,_,_,_⟩,_⟩
  cases ph <;> simp [lose] <;> split <;> rfl

private theorem restoreGood (c : Nat) (x : Image) (g : Good x.call) :
    Good (lose c x).call := by
  rcases x with ⟨⟨ph,_,_,_,_,_⟩,_⟩
  cases ph <;> simp [lose] <;> first | exact g | split <;> exact g

private theorem idleUnchanged (c : Nat) (x : Image) (h : charge x.call = none) :
    lose c x = x := by
  rcases x with ⟨⟨ph,_,_,_,_,_⟩,_⟩
  cases ph <;> simp [lose,charge] at *

theorem recoverySafe (h : Safe s) (c : Nat) : Safe (restored s c) := by
  refine ⟨h.valid,h.escrow,h.issued,fun b => restoreGood c _ (h.good b),?_,
    h.barrier,fun b p x => h.bound b p ((sameCharge c _).symm.trans x),
    fun j hj => ⟨(h.owner j hj).1,(sameCharge c _).trans (h.owner j hj).2⟩⟩
  intro b
  have ok := h.staged b
  simp only [restored]
  cases e : s.copies b <;> simp [e,Staged] at ok ⊢
  · exact (sameCharge c _).trans ok
  · rw [idleUnchanged c _ ok.1]
    exact ok
  · rw [idleUnchanged c _ ok.1]
    exact ok

structure System where
  durable : Store
  tail : Option Store
  term : Nat
  up : Bool
  fenced : Bool

def boot (rs : List (Nat × Nat)) (alloc : Nat → Nat) : System := ⟨init rs alloc,none,0,true,false⟩

-- At most one unconfirmed transaction in the serialized projection.
-- A surviving tail flushes before the crash. A lost tail never escaped.
inductive Event : System → System → Prop where
  | prepare (p : System) (term : Nat) (next : Store) (up : p.up = true)
      (current : term = p.term) (idle : p.tail = none) (step : Step p.durable next) :
      Event p {p with tail := some next}
  | flush (p : System) (next : Store) (up : p.up = true) (pending : p.tail = some next) :
      Event p {p with durable := next, tail := none}
  | crash (p : System) (up : p.up = true) : Event p {p with up := false}
  | fence (p : System) (down : p.up = false) : Event p {p with fenced := true}
  | promote (p : System) (c : Nat) (down : p.up = false) (excluded : p.fenced = true) :
      Event p ⟨restored p.durable c, none, p.term+1, true, false⟩
  | retry (p : System) : Event p p

def Inv (p : System) : Prop :=
  Safe p.durable ∧ (∀ x, p.tail = some x → Step p.durable x) ∧
    (p.up = true → p.fenced = false)

variable {p q : System}

theorem advance (h : Inv p) (e : Event p q) :
    Inv q ∧ (p.durable.view = q.durable.view ∨ Fleet.Step p.durable.view q.durable.view) ∧
    (p.term ≠ q.term → p.fenced = true ∧ q.term = p.term + 1) := by
  obtain ⟨safe,tail,exclusive⟩ := h
  cases e with
  | prepare term next _ _ _ step =>
    exact ⟨⟨safe,by simpa using step,exclusive⟩,Or.inl rfl,by simp⟩
  | flush next _ waiting =>
    have a := tail next waiting
    refine ⟨⟨preserve safe a,by simp,exclusive⟩,?_,by simp⟩
    rcases projects safe a with same | ⟨cmd,writes⟩
    · exact Or.inl same
    · exact Or.inr (Fleet.linearize cmd writes)
  | crash _ => exact ⟨⟨safe,tail,by simp⟩,Or.inl rfl,by simp⟩
  | fence down => exact ⟨⟨safe,tail,by simp [down]⟩,Or.inl rfl,by simp⟩
  | promote c _ excluded =>
    exact ⟨⟨recoverySafe safe c,by simp,by simp⟩,Or.inl rfl,by simp [excluded]⟩
  | retry => exact ⟨⟨safe,tail,exclusive⟩,Or.inl rfl,by simp⟩

inductive Trace : System → System → Prop where
  | start (a) : Trace a a
  | more {a b c} : Trace a b → Event b c → Trace a c

theorem composition {rs alloc} (trace : Trace (boot rs alloc) p) :
    Inv p ∧ Fleet.Abstract (Fleet.initial rs) p.durable.view := by
  induction trace with
  | start => exact ⟨⟨initialSafe rs alloc,by simp [boot],by simp [boot]⟩,.start _⟩
  | more _ e ih =>
    obtain ⟨ok,history⟩ := ih
    obtain ⟨valid,change,_⟩ := advance ok e
    refine ⟨valid,?_⟩
    rcases change with eq | step
    · rw [← eq]
      exact history
    · exact .more history step

theorem combinedSafety {rs alloc} (trace : Trace (boot rs alloc) p) (b : Nat) :
    let s := p.durable
    s.view.jobs.length ≤ s.view.rights.length ∧
    (s.rows b).call.starts ≤ 1 ∧ (s.rows b).call.wakes ≤ 1 ∧
    (s.rows b).call.applications ≤ (s.rows b).call.wakes ∧
    (∀ u, Busy (s.wallets u) → u ∈ s.view.rights ∧ free s u) := by
  have h := (composition trace).1.1
  refine ⟨Fleet.currentLimit h.valid, ?_⟩
  have g := h.good b
  have tr := fun u busy => And.intro (h.issued u busy) (transitUncharged h busy)
  unfold Good at g
  split at g <;> grind

-- A freeze blocks new sends. Existing debits still admit a credit to the
-- certified recipient, including when that recipient no longer hosts the run.
theorem drainEnabled {u i dst} (pending : Escrow.pending (s.wallets u) i dst) :
    ∃ t, Step s t ∧ (t.wallets u).credited i dst := by
  refine ⟨_,.receive s u dst i pending,?_⟩
  simp [setAt,Escrow.credit]

theorem versionBarrier (a : Step s t) (different : s.view.version ≠ t.view.version) :
    s.cut = .resize ∧ Drained s := by
  cases a <;> simp [change] at different
  all_goals exact ⟨by assumption, by assumption⟩

-- Retiring units, replacing the writer and copying a bucket never erase
-- a historical credit. A replay can never satisfy the receive guard again.
private theorem keepReceipt (a : Step s t) {u i dst}
    (paid : (s.wallets u).credited i dst) : (t.wallets u).credited i dst := by
  cases a with
  | send v _ _ _ _ _ _ _ _ =>
    by_cases eq : u = v <;> simpa [setAt,eq,Escrow.debit] using paid
  | receive v _ _ _ =>
    by_cases eq : u = v
    · subst v
      simp only [setAt,ite_true,Escrow.credit]
      exact Or.inl paid
    · simpa [setAt,eq] using paid
  | _ => exact paid

theorem creditIrreversible (h : Inv p) (more : Trace p q) {u i dst}
    (paid : (p.durable.wallets u).credited i dst) :
    ¬ Escrow.pending (q.durable.wallets u) i dst := by
  have result : Inv q ∧ (q.durable.wallets u).credited i dst := by
    induction more with
    | start => exact ⟨h,paid⟩
    | more _ a ih =>
      obtain ⟨safe,receipt⟩ := ih
      refine ⟨(advance safe a).1,?_⟩
      cases a with
      | flush next _ sent => exact keepReceipt (safe.2.1 next sent) receipt
      | _ => exact receipt
  exact fun pending => pending.2 result.2

theorem durableAuthority {rs alloc} (trace : Trace (boot rs alloc) p) (b : Nat)
    (ticket : Ticket Nat) (charged : charge (p.durable.rows b).call = some ticket) :
    let s := p.durable
    s.view.routes[b]? = some ticket ∧
      ∃ j ∈ s.view.jobs, j.bucket = b ∧ j.unit ∈ s.view.rights ∧
        (s.wallets j.unit).owns ticket.1 := by
  have h := (composition trace).1.1
  obtain ⟨j,hj,rfl,rfl⟩ := h.bound b ticket charged
  obtain ⟨issued,route,_⟩ := h.valid.2.2.2 j hj
  exact ⟨route,j,hj,rfl,issued,(h.owner j hj).1⟩


end Bifrost.Unified
