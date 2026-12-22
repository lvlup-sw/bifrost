import Shared

namespace Bifrost.Continuity
open Shared

-- A certified image contains all confirmed receipts and the next service
-- position. Equality stands for verified replay on the selected lineage.
structure Image where
  journal : List Nat
  rows : Rows
  order : List Nat

structure State where
  term : Nat
  home : Nat
  writer : Option Nat
  winner : Option Nat
  reachable : Nat → Prop
  durable : Image
  replica : Nat → Image

def Majority (s : State) : Prop :=
  ∃ a b, a ≠ b ∧ s.reachable a ∧ s.reachable b

def Good (s : State) : Prop :=
  (∀ i, s.writer = some i → i = s.home ∧ s.winner = none) ∧
  (∀ i, s.winner = some i → s.writer = none ∧ s.replica i = s.durable) ∧
  s.replica s.home = s.durable

def boot (img : Image) : State :=
  ⟨0, 0, some 0, none, fun _ => True, img, fun _ => img⟩

-- Only successful slots count. The queue contains class IDs, not requests.
-- A selected class refills at the back, even under permanent saturation.
def advance (s : State) (i peer : Nat) (ps : List Proposal) (next : List Nat) : State :=
  let img : Image := ⟨i :: s.durable.journal, combine s.term s.durable.rows ps, next⟩
  {s with durable := img, replica := fun j =>
    if j = s.home ∨ j = peer then img else s.replica j}

inductive Step : State → (Nat → Prop) → Option Nat → State → Prop where
  | network (s ready links) : Step s ready none {s with reachable := links}
  | fence (s ready) (up : s.writer = some s.home) (q : Majority s) :
      Step s ready none {s with writer := none}
  | claim (s ready i term) (closed : s.writer = none) (free : s.winner = none)
      (current : term = s.term) (q : Majority s) (seen : s.reachable i)
      (other : i ≠ s.home) (caughtUp : s.replica i = s.durable) :
      Step s ready none {s with winner := some i}
  | promote (s ready i term) (chosen : s.winner = some i)
      (current : term = s.term) (q : Majority s) (seen : s.reachable i) :
      Step s ready none {s with term := term+1, home := i, writer := some i, winner := none}
  | serve (s : State) (ready : Nat → Prop) (i peer term : Nat)
      (ps : List Proposal) (pre post : List Nat)
      (up : s.writer = some s.home) (current : term = s.term)
      (live : s.reachable s.home) (sync : s.reachable peer) (other : peer ≠ s.home)
      (order : s.durable.order = pre ++ i :: post)
      (skip : ∀ j ∈ pre, ¬ready j) (eligible : ready i) :
      Step s ready (some i) (advance s i peer ps (post ++ pre ++ [i]))

theorem preserve {s t : State} {r slot} (ok : Good s) (h : Step s r slot t) :
    Good t := by
  obtain ⟨writer, winner, home⟩ := ok
  cases h with
  | network => exact ⟨writer, winner, home⟩
  | fence up _ =>
    have free := (writer _ up).2
    simp [Good,free,home]
  | claim i _ closed _ _ _ _ _ caught =>
    simp [Good,closed,caught,home]
  | promote i _ chosen _ _ _ =>
    simp [Good,(winner i chosen).2]
  | serve _ _ _ _ _ _ up =>
    have free := (writer _ up).2
    simp [Good,advance,up,free]

inductive Reach (img : Image) : State → Prop where
  | start : Reach img (boot img)
  | next {s t r slot} : Reach img s → Step s r slot t → Reach img t

theorem safe {img s} (h : Reach img s) : Good s := by
  induction h with
  | start => simp [Good,boot]
  | next _ move ih => exact preserve ih move

theorem history {s t : State} {r slot} (h : Step s r slot t) :
    s.term ≤ t.term ∧ (s.home ≠ t.home → s.term < t.term) ∧
    t.durable.journal = slot.toList ++ s.durable.journal ∧
    (slot = none → t.durable = s.durable) := by
  cases h <;> simp_all [advance]

-- A delayed command cannot regain validity even on return to its own site.
theorem staleAfterReturn {s t : State} {r slot} (h : Step s r slot t)
    (p : Proposal) (expired : p.ticket < s.term) :
    acceptOne t.term t.durable.rows p = t.durable.rows :=
  stale _ _ _ (.inl (Nat.ne_of_lt (Nat.lt_of_lt_of_le expired (history h).1)))

theorem serialSlot {s t : State} {r i} (h : Step s r (some i) t) :
    ∃ ps : List Proposal, t.durable.rows = ps.foldl (acceptOne s.term) s.durable.rows ∧
      ∃ peer, peer ≠ s.home ∧ s.reachable peer ∧ t.replica peer = t.durable := by
  cases h with
  | serve _ peer _ ps _ _ _ _ _ sync other =>
    exact ⟨ps, serial _ _ _, peer, other, sync, by simp [advance]⟩

private theorem skipIndex (i : Nat) (xs ys : List Nat) (absent : i ∉ xs) :
    (xs ++ ys).idxOf i = ys.idxOf i + xs.length := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
    simp only [List.mem_cons,not_or] at absent
    simp [List.idxOf_cons,Ne.symm absent.1,ih absent.2,Nat.add_assoc]

private theorem keepIndex (i : Nat) (xs ys : List Nat) (mem : i ∈ xs) :
    (xs ++ ys).idxOf i = xs.idxOf i := by
  induction xs with
  | nil => simp at mem
  | cons x xs ih =>
    by_cases eq : i = x
    · simp [eq]
    · simp [List.idxOf_cons,ih ((List.mem_cons.mp mem).resolve_left eq)]

-- No assumption of fairness for a particular class. Promotions and partitions
-- stutter on the rank. Every competing slot strictly reduces it.
theorem rank {s t : State} {r slot i} (h : Step s r slot t)
    (member : i ∈ s.durable.order) (pending : r i) (miss : slot ≠ some i) :
    i ∈ t.durable.order ∧
    t.durable.order.idxOf i + slot.toList.length ≤ s.durable.order.idxOf i := by
  cases h with
  | serve j peer term ps pre post _ _ _ _ _ order skip =>
    have absent : i ∉ pre := fun m => skip i m pending
    have ne : i ≠ j := fun eq => miss (congrArg some eq.symm)
    rw [order] at member ⊢
    have mem : i ∈ post := by simpa [absent,ne] using member
    simp only [advance, List.append_assoc]
    constructor
    · simp [mem]
    · rw [keepIndex i post _ mem, skipIndex i pre _ absent]
      simp [List.idxOf_cons,Ne.symm ne]
  | _ => exact ⟨member, by simp⟩

def count (slot : Nat → Option Nat) : Nat → Nat
  | 0 => 0
  | n+1 => count slot n + (slot n).toList.length

-- The bound is in completed class selections, including across any number
-- of authority changes. No bound on elapsed time follows.
theorem bounded (run : Nat → State) (ready : Nat → Nat → Prop) (slot : Nat → Option Nat)
    (moves : ∀ n, Step (run n) (ready n) (slot n) (run (n+1)))
    (i start : Nat) (member : i ∈ (run start).durable.order)
    (pending : ∀ n ≥ start, ready n i)
    (n : Nat) (later : start ≤ n)
    (miss : ∀ k, start ≤ k → k < n → slot k ≠ some i) :
    i ∈ (run n).durable.order ∧
    (run n).durable.order.idxOf i + count slot n ≤
      (run start).durable.order.idxOf i + count slot start := by
  induction n with
  | zero => have : start = 0 := by omega
            subst start
            exact ⟨member, Nat.le_refl _⟩
  | succ n ih =>
    by_cases equal : start = n+1
    · subst start; exact ⟨member, Nat.le_refl _⟩
    have le : start ≤ n := by omega
    obtain ⟨mem, bound⟩ := ih le (fun k hk lt => miss k hk (by omega))
    obtain ⟨next, decr⟩ := rank (moves n) mem (pending n le) (miss n le (by omega))
    exact ⟨next, by rw [count]; omega⟩

theorem noStarvation (run : Nat → State) (ready : Nat → Nat → Prop)
    (slot : Nat → Option Nat)
    (moves : ∀ n, Step (run n) (ready n) (slot n) (run (n+1)))
    (productive : ∀ k, ∃ n, k < count slot n)
    (i start : Nat) (member : i ∈ (run start).durable.order)
    (pending : ∀ n ≥ start, ready n i) :
    ∃ n ≥ start, slot n = some i := by
  obtain ⟨n, high⟩ := productive ((run start).durable.order.idxOf i + count slot start + start)
  have size (m : Nat) : count slot m ≤ m := by
    induction m with
    | zero => exact Nat.le_refl _
    | succ m ih => rw [count]; cases slot m <;> simp <;> omega
  have le : start ≤ n := by have := size n; omega
  apply Classical.byContradiction
  intro bad
  have h := (bounded run ready slot moves i start member pending n le
    (fun k hk _ eq => bad ⟨k,hk,eq⟩)).2
  omega


end Bifrost.Continuity
