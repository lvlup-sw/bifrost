import Prefix
import Kernel

namespace Bifrost.Refinement
open Prefix Kernel Locality

-- A WAL atom denotes immutable batch bytes (including observations made
-- under the locks). The same decoder applies to every copy of an atom.
abbrev Decoder := Nat → List Item
abbrev State := Image × Barrier

def applyTx (decode : Decoder) (s : State) (atom : Nat) : State :=
  transaction s.1 s.2 (decode atom) true

def initial (n : Nat) : State := (fun _ => none, ⟨n,0⟩)

def replay (decode : Decoder) (n : Nat) (log : List Nat) :=
  log.foldl (applyTx decode) (initial n)

-- Identify the successful locked row without assuming all items succeeded.
theorem source {s : Image} {k w} {xs : List Item}
    (h : xs.foldl put s k = some w) :
    s k = some w ∨ ∃ r, (k,r) ∈ xs ∧ applyRow r = .accepted w := by
  induction xs generalizing s with
  | nil => exact .inl h
  | cons i xs ih =>
    rcases ih (s := put s i) h with old | ⟨r,mem,ok⟩
    · unfold put at old
      split at old
      · rename_i guard
        cases a : applyRow i.2 <;> simp [a] at old
        subst w
        exact .inr ⟨i.2,by simp [guard.1],a⟩
      · exact .inl old
    · exact .inr ⟨r,List.mem_cons_of_mem _ mem,ok⟩

-- The set of installed keys is exactly the union of previous receipts
-- and keys with an accepted ordinal, regardless of physical UPDATE order.
theorem contains {s : Image} {k : Nat} {xs : List Item} :
    (∃ w, xs.foldl put s k = some w) ↔
      (∃ w, s k = some w) ∨ ∃ r w, (k,r) ∈ xs ∧ applyRow r = .accepted w := by
  constructor
  · rintro ⟨w,h⟩
    rcases source h with old | ⟨r,mem,ok⟩
    · exact .inl ⟨w,old⟩
    · exact .inr ⟨r,w,mem,ok⟩
  · rintro (⟨w,h⟩ | ⟨r,w,mem,ok⟩)
    · exact ⟨w, immutable h xs⟩
    · obtain ⟨before,after,eq⟩ := List.append_of_mem mem
      rw [eq,List.foldl_append,List.foldl_cons]
      cases h : before.foldl put s k with
      | none => exact ⟨w, immutable (by simp [put,h,ok]) after⟩
      | some v => exact ⟨v, immutable (by simp [put,h]) after⟩

theorem extendsReceipt {d n xs ys k w}
    (pre : xs <+: ys) (known : (replay d n xs).1 k = some w) :
    (replay d n ys).1 k = some w := by
  obtain ⟨extra,rfl⟩ := pre
  unfold replay at *
  rw [List.foldl_append]
  generalize xs.foldl (applyTx d) (initial n) = s at *
  induction extra generalizing s with
  | nil => exact known
  | cons x rest ih =>
    apply ih (s := applyTx d s x)
    unfold applyTx transaction
    dsimp
    split
    · exact immutable known _
    · exact known

theorem why {d : Decoder} {s : State} {xs : List Nat} {k w}
    (seen : (xs.foldl (applyTx d) s).1 k = some w) :
    s.1 k = some w ∨ ∃ a ∈ xs, ∃ r, (k,r) ∈ d a ∧ applyRow r = .accepted w := by
  induction xs generalizing s with
  | nil => exact .inl seen
  | cons x xs ih =>
    rcases ih (s := applyTx d s x) seen with h | ⟨a,mem,ok⟩
    · simp only [applyTx, transaction] at h
      split at h
      · rcases source h with old | ok
        · exact .inl old
        · exact .inr ⟨x,by simp,ok⟩
      · exact .inl h
    · exact .inr ⟨a,List.mem_cons_of_mem _ mem,ok⟩

theorem justified {d n xs k w} (seen : (replay d n xs).1 k = some w) :
    ∃ a ∈ xs, ∃ r, (k,r) ∈ d a ∧ applyRow r = .accepted w := by
  exact (why seen).resolve_left (by simp [initial])

-- The decoder-to-IR relation is a premise on each proposal, never an
-- assumption that an entire batch is valid or that a candidate caught up.
def Bound (r : Input) :=
  ∃ p m b home i tick x, Path p i ∧
    r.authorized = authorize p m b home i tick x ∧ r.op = x.op

theorem durableLocal {f g site d n k w}
    (init : Good f) (run : Run f g)
    (bound : ∀ a ∈ (f site).confirmed, ∀ r, (k,r) ∈ d a → Bound r)
    (release : (replay d n (f site).confirmed).1 k = some w) :
    (replay d n (g site).wal).1 k = some w ∧
    (replay d n (g site).flushed).1 k = some w ∧
    ∃ a ∈ (f site).confirmed, ∃ r, (k,r) ∈ d a ∧
      r.expected = r.current ∧ r.now < r.expiry ∧
      ∃ p m b home i tick x, Path p i ∧ authorize p m b home i tick x = true ∧
        r.op = x.op ∧ w = spec x.op ∧ ∀ fact ∈ x.facts, b fact.2 = some home := by
  obtain ⟨ok,chains⟩ := across init run
  have peer := (chains site).1.trans (ok site).covered
  refine ⟨extendsReceipt (peer.trans (ok site).lineage) release,
          extendsReceipt peer release, ?_⟩
  obtain ⟨a,mem,r,row,good⟩ := justified release
  obtain ⟨p,m,b,home,i,tick,x,path,auth,op⟩ := bound a mem r row
  obtain ⟨facts,clock,eq⟩ := localStep path auth op good
  exact ⟨a,mem,r,row,(guarded.mp good).2.2.1,clock,p,m,b,home,i,tick,x,path,
    auth.symm.trans (guarded.mp good).2.1,op,eq,facts⟩

end Bifrost.Refinement
