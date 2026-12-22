import Std

/- A single designated synchronous peer per authority. Only it may take
   over. Replacing it requires a new full seed before service resumes.
   Journal atoms stand for whole transactions, including their identity. -/
namespace Bifrost.Prefix

structure Store where
  term : Nat
  primary : Nat
  standby : Nat
  live : Nat → Prop
  wal : List Nat
  flushed : List Nat
  confirmed : List Nat
  exposed : Nat → Prop

def start : Store :=
  ⟨0, 0, 1, (· = 0), [], [], [], fun _ => False⟩

structure Safe (s : Store) : Prop where
  distinct : s.primary ≠ s.standby
  exclusive : ∀ i, s.live i → i = s.primary
  covered : s.confirmed <+: s.flushed
  lineage : s.flushed <+: s.wal
  publication : ∀ x, s.exposed x → x ∈ s.confirmed

def Writer (s : Store) (i ticket : Nat) := s.live i ∧ ticket = s.term

inductive Step : Store → Store → Prop where
  -- Interrupted SyncRep is a local append, never evidence of confirmation.
  | append (s i ticket x) (ok : Writer s i ticket) :
      Step s {s with wal := s.wal ++ [x]}
  | pump (s : Store) (tail : List Nat) (source : s.flushed ++ tail <+: s.wal) :
      Step s {s with flushed := s.flushed ++ tail}
  -- Fresh synchronous write. The WAL device must flush through the marker.
  | cover (s i ticket marker) (ok : Writer s i ticket) :
      Step s {s with wal := s.wal ++ [marker], flushed := s.wal ++ [marker],
                     confirmed := s.wal ++ [marker]}
  | release (s i ticket x) (ok : Writer s i ticket) (receipt : x ∈ s.confirmed) :
      Step s {s with exposed := fun y => y = x ∨ s.exposed y}
  -- Physical exclusion removes the actual old writer, not a client lease.
  | stop (s : Store) :
      Step s {s with live := fun i => s.live i ∧ i ≠ s.primary}
  -- Atomic projection of a serialized claim, promotion and full reseed.
  -- No client service between those operations. No test of confirmed here.
  | replace (s : Store) (candidate ticket fresh : Nat)
      (off : ¬s.live s.primary) (eligible : candidate = s.standby)
      (cas : ticket = s.term) (apart : candidate ≠ fresh) :
      Step s {s with primary := candidate, standby := fresh, term := s.term+1,
                     live := fun i => s.live i ∨ i = candidate, wal := s.flushed}

theorem preserve {s t} (inv : Safe s) (a : Step s t) : Safe t := by
  obtain ⟨diff, one, keep, chain, sent⟩ := inv
  cases a with
  | append => exact ⟨diff, one, keep, chain.trans (List.prefix_append _ _), sent⟩
  | pump _ bound => exact ⟨diff, one, keep.trans (List.prefix_append _ _), bound, sent⟩
  | cover =>
    refine ⟨diff, one, by exact ⟨[], by simp⟩, by exact ⟨[], by simp⟩, ?_⟩
    exact fun x h => (List.prefix_append _ _).mem (chain.mem (keep.mem (sent x h)))
  | release =>
    refine ⟨diff, one, keep, chain, ?_⟩
    rintro y (rfl | old)
    · assumption
    · exact sent y old
  | stop => exact ⟨diff, fun i h => one i h.1, keep, chain, sent⟩
  | replace _ _ _ off _ _ apart =>
    refine ⟨apart, ?_, keep, ⟨[], by simp⟩, sent⟩
    rintro i (h | h)
    · exact False.elim (off (one i h ▸ h))
    · exact h

theorem monotone {s t} (inv : Safe s) (a : Step s t) :
    s.confirmed <+: t.confirmed ∧ s.term ≤ t.term ∧
    (s.primary ≠ t.primary → s.term < t.term) ∧
    (∀ x, s.exposed x → t.exposed x) := by
  cases a <;> simp
  · exact inv.covered.trans (inv.lineage.trans (List.prefix_append _ _))
  · exact fun _ h => Or.inr h

-- Control is none, data authorities are some cell. No global WAL cut.
abbrev Fleet := Option Nat → Store
def Good (f : Fleet) := ∀ a, Safe (f a)
inductive Run (f : Fleet) : Fleet → Prop where
  | refl : Run f f
  | step {g h : Fleet} (a : Option Nat) (prior : Run f g) (move : Step (g a) (h a))
      (frame : ∀ b, b ≠ a → h b = g b) : Run f h

theorem boot : Good (fun _ => start) := by
  intro a
  constructor <;> simp [start]

theorem across {f g} (init : Good f) (r : Run f g) :
    Good g ∧ ∀ a, (f a).confirmed <+: (g a).confirmed ∧
      (f a).term ≤ (g a).term ∧ (∀ x, (f a).exposed x → (g a).exposed x) := by
  induction r with
  | refl => exact ⟨init, fun _ => ⟨⟨[], by simp⟩, Nat.le_refl _, fun _ h => h⟩⟩
  | @step g h a _ move frame ih =>
    constructor
    · intro b
      by_cases e : b = a
      · subst b; exact preserve (ih.1 _) move
      · rw [frame b e]; exact ih.1 _
    · intro b
      by_cases e : b = a
      · subst b
        obtain ⟨chain, term, _, sent⟩ := monotone (ih.1 _) move
        obtain ⟨old, le, keep⟩ := ih.2 a
        exact ⟨old.trans chain, Nat.le_trans le term, fun x h => sent x (keep x h)⟩
      · rw [frame b e]; exact ih.2 _

theorem survives {f g a x} (init : Good f) (r : Run f g) (sent : (f a).exposed x) :
    x ∈ (g a).wal ∧ x ∈ (g a).flushed ∧
    (∀ i j, (g a).live i → (g a).live j → i = j) := by
  obtain ⟨ok, hist⟩ := across init r
  have peer := (ok a).covered.mem ((hist a).1.mem ((init a).publication x sent))
  exact ⟨(ok a).lineage.mem peer, peer,
    fun i j hi hj => ((ok a).exclusive i hi).trans ((ok a).exclusive j hj).symm⟩

theorem stale {f g a ticket} (init : Good f) (r : Run f g) (old : ticket < (f a).term) :
    ∀ i, ¬Writer (g a) i ticket :=
  fun _ h => Nat.ne_of_lt (Nat.lt_of_lt_of_le old ((across init r).2 a).2.1) h.2

end Bifrost.Prefix
