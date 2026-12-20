-- One issued permit. Cells and transfer identities are arbitrary types.
-- "owns" includes free and charged units. Only free units may actually move.
-- Allowing any owned unit to move over-approximates that guard for the
-- ownership theorem. This machine does not model physical consumption.
namespace Bifrost.Escrow

variable {Cell Id : Type}

structure Ledger (Cell Id : Type) where
  owns : Cell → Prop
  sent : Id → Cell → Prop
  credited : Id → Cell → Prop

def pending (s : Ledger Cell Id) (i : Id) (c : Cell) : Prop :=
  s.sent i c ∧ ¬ s.credited i c

def initial (issuer : Cell) : Ledger Cell Id :=
  ⟨fun c => c = issuer, fun _ _ => False, fun _ _ => False⟩

-- A certificate binds the id to its exact recipient for this unit.
-- The debit and the publication obligation share one atomic commit.
def debit (s : Ledger Cell Id) (a b : Cell) (i : Id) : Ledger Cell Id :=
  ⟨fun c => s.owns c ∧ c ≠ a,
   fun j c => s.sent j c ∨ (j = i ∧ c = b), s.credited⟩

-- Receipt and credit share one commit. Neither ledger forgets history.
def credit (s : Ledger Cell Id) (b : Cell) (i : Id) : Ledger Cell Id :=
  ⟨fun c => s.owns c ∨ c = b, s.sent,
   fun j c => s.credited j c ∨ (j = i ∧ c = b)⟩

inductive Step : Ledger Cell Id → Ledger Cell Id → Prop where
  | send (s : Ledger Cell Id) (a b : Cell) (i : Id)
      (owner : s.owns a) (fresh : ∀ c, ¬ s.sent i c) : Step s (debit s a b i)
  | receive (s : Ledger Cell Id) (b : Cell) (i : Id)
      (ready : pending s i b) : Step s (credit s b i)
  | unchanged (s : Ledger Cell Id) : Step s s

-- Exactly one holder with no in-flight certificate, or exactly one
-- outstanding certificate with no holder. No centralized check of this
-- property is assumed by Step.
inductive Location (s : Ledger Cell Id) : Prop where
  | owned (a : Cell) (only : ∀ c, s.owns c ↔ c = a)
      (none : ∀ j c, ¬ pending s j c)
  | transit (i : Id) (b : Cell) (empty : ∀ c, ¬ s.owns c)
      (only : ∀ j c, pending s j c ↔ j = i ∧ c = b)

def Safe (s : Ledger Cell Id) : Prop :=
  (∀ j c, s.credited j c → s.sent j c) ∧ Location s

theorem initSafe (issuer : Cell) : Safe (initial (Id := Id) issuer) := by
  exact ⟨fun _ _ h => h, .owned issuer (fun _ => Iff.rfl) (fun _ _ h => h.1)⟩

theorem preserve {s t : Ledger Cell Id} (safe : Safe s) (step : Step s t) :
    Safe t := by
  obtain ⟨backed, loc⟩ := safe
  cases step with
  | unchanged => exact ⟨backed, loc⟩
  | send a b i owner fresh =>
    refine ⟨fun j c h => Or.inl (backed j c h), ?_⟩
    cases loc with
    | transit _ _ empty _ => exact False.elim (empty a owner)
    | owned x only none =>
      have ax := (only a).mp owner
      refine .transit i b (fun c h => h.2 (((only c).mp h.1).trans ax.symm)) ?_
      intro j c
      constructor
      · rintro ⟨old | new, nc⟩
        · exact False.elim (none j c ⟨old, nc⟩)
        · exact new
      · rintro ⟨rfl, rfl⟩
        exact ⟨Or.inr ⟨rfl, rfl⟩, fun h => fresh _ (backed _ _ h)⟩
  | receive b i ready =>
    constructor
    · intro j c h
      rcases h with old | ⟨rfl, rfl⟩
      · exact backed j c old
      · exact ready.1
    · cases loc with
      | owned _ _ none => exact False.elim (none i b ready)
      | transit k x empty only =>
        obtain ⟨rfl, rfl⟩ := (only i b).mp ready
        refine .owned b (fun c => ⟨?_, fun eq => Or.inr eq⟩) ?_
        · exact fun h => Or.resolve_left h (empty c)
        · intro j c h
          exact h.2 (Or.inr ((only j c).mp ⟨h.1, fun old => h.2 (Or.inl old)⟩))

inductive Reachable (issuer : Cell) : Ledger Cell Id → Prop where
  | start : Reachable issuer (initial issuer)
  | next {s t} : Reachable issuer s → Step s t → Reachable issuer t

theorem conservation {issuer : Cell} {s : Ledger Cell Id}
    (h : Reachable issuer s) : Safe s := by
  induction h with
  | start => exact initSafe issuer
  | next _ step ih => exact preserve ih step

theorem uniqueOwner {issuer a b : Cell} {s : Ledger Cell Id}
    (h : Reachable issuer s) (ha : s.owns a) (hb : s.owns b) : a = b := by
  cases (conservation h).2 with
  | owned _ only _ => exact ((only a).mp ha).trans ((only b).mp hb).symm
  | transit _ _ empty _ => exact False.elim (empty a ha)


end Bifrost.Escrow
