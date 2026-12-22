import Std

namespace Bifrost.Gate

-- One bucket. A transaction owns a shared gate until the outer decision.
-- Installation uses the exclusive gate. Snapshot acquisition before a
-- wait is not an authorization. Transaction handles are connection local.
structure State where
  epoch : Nat
  openForWrites : Bool
  holder : Nat → Option Nat
  installed : List Nat

def empty : State := ⟨0,true,fun _ => none,[]⟩
def Good (s : State) :=
  ∀ tx e, s.holder tx = some e → s.openForWrites = true ∧ e = s.epoch

inductive Step : State → Option Nat → State → Prop where
  | enter (s : State) (tx cached : Nat) (free : s.holder tx = none)
      (opened : s.openForWrites = true) (fresh : cached = s.epoch) :
      Step s none {s with holder := fun i => if i = tx then some cached else s.holder i}
  | finish (s : State) (tx e : Nat) (commit : Bool) (owns : s.holder tx = some e) :
      Step s (if commit then some e else none)
        {s with holder := fun i => if i = tx then none else s.holder i,
                installed := if commit then e :: s.installed else s.installed}
  | closeGate (s : State) (drained : ∀ i, s.holder i = none) :
      Step s none {s with openForWrites := false}
  -- Aborting back to the old cell must also advance the epoch.
  | enable (s : State) (e : Nat) (sealed : s.openForWrites = false)
      (newer : s.epoch < e) :
      Step s none {s with epoch := e, openForWrites := true}

theorem preserve {s t event} (g : Good s) (h : Step s event t) : Good t := by
  intro i n owns
  cases h with
  | enter tx _ _ opened fresh =>
    by_cases eq : i = tx
    · simp [eq] at owns
      exact ⟨opened,owns ▸ fresh⟩
    · exact g i n (by simpa [eq] using owns)
  | finish tx _ _ _ =>
    by_cases eq : i = tx
    · simp [eq] at owns
    · exact g i n (by simpa [eq] using owns)
  | closeGate drained => simp [drained] at owns
  | enable _ sealed _ =>
    have opened := (g i n owns).1
    simp [sealed] at opened

inductive Reach : State → Prop where
  | start : Reach empty
  | next {s t event} : Reach s → Step s event t → Reach t

theorem safe {s} (r : Reach s) : Good s := by
  induction r with
  | start => simp [Good,empty]
  | next _ step ih => exact preserve ih step

theorem commitGuard {s t e} (r : Reach s) (a : Step s (some e) t) :
    s.openForWrites = true ∧ e = s.epoch ∧ t.epoch = s.epoch ∧
    t.installed = e :: s.installed := by
  generalize event : some e = ev at a
  cases a with
  | finish tx n commit owns =>
    cases commit <;> simp at event
    subst n
    exact ⟨(safe r tx e owns).1,(safe r tx e owns).2,rfl,rfl⟩
  | _ => contradiction

theorem noResurrection {s t event} (a : Step s event t) (old : Nat) (stale : old < s.epoch) :
    old < t.epoch := by
  cases a with
  | enable _ _ newer => exact Nat.lt_trans stale newer
  | _ => exact stale

end Bifrost.Gate
