import Prefix

namespace Bifrost.Authority
open Prefix

-- IDs are controller identities, not interchangeable vote counts.
structure Three where
  a : Nat
  b : Nat
  c : Nat
  ab : a ≠ b
  bc : b ≠ c
  ac : a ≠ c

structure Motion where
  config : Nat
  term : Nat
  writer : Nat
  incarnation : Nat
  target : Nat
  transition : Bool
  plan : Nat
  deriving DecidableEq

-- One durable choice per (config,term,voter) in a fixed authority.
abbrev Votes := Nat → Nat → Nat → Option Motion
def majority (g : Three) (v : Votes) (m : Motion) : Prop :=
  let yes := fun i => v m.config m.term i = some m
  (yes g.a ∧ yes g.b) ∨ (yes g.a ∧ yes g.c) ∨ (yes g.b ∧ yes g.c)

theorem unique {g v m n} (config : m.config = n.config) (term : m.term = n.term)
    (first : majority g v m) (second : majority g v n) : m = n := by
  simp only [majority,config,term] at first second
  rcases first with ⟨a,b⟩ | ⟨a,c⟩ | ⟨b,c⟩ <;>
    rcases second with ⟨d,e⟩ | ⟨d,f⟩ | ⟨e,f⟩ <;> grind

inductive Stage where
  | stable (g : Three)
  | joint (old next : Three)

def accepts : Stage → Votes → Motion → Prop
  | .stable g,v,m => majority g v m
  | .joint g h,v,m => majority g v m ∧ majority h v m

theorem winner {g v} {m n : Motion} (config : m.config = n.config) (term : m.term = n.term)
    (first : accepts g v m) (second : accepts g v n) : m = n := by
  cases g with
  | stable => exact unique config term first second
  | joint => exact unique config term first.1 second.1

-- A controller CAS installs the joint stage first. Both cuts require
-- both quorums. No election certificate crosses the configuration change.
inductive Cut : Nat → Stage → Votes → Motion → Nat → Stage → Prop where
  | enter (e g h v m) (current : m.config = e) (changing : m.transition = true)
      (votes : accepts (.joint g h) v m) : Cut e (.stable g) v m (e+1) (.joint g h)
  | finish (e g h v m) (current : m.config = e) (changing : m.transition = true)
      (votes : accepts (.joint g h) v m) : Cut e (.joint g h) v m (e+1) (.stable h)

theorem handoff {e stage v m next groups} (cut : Cut e stage v m next groups) :
    accepts stage v m ∧ accepts groups v m ∧ m.config < next := by
  cases cut with
  | enter _ _ _ _ eq _ q => exact ⟨q.1,q,by omega⟩
  | finish _ _ _ _ eq _ q => exact ⟨q,q.2,by omega⟩

-- A boot instance is never reused. A controller or postmaster crash
-- alone permits restart. Isolation also removes access to startup storage.
structure Device where
  running : Bool
  attached : Bool
  sessions : List Nat

def canCommit (d : Device) (id : Nat) :=
  d.running = true ∧ d.attached = true ∧ id ∈ d.sessions

def fenced (d : Device) := d.running = false ∧ d.attached = false ∧ d.sessions = []

inductive Action : Device → Device → Prop where
  | halt (d) : Action d {d with running := false, sessions := []}
  | quarantine (d : Device) (down : d.running = false) (clear : d.sessions = []) :
      Action d {d with attached := false}
  | start (d : Device) (mount : d.attached = true) : Action d {d with running := true}
  | connect (d : Device) (id) (up : d.running = true) (mount : d.attached = true) :
      Action d {d with sessions := id :: d.sessions}
  | crashController (d) : Action d d

inductive Later (d : Device) : Device → Prop where
  | refl : Later d d
  | tail {b c} : Later d b → Action b c → Later d c

theorem permanent {d t} (off : fenced d) (future : Later d t) :
    fenced t ∧ ∀ id, ¬canCommit t id := by
  have safe : fenced t := by
    induction future with
    | refl => exact off
    | tail _ act ih => cases act <;> simp_all [fenced]
  exact ⟨safe,fun _ h => by have := safe.1; simp_all [canCommit]⟩

theorem isolate (d : Device) :
    ∃ t, Later d t ∧ fenced t := by
  let stopped : Device := {d with running := false, sessions := []}
  exact ⟨_,.tail (.tail .refl (.halt d)) (.quarantine stopped rfl rfl),rfl,rfl,rfl⟩

-- Interpret a position on a qualified lineage as a prefix length.
-- The same position on a fork may mean a different sequence.
structure Position where
  system : Nat
  timeline : Nat
  offset : Nat

def covers (required seen : Position) :=
  seen.system = required.system ∧ seen.timeline = required.timeline ∧
    required.offset ≤ seen.offset

def recover (line : Nat → Nat → List Nat) (p : Position) :=
  (line p.system p.timeline).take p.offset

theorem retained (line : Nat → Nat → List Nat) {required seen}
    (ok : covers required seen) : recover line required <+: recover line seen := by
  have h := List.take_prefix required.offset (recover line seen)
  unfold recover at *
  rw [List.take_take, Nat.min_eq_left ok.2.2,ok.1,ok.2.1] at h
  simpa only [ok.1,ok.2.1] using h

-- The physical observation binds the *current* boot, controller version,
-- writer term, and designated peer. A delayed observation about a retired
-- device cannot fence the current boot.
structure Permit (s : Store) (config boot : Nat) (devices : Nat → Device)
    (stage : Stage) (v : Votes) (m : Motion) : Prop where
  election : m.transition = false
  certified : accepts stage v m
  version : m.config = config
  ticket : m.term = s.term
  source : m.writer = s.primary
  instanceId : m.incarnation = boot
  candidate : m.target = s.standby
  evidence : fenced (devices m.incarnation)

theorem promotion {s config boot devices stage v m} (ok : Safe s)
    (p : Permit s config boot devices stage v m)
    (physical : s.live s.primary → (devices boot).running = true)
    (fresh : Nat) (distinct : m.target ≠ fresh) :
    ∃ t, Step s t ∧ Safe t ∧ t.primary = m.target ∧ t.term = s.term + 1 ∧
      ∀ old, Later (devices boot) old → ∀ id, ¬canCommit old id := by
  have off := p.evidence
  rw [p.instanceId] at off
  have excluded : ¬s.live s.primary := by
    intro h
    have clash := physical h
    rw [off.1] at clash
    contradiction
  have a := Step.replace s m.target m.term fresh excluded p.candidate p.ticket distinct
  exact ⟨_,a,preserve ok a,rfl,rfl,fun _ h => (permanent off h).2⟩

theorem qualified {s config boot devices stage v m} (ok : Safe s)
    (p : Permit s config boot devices stage v m)
    (physical : s.live s.primary → (devices boot).running = true)
    (fresh : Nat) (distinct : m.target ≠ fresh)
    (line : Nat → Nat → List Nat) {required seen}
    (matchLog : recover line seen = s.flushed) (evidence : covers required seen) :
    ∃ t, Step s t ∧ Safe t ∧ recover line required <+: t.wal ∧
      ∀ old, Later (devices boot) old → ∀ id, ¬canCommit old id := by
  obtain ⟨t,step,safe,_,term,forever⟩ := promotion ok p physical fresh distinct
  refine ⟨t,step,safe,?_,forever⟩
  have pre := retained line evidence
  rw [matchLog] at pre
  cases step <;> simp at term
  exact pre

end Bifrost.Authority
