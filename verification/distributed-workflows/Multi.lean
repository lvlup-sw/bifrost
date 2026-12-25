import Unified

namespace Bifrost.Multi
open Unified Composition

-- Exclusive charges across different invocations, even at the same cell.
private theorem distinct (jobs : List Fleet.Lease)
    (nd : (jobs.map Fleet.Lease.unit).Nodup)
    {x y} (hx : x ∈ jobs) (hy : y ∈ jobs) (ne : x.bucket ≠ y.bucket) :
    x.unit ≠ y.unit := by
  induction jobs with
  | nil => simp at hx
  | cons j js ih =>
    obtain ⟨fresh,rest⟩ := List.nodup_cons.mp nd
    rcases List.mem_cons.mp hx with rfl | xs <;>
      rcases List.mem_cons.mp hy with rfl | ys
    · exact False.elim (ne rfl)
    · exact fun e => fresh (List.mem_map.mpr ⟨_,ys,e.symm⟩)
    · exact fun e => fresh (List.mem_map.mpr ⟨_,xs,e⟩)
    · exact ih rest xs ys

theorem separate {s : Store} (h : Safe s) {a b p q} (ne : a ≠ b)
    (left : charge (s.rows a).call = some p)
    (right : charge (s.rows b).call = some q) :
    ∃ x ∈ s.view.jobs, ∃ y ∈ s.view.jobs,
      x.bucket = a ∧ y.bucket = b ∧ x.unit ≠ y.unit := by
  obtain ⟨x,hx,rfl,_⟩ := h.bound a p left
  obtain ⟨y,hy,rfl,_⟩ := h.bound b q right
  exact ⟨x,hx,y,hy,rfl,rfl,distinct _ h.valid.2.2.1 hx hy ne⟩

-- Quantified over all siblings. No recovery step chooses a single victim.
theorem everyRunner (s : Store) (failed : Nat) :
    (restored s failed).view.jobs = s.view.jobs ∧
    ∀ b c e, (s.rows b).call.phase = .running (c,e) →
      ((restored s failed).rows b).call.phase =
       (if c = failed then .uncertain (c,e) else .running (c,e)) := by
  refine ⟨rfl,?_⟩
  intro b c e running
  by_cases eq : c = failed <;> simp [restored,lose,running,eq]

-- A combiner may linearize accepted items against the preceding item.
-- Rejects stutter. Intermediate prefixes are logical, not publishable.
inductive Batch : Store → Store → Prop where
  | empty (s) : Batch s s
  | append {s t u} : Batch s t → Step t u → Batch s u

theorem prefixes {s t} (h : Safe s) (batch : Batch s t) :
    Safe t ∧ Fleet.Abstract s.view t.view := by
  induction batch with
  | empty => exact ⟨h,.start _⟩
  | append _ step ih =>
    obtain ⟨ok,history⟩ := ih
    refine ⟨preserve ok step,?_⟩
    rcases projects ok step with eq | ⟨cmd,exec⟩
    · rw [← eq]
      exact history
    · exact .more history (Fleet.linearize cmd exec)

end Bifrost.Multi
