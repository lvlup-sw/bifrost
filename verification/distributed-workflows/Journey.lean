import Unified

/- Construct a non-vacuous joint trace using the same actions as the
   NoJourney TLC witness. One prepare/flush pair is one durable step. -/
namespace Bifrost.Journey
open Unified Composition

private def live (s : Store) (term : Nat) : System := ⟨s,none,term,true,false⟩
private def origin := boot [(0,0),(1,0)] (fun u => if u = 1 then 1 else 0)

private theorem commit {s t : Store} {k : Nat} (h : Trace origin (live s k))
    (a : Step s t) : Trace origin (live t k) :=
  .more (.more h (.prepare _ k t rfl rfl rfl a)) (.flush _ t rfl rfl)

private theorem failover {s : Store} (h : Trace origin (live s 0)) :
    Trace origin (live (restored s 1) 1) :=
  .more (.more (.more h (.crash _ rfl)) (.fence _ rfl)) (.promote _ 1 rfl rfl)

private def request : Call := ⟨.waiting,0,0,0,false,false⟩
private def queued : Call := ⟨.queued,1,0,0,false,false⟩
private def staged : Call := ⟨.visible (0,1),1,0,0,false,false⟩
private def granted : Call := ⟨.granted (0,1),1,0,0,true,false⟩
private def running : Call := ⟨.running (0,1),1,0,0,true,true⟩
private def done : Call := ⟨.terminal,1,0,0,true,true⟩
private def result : Call := ⟨.delivered,1,1,0,true,true⟩
private def applied : Call := ⟨.applied,1,1,1,true,true⟩
private def lease : Fleet.Lease := ⟨1,1,0,1,0,1,10⟩

set_option maxRecDepth 4000 in
set_option maxHeartbeats 1200000 in
theorem witness : ∃ p, Trace origin p ∧ p.term = 1 ∧
    p.durable.view.routes[1]? = some (0,1) ∧ p.durable.view.rights = [1] ∧
    (p.durable.wallets 2).credited 42 1 ∧ (p.durable.wallets 1).credited 43 0 ∧
    (p.durable.rows 1).call.applications = 1 := by
  have h0 : Trace origin (live (init [(0,0),(1,0)] (fun u => if u = 1 then 1 else 0)) 0) :=
    .start _
  have h1 := commit h0 (.localCall _ 1 none request rfl (by simp) .issue (by simp [request,init]) rfl)
  have h2 := commit h1 (.localCall _ 1 (some (1,0)) queued rfl
    (by intro q eq; cases eq; rfl) .accept (fun _ => rfl) rfl)
  -- Debit the original destination before moving the accepted invocation.
  have h3 := commit h2 (.send _ 2 0 1 42 rfl (by decide) (by unfold free; decide) rfl (by intro c h; exact h))
  have h4 := commit h3 (.close _ 1 0 rfl rfl (by decide))
  have h5 := commit h4 (.cursor _ 1 0 rfl)
  have h6 := commit h5 (.evidence _ 1 0 .queued rfl)
  have h7 := commit h6 (.install _ 1 1 0 0 ⟨queued,0⟩ rfl (by decide) rfl)
  have h8 := commit h7 (.freeze _ .resize rfl (by
    intro b
    by_cases e : b = 1 <;> simp [setAt,e,init,change]))
  have h9 := failover h8
  -- Credit the old cell even though the workflow now lives on cell 0.
  have h10 := commit h9 (.receive _ 2 1 42 ⟨Or.inr ⟨rfl,rfl⟩,fun no => no⟩)
  have h11 := commit h10 (.shrink _ 2 rfl (by
    intro u
    simp [Busy,Escrow.pending,setAt,restored,Escrow.credit,Escrow.debit,change,init,Escrow.initial]
    grind) (by decide) (by unfold free; decide))
  have h12 := commit h11 (.send _ 1 1 0 43 rfl (by decide) (by unfold free; decide) rfl (by intro c h; exact h))
  have h13 := commit h12 (.receive _ 1 0 43 ⟨Or.inr ⟨rfl,rfl⟩,fun no => no⟩)
  have h14 := commit h13 (.grant _ lease staged granted rfl rfl rfl rfl rfl
    (by decide) (by unfold free; decide) (by decide) (by decide) (Or.inr rfl) (.stage trivial) .confirm rfl)
  have h15 := commit h14 (.localCall _ 1 (some (0,1)) running rfl
    (by intro q eq; cases eq; rfl) .expose (fun _ => rfl) rfl)
  have h16 := commit h15 (.settle _ lease done rfl (by decide) (by decide) .finish rfl)
  have h17 := commit h16 (.localCall _ 1 none result rfl (by simp) .deliver (fun _ => rfl) rfl)
  have h18 := commit h17 (.localCall _ 1 none applied rfl (by simp) .applyResult (fun _ => rfl) rfl)
  exact ⟨_,h18,rfl,rfl,rfl,Or.inr ⟨rfl,rfl⟩,Or.inr ⟨rfl,rfl⟩,rfl⟩

end Bifrost.Journey
