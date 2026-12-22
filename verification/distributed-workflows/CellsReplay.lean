import Multi
import Observed

/- Concrete SQL replay. Each list element is a prefix observation. The
   controller decision folds into install, and the final batch has one
   observation after two logical settlements. -/
namespace Bifrost.CellsReplay
open Unified Composition

private def routes := [(0,0),(1,0),(2,0)]
private def alloc (u : Nat) := if u = 3 then 0 else 2
private def origin := boot routes alloc
private def live (s : Store) (k : Nat) : System := ⟨s,none,k,true,false⟩

private def row (s : Store) (i : Nat) : List Nat :=
  let (c,e) := s.view.routes[i]?.getD (99,99)
  let mode := match s.copies i with
    | .openGate => 0 | .closed _ => 1 | .partialRow _ _ => 2 | .ready _ _ => 3
  let phase := match (s.rows i).call.phase with
    | .fresh => 0 | .waiting => 1 | .queued => 2 | .granted _ => 3
    | .running _ => 4 | .uncertain _ => 5 | .terminal => 6
    | .delivered => 7 | .applied => 8 | .visible _ => 9
  let unit := (s.view.jobs.find? (fun j => j.bucket == i)).map Fleet.Lease.unit
  [c,e,mode,phase,unit.getD 0]

-- Ledger predicates live in Prop. Require the corresponding witness
-- before emitting a concrete code for the observed serial.
private def WalletAt (s : Store) (w : Nat) : Prop :=
  let l := s.wallets 3
  match w with
  | 0 => s.view.high = 2
  | 1 => s.view.high = 3 ∧ l.owns 0
  | 2 => Escrow.pending l 42 2
  | 3 => l.credited 42 2 ∧ l.owns 2 ∧ 3 ∈ s.view.rights
  | _ => l.credited 42 2 ∧ 3 ∉ s.view.rights

private def frame (p : System) (w : Nat)
    (_ : WalletAt p.durable w) : List Nat :=
  let s := p.durable
  let frozen := match s.cut with | .idle => 0 | _ => 1
  let ha := if p.up then 0 else if p.fenced then 2 else 1
  let tail := match p.tail with
    | none => 0
    | some x => if row x 1 == [2,1,0,6,0] && row x 2 == row s 2 then 1 else 99
  row s 1 ++ row s 2 ++ [s.view.version,frozen,w,ha,p.term,tail]

private def request : Call := ⟨.waiting,0,0,0,false,false⟩
private def queued : Call := ⟨.queued,1,0,0,false,false⟩
private def staged (e : Nat) : Call := ⟨.visible (2,e),1,0,0,false,false⟩
private def granted (e : Nat) : Call := ⟨.granted (2,e),1,0,0,true,false⟩
private def running (e : Nat) : Call := ⟨.running (2,e),1,0,0,true,true⟩
private def done : Call := ⟨.terminal,1,0,0,true,true⟩
private def result : Call := ⟨.delivered,1,1,0,true,true⟩
private def applied : Call := ⟨.applied,1,1,1,true,true⟩
private def one : Fleet.Lease := ⟨1,1,2,1,0,1,101⟩
private def two : Fleet.Lease := ⟨2,2,2,0,0,1,102⟩

private inductive Checked : System → Nat → Prop where
  | start : Checked origin 0
  | record {p q n} (prior : Checked p n) (path : Trace p q)
      (w : Nat) (ok : WalletAt q.durable w)
      (matchesDB : observed[n]? = some (frame q w ok)) : Checked q (n+1)

private theorem appendTrace {p q r} (a : Trace p q) (b : Trace q r) : Trace p r := by
  induction b with
  | start => exact a
  | more _ step ih => exact .more ih step

private theorem reachable {p n} (h : Checked p n) : Trace origin p := by
  induction h with
  | start => exact .start _
  | record _ path _ _ _ ih => exact appendTrace ih path

private theorem commit {s t : Store} {k n} (h : Checked (live s k) n)
    (a : Step s t) (w : Nat) (ok : WalletAt t w)
    (eq : observed[n]? = some (frame (live t k) w ok)) :
    Checked (live t k) (n+1) :=
  .record h (.more (.more (.start _) (.prepare _ k t rfl rfl rfl a)) (.flush _ t rfl rfl))
    w ok eq

private theorem observe {p q n} (h : Checked p n) (a : Event p q)
    (w : Nat) (ok : WalletAt q.durable w)
    (eq : observed[n]? = some (frame q w ok)) : Checked q (n+1) :=
  .record h (.more (.start _) a) w ok eq

private theorem batch {s t u : Store} {k n} (h : Checked (live s k) n)
    (a : Step s t) (b : Step t u) (w : Nat) (ok : WalletAt u w)
    (eq : observed[n]? = some (frame (live u k) w ok)) :
    Checked (live u k) (n+1) :=
  .record h (.more (.more (.more (.more (.start _)
     (.prepare _ k t rfl rfl rfl a)) (.flush _ t rfl rfl))
     (.prepare _ k u rfl rfl rfl b)) (.flush _ u rfl rfl)) w ok eq

set_option maxRecDepth 6000 in
set_option maxHeartbeats 4000000 in
theorem replay : ∃ p, Checked p observed.length ∧ Inv p ∧
    p.durable.view.jobs = [] ∧ (p.durable.rows 1).call.applications = 1 ∧
    (p.durable.rows 2).call.applications = 1 := by
  have h0 : Checked (live (init routes alloc) 0) 1 :=
    .record .start (.start _) 0 rfl rfl
  have h1 := commit h0 (.freeze _ .resize rfl (fun _ => rfl)) 0 rfl rfl
  have h2 := commit h1 (.grow _ rfl (by simp [Drained,Busy,Escrow.pending,init,Escrow.initial]))
    1 ⟨rfl,rfl⟩ rfl
  have h3 := commit h2 (.localCall _ 1 none request rfl (by simp) .issue (fun _ => rfl) rfl)
    1 ⟨rfl,rfl⟩ rfl
  have h4 := commit h3 (.localCall _ 2 none request rfl (by simp) .issue (fun _ => rfl) rfl)
    1 ⟨rfl,rfl⟩ rfl
  have h5 := commit h4 (.localCall _ 1 (some (1,0)) queued rfl
    (by intro q eq; cases eq; rfl) .accept (fun _ => rfl) rfl) 1 ⟨rfl,rfl⟩ rfl
  have h6 := commit h5 (.localCall _ 2 (some (2,0)) queued rfl
    (by intro q eq; cases eq; rfl) .accept (fun _ => rfl) rfl) 1 ⟨rfl,rfl⟩ rfl
  have h7 := commit h6 (.send _ 3 0 2 42 rfl (by decide) (by unfold free; decide) rfl
    (by intro c h; exact h)) 2 ⟨Or.inr ⟨rfl,rfl⟩,fun no => no⟩ rfl
  have h8 := commit h7 (.close _ 1 2 rfl rfl (by decide))
    2 ⟨Or.inr ⟨rfl,rfl⟩,fun no => no⟩ rfl
  have h9 := commit h8 (.cursor _ 1 2 rfl) 2 ⟨Or.inr ⟨rfl,rfl⟩,fun no => no⟩ rfl
  have h10 := commit h9 (.evidence _ 1 2 .queued rfl) 2 ⟨Or.inr ⟨rfl,rfl⟩,fun no => no⟩ rfl
  have h11 := commit h10 (.install _ 1 1 0 2 ⟨queued,0⟩ rfl (by decide) rfl)
    2 ⟨Or.inr ⟨rfl,rfl⟩,fun no => no⟩ rfl
  have h12 := commit h11 (.grant _ one (staged 1) (granted 1) rfl rfl rfl rfl rfl
    (by decide) (by unfold free; decide) (by decide) (by decide) rfl (.stage trivial) .confirm rfl)
    2 ⟨Or.inr ⟨rfl,rfl⟩,fun no => no⟩ rfl
  have h13 := commit h12 (.grant _ two (staged 0) (granted 0) rfl rfl rfl rfl rfl
    (by decide) (by unfold free; decide) (by decide) (by decide) rfl (.stage trivial) .confirm rfl)
    2 ⟨Or.inr ⟨rfl,rfl⟩,fun no => no⟩ rfl
  have h14 := commit h13 (.localCall _ 1 (some (2,1)) (running 1) rfl
    (by intro q eq; cases eq; rfl) .expose (fun _ => rfl) rfl) 2 ⟨Or.inr ⟨rfl,rfl⟩,fun no => no⟩ rfl
  have h15 := commit h14 (.localCall _ 2 (some (2,0)) (running 0) rfl
    (by intro q eq; cases eq; rfl) .expose (fun _ => rfl) rfl) 2 ⟨Or.inr ⟨rfl,rfl⟩,fun no => no⟩ rfl
  have h16 := commit h15 (.freeze _ .resize rfl (by
    intro i
    by_cases e : i = 1 <;> simp [change,setAt,e,init])) 2 ⟨Or.inr ⟨rfl,rfl⟩,fun no => no⟩ rfl
  have h17 := observe h16 (.prepare _ 0 _ rfl rfl rfl
    (.settle _ one done rfl (by decide) (by decide) .finish rfl))
    2 ⟨Or.inr ⟨rfl,rfl⟩,fun no => no⟩ rfl
  have h18 := observe h17 (.crash _ rfl) 2 ⟨Or.inr ⟨rfl,rfl⟩,fun no => no⟩ rfl
  have h19 := observe h18 (.fence _ rfl) 2 ⟨Or.inr ⟨rfl,rfl⟩,fun no => no⟩ rfl
  have h20 := observe h19 (.promote _ 2 rfl rfl) 2 ⟨Or.inr ⟨rfl,rfl⟩,fun no => no⟩ rfl
  have h21 := commit h20 (.receive _ 3 2 42 ⟨Or.inr ⟨rfl,rfl⟩,fun no => no⟩)
    3 ⟨Or.inr ⟨rfl,rfl⟩,Or.inr rfl,by decide⟩ rfl
  have h22 := commit h21 (.shrink _ 3 rfl (by
    intro u
    by_cases e : u = 3 <;>
      simp [live,e,Busy,Escrow.pending,setAt,restored,Escrow.credit,Escrow.debit,
            change,init,Escrow.initial]) (by decide) (by unfold free; decide)) 4 ⟨Or.inr ⟨rfl,rfl⟩,by decide⟩ rfl
  have h23 := batch h22 (.settle _ one done rfl (by decide) (by decide) .reconcile rfl)
    (.settle _ two done rfl (by decide) (by decide) .reconcile rfl) 4 ⟨Or.inr ⟨rfl,rfl⟩,by decide⟩ rfl
  have h24 := commit h23 (.localCall _ 2 none result rfl (by simp) .deliver (fun _ => rfl) rfl)
    4 ⟨Or.inr ⟨rfl,rfl⟩,by decide⟩ rfl
  have h25 := commit h24 (.localCall _ 1 none result rfl (by simp) .deliver (fun _ => rfl) rfl)
    4 ⟨Or.inr ⟨rfl,rfl⟩,by decide⟩ rfl
  have h26 := commit h25 (.localCall _ 1 none applied rfl (by simp) .applyResult (fun _ => rfl) rfl)
    4 ⟨Or.inr ⟨rfl,rfl⟩,by decide⟩ rfl
  have h27 := commit h26 (.localCall _ 2 none applied rfl (by simp) .applyResult (fun _ => rfl) rfl)
    4 ⟨Or.inr ⟨rfl,rfl⟩,by decide⟩ rfl
  exact ⟨_,h27,(composition (reachable h27)).1,rfl,rfl,rfl⟩

end Bifrost.CellsReplay
