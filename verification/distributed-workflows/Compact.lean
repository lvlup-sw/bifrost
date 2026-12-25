import Adaptive

namespace Bifrost.Compact
open Adaptive Shared

-- Ghost witnesses in input-ordinal order. The wire carries only a version.
-- Each receipt was produced by one input ordinal, for a distinct accepted key.
structure Saved (s : Lane) (b : Batch) where
  rows : List Proposal
  source : rows.Sublist b.items
  unique : (rows.map Proposal.id).Nodup
  guarded : ∀ p ∈ rows, accepts s.term (s.image.rows p.id) p

theorem full {s : Lane} {b : Batch} (a : Saved s b)
    (count : a.rows.length = b.items.length) : a.rows = b.items :=
  a.source.eq_of_length count

theorem valid {s : Lane} {b : Batch} (a : Saved s b)
    (nonempty : b.items ≠ []) (count : a.rows.length = b.items.length) : Valid s b := by
  have eq := full a count
  exact ⟨nonempty, eq ▸ a.unique, eq ▸ a.guarded⟩

-- The UPDATE returns rows in unspecified order. Keep the original positions
-- to compute the turn, regardless of the lock and physical update order.
def decide {s : Lane} {b : Batch} (a : Saved s b) (term version : Nat) (next : Bool) : Option Lane :=
  if 0 < b.items.length ∧ a.rows.length = b.items.length ∧
      next = (Batch.mk a.rows b.tenant).next s.image.turn
  then compareCursor s term version b
  else none

theorem refines {s : Lane} {b : Batch} (a : Saved s b) (term version : Nat) (next : Bool)
    (t : Lane) (ok : decide a term version next = some t) :
    currentTicket s term version ∧ next = b.next s.image.turn ∧
    Valid s b ∧ t = commit s b ∧ Step s t := by
  unfold decide at ok
  split at ok
  · rename_i tests
    obtain ⟨positive, count, turn⟩ := tests
    have v := valid a (by intro h; simp [h] at positive) count
    rw [full a count] at turn
    unfold compareCursor at ok
    split at ok
    · rename_i ticket
      cases ok
      exact ⟨ticket,turn,v,rfl,Step.confirmed s b v⟩
    · contradiction
  · contradiction

theorem complete {s : Lane} {b : Batch} (v : Valid s b) :
    ∃ a : Saved s b, decide a s.term s.image.version (b.next s.image.turn) = some (commit s b) := by
  refine ⟨⟨b.items,List.Sublist.refl _,v.2.1,v.2.2⟩,?_⟩
  simp [decide,compareCursor,v.1]

-- One registered FIFO of local deadlines. At the selection snapshot the
-- previous batch has resolved, so only queued repairs hold reserved slots.
theorem collectPrefix {α : Type} (queued due : List α) (reserve : Nat)
    (fit : queued.length ≤ reserve) :
    let k := reserve - queued.length
    let ready := queued ++ due.take k
    ready ++ due.drop k = queued ++ due ∧
    ready.length = min reserve (queued.length + due.length) := by
  simp only [List.append_assoc,List.take_append_drop,List.length_append,List.length_take]
  exact ⟨trivial, by omega⟩

-- Pulling the due prefix at selection rather than between commits leaves
-- the same ordinary allocation and recovery floor as eager publication.
theorem collectService {cap floor reserve n queued due : Nat}
    (positive : 0 < floor) (fit : floor < cap) (room : floor ≤ reserve) :
    let r := min reserve (queued + due)
    ordinary cap floor n r = ordinary cap floor n (queued + due) ∧
    min floor (queued + due) ≤ repairs cap floor n r ∧
    repairs cap floor n r ≤ reserve := by
  have h := split (n := n) (r := min reserve (queued + due)) positive fit
  unfold repairs ordinary at *
  omega

end Bifrost.Compact
