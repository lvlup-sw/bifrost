import History

/- Constructing a history checks that the planner, guard, escrow, failover
and endpoint hypotheses in the composition theorem can hold together. -/
namespace Bifrost.Five.Witness
open Phase

def placements (b : Nat) := b
def book : Book := fun _ => ⟨0,1,0,0,[42],[(0,0),(1,0)]⟩

def node (op : Locality.Op) : Locality.Node :=
  ⟨op,0,0,[],[1,2,3,4],if op = .request then some 0 else none⟩

def code : Locality.Program :=
  ⟨[node .request,node .rotate,node .reply,node .resumeCall,node .finish],5,0,1,[0]⟩

def entry (b site epoch term policy ix : Nat) (p q : Phase)
    (atIndex : code.nodes[ix]? = some (node (opcode q)))
    (path : Locality.Path code ix) : Entry :=
  let c : Payload.Cmd :=
    ⟨1,b,0,0,level p,ix,0,7,epoch,term,0,ix,0,1,1,1,policy,13,
     0,0,0,0,0,0,99,1,[42],[],(result q).toList⟩
  let r : Persistence.Request :=
    ⟨code,ix,node (opcode q),path,atIndex,fun _ => some b,c,c,Locality.rebuild code,
     Locality.plan (node (opcode q)) c.logical,Persistence.guard c,true,1,99⟩
  ⟨0,b,⟨site,epoch,policy,term⟩,p,q,r,Payload.materialize c (opcode q)⟩

theorem path (i : Nat) (mem : i ∈ [1,2,3,4]) : Locality.Path code i :=
  .next .root (n := node .request) rfl mem

def sentEntry := entry 0 0 0 0 0 0 absent sent rfl .root
def startEntry := entry 1 1 0 0 0 1 sent running rfl (path _ (by decide))
def reply (term : Nat) := entry 1 1 0 term 0 2 running (answered 7) rfl (path _ (by decide))
def delivery := entry 0 2 1 1 1 3 (answered 7) (ready 7) rfl (path _ (by decide))
def finish := entry 0 2 1 1 1 4 (ready 7) (applied 7) rfl (path _ (by decide))

def waiting (w : World) (e : Entry) :=
  {w with tentative := put w.tentative e.ticket.site (some e)}

def w0 := start placements
def freeze := {w0 with db := {w0.db with frozen := true}}
def one := {freeze with db := {freeze.db with units := put freeze.db.units (0,0) (.owned 0 1)}}
def two := {one with db := {one.db with units := put one.db.units (1,0) (.owned 0 1)}}
def funded := {two with db := {two.db with frozen := false}}
def outbox := confirm funded sentEntry
def working := confirm outbox startEntry
def speculative := waiting working (reply 0)
def promoted := {speculative with
  db := {speculative.db with owner := 1}, tentative := put speculative.tentative 1 none}
def answeredWorld := confirm promoted (reply 1)

-- Move the origin and cut the catalog *after* settlement, with a reply in flight.
def sealedOrigin := {answeredWorld with db := relocate answeredWorld.db 0 ⟨0,0,false⟩}
def newOrigin := {sealedOrigin with db := relocate sealedOrigin.db 0 ⟨2,1,true⟩}
def policyCut := {newOrigin with db := {newOrigin.db with policy := 1}}
def delivered := confirm policyCut delivery
def done := confirm delivered finish
def visible := {done with published := fun e => e = finish ∨ done.published e}

abbrev Reach := History book w0

theorem roundTrip {w e} (h : Reach w) (ok : check book w.db e)
    (idle : w.tentative e.ticket.site = none) : Reach (confirm w e) := by
  have staged : Reach (waiting w e) := .next h (.stage _ _ ok idle)
  have ack := History.next staged (Event.cover (waiting w e) e (by simp [waiting,put]) ok)
  have eq : put (put w.tentative e.ticket.site (some e)) e.ticket.site none =
      put w.tentative e.ticket.site none := by funext i; by_cases h : i = e.ticket.site <;> simp [put,h]
  simpa only [confirm,waiting,eq] using ack

theorem readyFunds : Reach funded := by
  have f : Reach freeze := .next .nil (.admin _ _ (.freeze _ rfl))
  have x : Reach one := .next f (.admin _ _ (.balance _ (0,0) _
    (by simp [free,holds,freeze,w0,start,initial,charged]) (.issue 1)))
  have y : Reach two := .next x (.admin _ _ (.balance _ (1,0) _
    (by simp [free,holds,one,freeze,w0,start,initial,charged]) (.issue 1)))
  refine .next y (.admin _ _ (.resize _ rfl ?_))
  intro u n c
  simp [two,one,freeze,w0,start,initial,put]
  split <;> grind

set_option maxRecDepth 4096
set_option maxHeartbeats 2000000

theorem requestSent : Reach outbox := by
  refine roundTrip readyFunds ?_ rfl
  refine ⟨⟨rfl,rfl,rfl⟩,?_,rfl,.send,?_,?_,?_⟩
  · simp [bound,sentEntry,entry,book,result,level,opcode,node,code]
  · exact fun _ => ⟨rfl,rfl⟩
  · intro e; cases e
  · rfl

theorem started : Reach working := by
  refine roundTrip requestSent ?_ rfl
  refine ⟨⟨rfl,rfl,rfl⟩,?_,rfl,.start,?_,?_,?_⟩
  · simp [bound,startEntry,entry,book,result,level,opcode,node,code]
  · intro e; cases e
  · intro _
    refine ⟨rfl,by decide,?_⟩
    intro u mem
    refine ⟨?_,?_⟩
    · intro j held
      have bad : charged (if j = 0 then sent else absent) := held.1
      split at bad <;> contradiction
    · simp [book] at mem
      rcases mem with rfl|rfl <;> exact ⟨0,rfl⟩
  · rfl


theorem staged : Reach speculative := by
  refine .next started (.stage _ (reply 0) ?_ rfl)
  refine ⟨⟨rfl,rfl,rfl⟩,?_,rfl,.finish 7,?_,?_,rfl⟩
  · simp [bound,reply,entry,book,result,level,opcode,node,code]
  · intro e; cases e
  · intro e; cases e

theorem lost : Reach promoted := by
  exact .next staged (.lose _ 1)

theorem retry : Reach answeredWorld := by
  refine roundTrip lost ?_ rfl
  refine ⟨⟨rfl,rfl,rfl⟩,?_,rfl,.finish 7,?_,?_,rfl⟩
  · simp [bound,reply,entry,book,result,level,opcode,node,code]
  · intro e; cases e
  · intro e; cases e

theorem relocateOrigin : Reach policyCut := by
  have x : Reach sealedOrigin :=
    .next retry (.admin _ _ (.closeGate _ 0 ⟨0,0,0,1⟩ ⟨rfl,rfl,rfl⟩
      (by intro i eq; cases eq)))
  have y : Reach newOrigin :=
    .next x (.admin _ _ (.install _ 0 0 2 0 rfl rfl rfl))
  refine .next y (.admin _ _ (.cut _ ?_))
  intro b
  by_cases e : b = 0
  · subst b; rfl
  · change (put (put (initial placements).route 0 ⟨0,0,false⟩) 0 ⟨2,1,true⟩ b).enabled = true
    simp [put,e,initial]

theorem witness : Reach visible ∧ visible.published finish ∧
    visible.db.phase 0 = applied 7 ∧ visible.db.todo 0 = none ∧
    visible.db.policy = 1 ∧ finish.request.pinned.pin = 0 ∧
    (∀ u, free book visible.db u) := by
  have a : Reach delivered := by
    refine roundTrip relocateOrigin ?_ rfl
    refine ⟨⟨rfl,rfl,rfl⟩,?_,rfl,.receive 7 rfl,?_,?_,rfl⟩
    · simp [bound,delivery,entry,book,result,level,opcode,node,code]
    · intro e; cases e
    · intro e; cases e
  have b : Reach done := by
    refine roundTrip a ?_ rfl
    refine ⟨⟨rfl,rfl,rfl⟩,?_,rfl,.apply 7 rfl,?_,?_,rfl⟩
    · simp [bound,finish,entry,book,result,level,opcode,node,code]
    · intro e; cases e
    · intro e; cases e
  refine ⟨.next b (.expose _ finish (List.mem_cons_self)),.inl rfl,rfl,rfl,rfl,rfl,?_⟩
  intro u i held
  by_cases e : i = 0
  · subst i; exact (show False from held.1)
  · have h := held.1
    simp [visible,done,delivered,policyCut,newOrigin,sealedOrigin,answeredWorld,promoted,
      speculative,working,outbox,funded,two,one,freeze,w0,start,initial,confirm,commit,
      relocate,waiting,update,finish,delivery,reply,startEntry,sentEntry,entry,put,e,charged] at h

end Bifrost.Five.Witness
