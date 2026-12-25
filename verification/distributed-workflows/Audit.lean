import Payload
import Evidence
import Authority

namespace Bifrost.Audit
open Payload Locality Authority

def code : Fact → Nat
  | .generation => 1 | .absence => 2 | .ownership => 3 | .revision => 4
  | .history => 5 | .lease => 6 | .clock => 7 | .budget => 8 | .ordered => 9
  | .intent => 10 | .timer => 11 | .signal => 12 | .child => 13 | .barrier => 14
  | .ledger => 15 | .unique => 16 | .business => 17 | .inbox => 18
  | .outbox => 19 | .receipt => 20 | .recovery => 21 | .pin => 22

def tags : List Kind :=
  [.renew,.release,.reserve,.queue,.intent,.timer,.visit,.link,.spawn,.barrier,
   .childQueue,.outcome,.decrement,.wake,.push,.undo,.terminal,.unique,.emit,
   .request,.answer,.reply,.input,.late,.review,.quarantine]

def indices := tags.map fun k =>
  let (t,x,y,z,inc,body) := layout k
  [t,x,y,z,inc,body]

def descriptors := Evidence.ops.map fun o => (implicitFacts o).map code

def old : Three := ⟨1,2,3,by decide,by decide,by decide⟩
def newGroup : Three := ⟨2,3,4,by decide,by decide,by decide⟩

def cutBallot (m : Motion) (ids : List Nat) : Votes :=
  fun e t i => if e=m.config ∧ t=m.term ∧ i ∈ ids then some m else none

def election (v : List (List Nat)) : Votes :=
  fun e t i => if e=2 ∧ t=1 then
    (v.find? fun r => r.head? == some i).map fun r =>
      ⟨e,t,2,41,r[1]?.getD 0,false,1⟩
    else none

def change (e : Nat) : Motion := ⟨e,1,2,41,0,true,1⟩
def elect : Motion := ⟨2,1,2,41,4,false,1⟩

theorem eligible {v : List (List Nat)} (a : majority newGroup (election v) elect) :
    ∀ m, m.config = 2 → m.term = 1 → majority newGroup (election v) m → m = elect :=
  fun _ e t b => unique e t b a

end Bifrost.Audit
