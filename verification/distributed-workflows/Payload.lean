import Kernel

namespace Bifrost.Payload
open Locality

-- The three variable-size fields are opaque byte sequences. The first 26
-- columns are copied as integers without hashing or JSON normalization.
structure Cmd where
  tenant : Nat
  scope : Nat
  run : Nat
  gen : Nat
  rev : Nat
  pc : Nat
  visit : Nat
  nonce : Nat
  epoch : Nat
  term : Nat
  pin : Nat
  command : Nat
  call : Nat
  peer : Nat
  requestSchema : Nat
  replySchema : Nat
  auth : Nat
  logical : Nat
  arm : Nat
  step : Nat
  pool : Nat
  target : Nat
  unit : Nat
  child : Nat
  deadline : Nat
  attempt : Nat
  input : List Nat
  state : List Nat
  result : List Nat
  deriving DecidableEq

def header (c : Cmd) :=
  [c.tenant,c.scope,c.run,c.gen,c.rev,c.pc,c.visit,c.nonce,c.epoch,c.term,c.pin,
   c.command,c.call,c.peer,c.requestSchema,c.replySchema,c.auth,c.logical,c.arm,
   c.step,c.pool,c.target,c.unit,c.child,c.deadline,c.attempt]

inductive Kind where
  | renew | release | reserve | queue | intent | timer | visit | link | spawn
  | barrier | childQueue | outcome | decrement | wake | push | undo | terminal
  | unique | emit | request | answer | reply | input | late | review | quarantine
  deriving DecidableEq, Repr

-- Logical successor relation, including dependent writes. A settle targets
-- the last outstanding arm here. Kernel.grouped handles the shared count.
def effects : Op → List Kind
  | .rotate => [.renew]
  | .transfer => [.release,.reserve]
  | .enqueue => [.release,.queue]
  | .carrier => [.release,.intent]
  | .due => [.release,.timer]
  | .waitInput => [.release,.timer,.visit]
  | .fork => [.release,.link,.spawn,.barrier,.childQueue]
  | .settle => [.release,.outcome,.decrement,.wake]
  | .compensate => [.release,.push,.queue]
  | .rollback => [.release,.undo,.queue]
  | .finish => [.release,.terminal]
  | .emit => [.release,.terminal,.unique,.emit]
  | .request => [.release,.visit,.request]
  | .reply => [.release,.terminal,.answer,.reply]
  | .resumeCall => [.input,.wake]
  | .late => [.late]
  | .review => [.review,.quarantine]

-- Infer semantic footprints from the actual record types, independently
-- of the compiler's opcode table. Lease release is a root operation.
def touches : Kind → List Fact
  | .renew | .reserve => [.lease,.budget]
  | .release => []
  | .queue | .childQueue | .wake => [.ordered]
  | .intent => [.intent,.budget]
  | .timer => [.timer]
  | .visit => [.signal]
  | .link | .outcome => [.child]
  | .spawn => [.absence,.child]
  | .barrier | .decrement => [.barrier]
  | .push | .undo => [.ledger]
  | .terminal => []
  | .unique => [.unique]
  | .emit | .request | .reply => [.outbox]
  | .answer | .late => [.inbox]
  | .input => [.inbox,.signal]
  | .review => [.recovery,.receipt]
  | .quarantine => []

def extraReads : Op → List Fact
  | .enqueue => [.budget]
  | .finish | .late => [.receipt]
  | .compensate | .rollback => [.ordered]
  | _ => []

def accesses (op : Op) := (effects op).flatMap touches ++ extraReads op

theorem footprint (op : Op) :
    (accesses op).all (implicitFacts op).contains = true ∧
    (implicitFacts op).all (accesses op).contains = true := by
  cases op <;> decide

-- Protocol-level root reads apply to every transition. The typed
-- primitive supplies any additional explicit predicates via its node.
def rootReads : List Fact :=
  [.generation,.absence,.ownership,.revision,.history,.lease,.clock,.budget,
   .recovery,.pin,.receipt]

def obligations (n : Node) :=
  rootReads.map (·,n.key) ++ (accesses n.op).map (·,n.aux) ++ n.predicates

theorem complete (n : Node) : ∀ a ∈ obligations n, a ∈ needs n := by
  intro a h
  simp only [obligations, needs, rootReads, List.mem_append] at h ⊢
  rcases h with (h | h) | h
  · exact .inl (.inl h)
  · obtain ⟨f,hf,rfl⟩ := List.mem_map.mp h
    have mem := List.all_eq_true.mp (footprint n.op).1 f hf
    exact .inl (.inr (List.mem_map.mpr ⟨f, by simpa using mem, rfl⟩))
  · exact .inr h

theorem localized {p m b d i n} (ok : check p m b d = true) (path : Path p i)
    (atNode : p.nodes[i]? = some n) :
    ∀ a ∈ obligations n, b a.2 = some d := by
  obtain ⟨node,eq,_,localFacts⟩ := closed ok path
  rw [atNode] at eq
  cases eq
  exact fun a h => localFacts a (complete n a h)

-- Every dependency row has a kind, three keys/values and a byte body.
-- The command foreign key provides the remaining immutable envelope.
abbrev Row := List Nat

def record (c : Cmd) : Kind → Row
  | .renew => [1,c.pool,c.unit,c.nonce+1]
  | .release => [2,c.pool,c.unit,c.nonce]
  | .reserve => [3,c.target,c.unit,c.nonce+1]
  | .queue => [4,c.target,c.logical,c.attempt]
  | .intent => [5,c.target,c.run,c.attempt] ++ c.input
  | .timer => [6,c.visit,c.deadline,c.attempt]
  | .visit => [7,c.run,c.visit,c.gen] ++ c.input
  | .link => [8,c.run,c.child,c.arm]
  | .spawn => [9,c.child,c.gen,c.pin] ++ c.input
  | .barrier => [10,c.run,c.visit,1]
  | .childQueue => [11,c.child,c.target,c.logical]
  | .outcome => [12,c.child,c.arm,c.step] ++ c.result
  | .decrement => [13,c.run,c.visit,1]
  | .wake => [14,c.run,c.gen,c.visit]
  | .push => [15,c.logical,c.arm,c.step] ++ c.result
  | .undo => [16,c.logical,c.arm,c.step] ++ c.input
  | .terminal => [17,c.run,c.gen,c.rev+1] ++ c.result
  | .unique => [18,c.scope,c.run,c.command]
  | .emit => [19,c.command,c.peer,c.replySchema] ++ c.result
  | .request => [20,c.call,c.peer,c.requestSchema] ++ c.input
  | .answer => [21,c.call,c.run,c.gen] ++ c.result
  | .reply => [22,c.call,c.peer,c.replySchema] ++ c.result
  | .input => [23,c.call,c.visit,c.gen] ++ c.result
  | .late => [24,c.call,c.visit,c.gen] ++ c.result
  | .review => [25,c.run,c.pc,c.attempt] ++ c.input
  | .quarantine => [26,c.unit,c.nonce,c.attempt]

-- Concrete projection uses 1-based column addresses. Address zero
-- supplies the literal zero. The last two fields select +1 and the body.
def layout : Kind → Nat × Nat × Nat × Nat × Nat × Nat
  | .renew => (1, 21, 23, 8, 1, 0)
  | .release => (2, 21, 23, 8, 0, 0)
  | .reserve => (3, 22, 23, 8, 1, 0)
  | .queue => (4, 22, 18, 26, 0, 0)
  | .intent => (5, 22, 3, 26, 0, 1)
  | .timer => (6, 7, 25, 26, 0, 0)
  | .visit => (7, 3, 7, 4, 0, 1)
  | .link => (8, 3, 24, 19, 0, 0)
  | .spawn => (9, 24, 4, 11, 0, 1)
  | .barrier => (10, 3, 7, 0, 1, 0)
  | .childQueue => (11, 24, 22, 18, 0, 0)
  | .outcome => (12, 24, 19, 20, 0, 2)
  | .decrement => (13, 3, 7, 0, 1, 0)
  | .wake => (14, 3, 4, 7, 0, 0)
  | .push => (15, 18, 19, 20, 0, 2)
  | .undo => (16, 18, 19, 20, 0, 1)
  | .terminal => (17, 3, 4, 5, 1, 2)
  | .unique => (18, 2, 3, 12, 0, 0)
  | .emit => (19, 12, 14, 16, 0, 2)
  | .request => (20, 13, 14, 15, 0, 1)
  | .answer => (21, 13, 3, 4, 0, 2)
  | .reply => (22, 13, 14, 16, 0, 2)
  | .input => (23, 13, 7, 4, 0, 2)
  | .late => (24, 13, 7, 4, 0, 2)
  | .review => (25, 3, 6, 26, 0, 1)
  | .quarantine => (26, 23, 8, 26, 0, 0)

def project (c : Cmd) (k : Kind) : Row :=
  let (tag,x,y,z,inc,body) := layout k
  let col := fun i => (0 :: header c)[i]?.getD 0
  [tag,col x,col y,col z + inc] ++
    (if body = 1 then c.input else if body = 2 then c.result else [])

theorem fields (c : Cmd) (k : Kind) : project c k = record c k := by
  cases k <;> rfl

-- Independent relational lowering. Exactly one row per ordinal per
-- command. The first four rows preserve all inputs and the new revision.
def lower (o : Op) : List Kind :=
  (if o = .rotate then [.renew] else []) ++
  (if o ∈ [Op.rotate,.resumeCall,.late,.review] then [] else [.release]) ++
  (if o = .transfer then [.reserve] else []) ++
  (if o = .enqueue then [.queue] else []) ++
  (if o = .carrier then [.intent] else []) ++
  (if o ∈ [Op.due,.waitInput] then [.timer] else []) ++
  (if o ∈ [Op.waitInput,.request] then [.visit] else []) ++
  (if o = .fork then [.link,.spawn,.barrier,.childQueue] else []) ++
  (if o = .settle then [.outcome,.decrement,.wake] else []) ++
  (if o = .compensate then [.push,.queue] else []) ++
  (if o = .rollback then [.undo,.queue] else []) ++
  (if o ∈ [Op.finish,.emit,.reply] then [.terminal] else []) ++
  (if o = .emit then [.unique,.emit] else []) ++
  (if o = .request then [.request] else []) ++
  (if o = .reply then [.answer,.reply] else []) ++
  (if o = .resumeCall then [.input,.wake] else []) ++
  (if o = .late then [.late] else []) ++
  (if o = .review then [.review,.quarantine] else [])

theorem lowering (o : Op) : lower o = effects o := by cases o <;> decide

def image (c : Cmd) (o : Op) (cols : Kernel.Writes) (tags : List Kind) (encode : Cmd → Kind → Row) : List Row :=
  [header c,c.input,c.state,c.result,
   [if o = .settle then c.child else c.run, if o = .late then c.rev else c.rev+1,cols.slot,cols.work,cols.outbox,cols.ledger]] ++ tags.map (encode c)

def reference (c : Cmd) (o : Op) := image c o (Kernel.spec o) (effects o) record
def materialize (c : Cmd) (o : Op) := image c o (Kernel.columns o) (lower o) project

theorem full (c : Cmd) (o : Op) : materialize c o = reference c o := by
  simp [materialize,reference,Kernel.matrix,lowering,show project = record from funext fun a => funext (fields a)]

theorem lossless {x y : Cmd} {o : Op} (eq : reference x o = reference y o) : x = y := by
  cases x; cases y
  simp [reference,image,header] at eq
  obtain ⟨h,_,_,_,_⟩ := eq
  simp_all

end Bifrost.Payload
