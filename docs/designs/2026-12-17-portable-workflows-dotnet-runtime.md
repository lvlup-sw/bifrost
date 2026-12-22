# Portable workflows on .NET and PostgreSQL

**Revision 14 · Proposed · 2026-12-18**
Supersedes revision 13 (`f93a27b2`) and incorporates the distributed design. This is the single specification for embedded, managed and multi-cell execution. The DR numbers identify the decisions replaced here. Format 5 is the only execution format in this proposal.

**Decision in brief.** Compile an entire service into a pinned program. A pure .NET planner proposes one transition. PostgreSQL authorizes it and commits the evidence and the next action together. A tenant scales across independent writers by moving whole buckets of execution domains. Crossing a domain always uses a durable request and reply. Admission remains local while the tenant limit is enforced by conserved rights.

**[Open the illustrated design](figures/bifrost-runtime-r14.html)** · [Hosts](figures/bifrost-runtime-r14.html#hosts) · [Cells](figures/bifrost-runtime-r14.html#cells) · [Kernel](figures/bifrost-runtime-r14.html#kernel) · [Batch](figures/bifrost-runtime-r14.html#batch) · [Invocation](figures/bifrost-runtime-r14.html#invoke) · [Permits](figures/bifrost-runtime-r14.html#permits) · [Migration](figures/bifrost-runtime-r14.html#move) · [Failover](figures/bifrost-runtime-r14.html#failover)

The figures follow one tenant from a local commit to a remote call and recovery. The [decision crosswalk](#15-decision-crosswalk) identifies changes from revision 13 and the guarantees carried forward.

**Evidence.** [Section 12](#12-verification) records five verified protocol guarantees, their assumptions and local database results. [Section 13](#13-performance) separates measurements from acceptance criteria. The [reproduction guide](../../verification/distributed-workflows/README.md) covers the executable models, SQL fixtures and benchmark. These artifacts exercise the proposed design. The shipped library is outside the change.

| Design question | Sections |
| --- | --- |
| What does the caller get and where does code run? | [Contract](#1-decision-and-observable-contract) · [Components](#2-component-ownership-and-data-flow) |
| What must share a commit? | [Locality](#3-identity-locality-and-routing) · [Compiler](#4-compiler-contracts-and-publication) · [Kernel](#5-local-execution-and-the-postgresql-kernel) |
| What crosses cells? | [Invocation](#6-remote-invocation-protocol) · [Admission](#7-distributed-admission-control) · [Placement](#8-catalog-cuts-placement-and-recovery) |
| What happens under failure and load? | [Durability](#9-durability-and-failure-model) · [Invariants](#10-correctness-obligations) · [Optimization](#11-execution-and-batching) |
| What supports the design and where are its limits? | [Verification](#12-verification) · [Performance](#13-performance) · [Prior art and limits](#14-prior-art-and-decision-limits) |

## 1. Decision and observable contract

**Scale independent decisions within one tenant by giving each execution domain exactly one writable home during normal operation.** An execution domain contains the records whose invariants require a shared transaction. During transfer it can have zero writable homes. A cell is a physical PostgreSQL primary, its HA replicas and the runtime capacity assigned to it. Thousands of domains can share a cell. Add writers by assigning disjoint domains to different cells.

| Caller asks for | Promise | Where the decision takes effect |
| --- | --- | --- |
| Start, step, wait, signal, local child, join, compensation or emission | Conditional state change with its required successor and evidence | One transaction at the current home. A caller-owned transaction takes effect at the caller's commit |
| Work in another worker pool or language | Exact job contract, projected input and outcome only | The original home commits the grant and later the outcome. Workers can run anywhere allowed |
| Work in another domain | Durable intent, repeatable delivery, at most one accepted target start and one application of its result per invocation | Separate source and target commits. Either side can be waiting while the other progresses |
| Tenant limit of 12 concurrent jobs | At most 12 authorized units across all cells under the declared resource policy | Local charge against disjoint rights. Transfers can temporarily reduce usable capacity |
| Strict catalog change | One tenant-wide authorization cut, with a possible pause | One durable control decision after old authorities close |
| Atomic update of independent domains, global read snapshot or tenant-wide FIFO across independent queues | Unsupported by this profile | Co-locate the complete constraint or reject deployment |

The guarantee is conditional on the HA and access assumptions in section 9. There is no end-to-end exactly-once promise for a worker or an external effect. A single hot generation scope, barrier or serial order remains limited by one writer. The target workload has many independently addressable scopes, skew that can be redistributed, and enough local work to amortize occasional remote calls.

## 2. Component ownership and data flow

The example uses tenant T. Accounts 101 and 102 live on A, 201 and 202 on B. Account 101 invokes 201 with logical invocation R42. Both cells may use the same worker deployment. Only the owning cell can accept an outcome. [Compare the hosts](figures/bifrost-runtime-r14.html#hosts) or [follow the cell boundaries](figures/bifrost-runtime-r14.html#cells).

```mermaid
flowchart TB
  SDK["C# and TypeScript builders"] --> V["Compiler and publish validator"]
  V --> C["Control PostgreSQL · tenant catalog, placement, moves, budgets"]
  U["Authenticated commands and callbacks"] --> R["Ingress · derive domain and resolve cached home"]
  C -.->|assignments| R
  subgraph A["Cell A · domains 101 and 102"]
    direction TB
    H1[".NET replicas · resolver, pure planner, commit lanes"]
    D1["Pool dispatchers, allocator, timers and recovery"]
    K1[("PostgreSQL A · guarded kernel functions")]
    T1["Local transaction · state, evidence, successor, rights 1–8"]
    M1["Inbox handler and outbox relay"]
    H1 -->|batched proposals| K1
    D1 <-->|claims and grants| K1
    K1 --- T1
    M1 <--> K1
    K1 -->|synchronous WAL| S1[("Standby A")]
  end
  subgraph B["Cell B · domains 201 and 202"]
    direction TB
    H2[".NET replicas · resolver, pure planner, commit lanes"]
    D2["Pool dispatchers, allocator, timers and recovery"]
    K2[("PostgreSQL B · guarded kernel functions")]
    T2["Local transaction · state, evidence, successor, rights 9–12"]
    M2["Inbox handler and outbox relay"]
    H2 -->|batched proposals| K2
    D2 <-->|claims and grants| K2
    K2 --- T2
    M2 <--> K2
    K2 -->|synchronous WAL| S2[("Standby B")]
  end
  R --> H1
  R --> H2
  C -.->|install authority| K1
  C -.->|install authority| K2
  D1 -->|projected job| W["Compatible workers"]
  D2 -->|projected job| W
  W -->|outcome A| H1
  W -->|outcome B| H2
  M1 -.->|R42 request| M2
  M2 -.->|R42 result| M1
```

Solid database paths end at one primary. Dashed paths cross independent durability boundaries. Each control arrow represents an authenticated controller installing a durable decision through a restricted local function. No SQL transaction waits for another cell, worker or controller over the network.

- **Control service.** A strongly consistent PostgreSQL authority owns tenant namespaces, placement, activation and budget issuance. Partition its records by tenant if necessary. Serialize conflicting administrative operations on one tenant row. Keep a durable operation log, expected versions, participant list, acknowledgements and final decisions. A replacement controller resumes the stored operation. Its process lease alone authorizes nothing.
- **Runtime.** Replicas can serve multiple cells with separate connection pools, queue limits, lane groups and cancellation lifetimes. Group compatible work by physical database and pool, preserving batching across domains. Host affinity, scanner ranges and notification listeners are optimizations. Any qualified replica can reclaim expired work through the kernel.
- **Data service.** One set of versioned kernel functions serves embedded and managed hosts. Embedded deployment can have one fixed home and in-process workers. Distributed embedded hosts must implement the same gates and authenticated transport or refuse those capabilities. Managed ingress derives tenant and actor from the principal. Separate grants authorize publication, operation, relay, budget transfer and placement.
- **Reads.** Resolve authoritative reads at the current primary with an authority check and optional minimum revision. Return a retryable route error while moving. A fan-out listing exposes cell watermarks, partial failures and continuation per cell. Reconcile duplicates by logical identity after a move. Require a coordinated export for a consistent tenant snapshot. Never use a listing or standby read to authorize a write.

### 2.1 Deployment and process boundaries

| Component | Embedded | Managed |
| --- | --- | --- |
| Authoring and publishing | Application compiles and validates its catalog at build or startup | C# or TypeScript publisher submits canonical bytes to authenticated ingress |
| Runtime | Application process owns the .NET coordinator, connection pools and hosted loops | Server replicas own the same coordinator and loops. Clients submit commands and query state over authenticated APIs |
| Job execution | In-process handler with a projected input and a bounded lease, or an authorized remote deployment | External workers advertise job contracts and return outcomes over reusable authenticated sessions |
| Storage and transactions | Kernel functions in the application's PostgreSQL database. Same-home business writes may share the outer transaction | Kernel functions in the owning cell. An API request cannot enlist its client's connection |
| Routing and control | A single fixed assignment can be installed locally. Multiple homes require the full directory, transport and fencing protocol | Ingress uses cached routes. Control PostgreSQL records decisions. Each cell checks its own installed authority |
| Recovery | Hosted recovery scanner uses durable due rows on restart | Any qualified replica for the same cell can resume the same work |

The one-home case has the same authorization, receipt and recovery rules. It needs no network hop for a local child. A job routed to another language or pool remains an execution at the original home.

### 2.2 Inside a cell

```mermaid
flowchart LR
  W["Worker · local handler or external process"]
  subgraph Runtime[".NET host · bounded resources per cell"]
    In["Commands, replies and timers"] --> S["Snapshot reader and pinned program cache"]
    S --> P["Pure planner"]
    P --> L["Commit lanes by pool"]
    D["Dispatcher and renewal loop"]
    C["Host confirms commit"]
    A["Allocator"] -->|confirmed carrier| D
    R["Recovery scanner and relay"] --> In
  end
  subgraph PG["PostgreSQL primary · each function call belongs to one local transaction"]
    Read["Read snapshots"] --- Rows[("Runs, waits, obligations and receipts")]
    Mut["Check gates, lock, validate and apply"] --> Rows
    Mut --> Q[("Queue, lane cursor and intents")]
    Scan["Discover and claim due work"] <--> Rows
    Scan <--> Q
    Grant["Claim, charge and renew"] <--> Q
    Grant <--> Rights[("Rights and attempts")]
    Mut --> Rights
  end
  D -->|projected job| W
  W -->|result plus attempt| P
  S <-->|batched read| Read
  L -->|typed proposals| Mut
  Mut -->|provisional result| C
  C -->|usable direct grant| D
  A -->|allocate carrier| Grant
  C -->|carrier receipt| A
  D -->|claim or renew| Grant
  Grant -->|provisional result| C
  R <-->|bounded sweep| Scan
```

Arrows to stored records denote restricted function access. Planning and worker I/O happen outside kernel locks. A durable commit makes a successor discoverable. A notification merely reduces discovery latency. The host releases replies, grants and messages through the confirmation rule in section 9.

### 2.3 Routing and worker protocol (DR-11 and DR-12)

Require `portable-jobs.v1` with job key, version, request and result schema IDs and digests. A worker need not own the service document. The program chooses pool and recovery policy. The principal determines tenant and actor. Pin a matching non-draining deployment on the attempt. Quarantine invalid registrations and refuse retirement until every reachable job on every live pin has coverage. A change to a guard alone needs no worker rebuild.

One tenant catalog epoch covers the service, ownership, deployment set, adapters and activation. Refresh on the first request after invalidation. Without a notification, check the catalog on demand when the cached epoch reaches 100 ms of age. Bound negative caching. Database gates enforce the cut even against stale caches. Never fall back to a default handler.

The coordinator plans starts and every outcome in process. Reject precomputed starts, worker-supplied continuations and binding evaluation. Quarantine a violating deployment and retain reported effect evidence for reconciliation before any retry. Return only the projected job, authorized attempt and deadline to a worker. Bind callbacks to tenant, invocation, generation, attempt and lease. Check the endpoint allowlist on connect, disable redirects and use mutual TLS for streaming. Restrict signed whole-body requests to a configured single tenant with rotating key IDs. Check separate permissions for registration, publishing, activation, start, signal, approval and operator actions. Record the authenticated approval actor.

Reject publication to an unserved pool. Quarantine and report a bad deployment without blocking unrelated deployments. Every entry primitive can start without a worker round trip. Match the contract again on replacement. Return reusable HTTP/2 streams to their pool on deployment change. Bind each HMAC key ID to the configured tenant. A signature over a complete body cannot authorize an open stream.

Each pool owns independent dispatch, bounded channels, connection limits and timed waits. Stop intake before canceling and joining all hosted loops. Drain confirmed completions and release resources only after their owners exit. Any unresolved attempt remains discoverable by the next host.

## 3. Identity, locality and routing

### 3.1 The unit of placement

Start with the generation key `(tenant, scope)`. Define a versioned, total mapping from that key to a canonical domain. For the first distributed profile use the entire scope as the domain key, or an immutable prefix defined by a single tenant-wide scope grammar. Example — `account/101/order/7` maps to `account/101`. All workflow names, versions and generations using that scope agree. Include the authenticated tenant in every lookup. A payload field can be checked against the scope, never override it.

Map canonical domain bytes to a stable logical bucket by a specified hash and fixed bucket count in an immutable tenant routing policy. Use length-prefixed UTF-8 fields and unsigned big-endian first 64 bits of SHA-256 modulo the configured count. Reject malformed, ambiguous or noncanonical scopes. The complete key remains the identity. Hash collisions only co-locate domains. The directory maps `(tenant, bucket)` to `(cell, placementEpoch, state)`. Move whole buckets. Allocate many more buckets than cells. Changing grammar, bucket count or hash requires a coordinated reindex and proof of preserved identities.

Every start, retry, signal, approval, schedule occurrence, callback, relay, repair and history request must recover the same domain from its established key or an authenticated durable reference containing that key. An opaque ID without an unambiguous route needs a prior immutable binding with unique creation authority or stays single-home. Reject unqualified fan-out writes. Never append a caller-selected shard to a uniqueness key to make it local.

| Identity | Authority and lifetime |
| --- | --- |
| Tenant, workflow name, version, scope | Existing run key. Replacement advances the scope generation. Placement preserves that generation |
| Domain, bucket, placement epoch | Logical domain and bucket survive moves. Each assignment has a fresh monotone epoch, including rollback |
| Catalog epoch, program digest, activation | Catalog epoch fences new decisions. Existing runs pin exact bytes and semantics independent of placement |
| Recovery epoch, run revision, visit, attempt lease | Independent conditional claims. None substitutes for another or for home authority |
| Signal delivery | Run, signal name and delivery ID across generations. Compare name and payload fingerprint. Expected generation is a claim |
| Remote invocation, effect and transfer IDs | Each belongs to one logical operation. Retransmission, worker changes, rebalancing and lost acknowledgements preserve it |

### 3.2 Deriving the boundary

Construct a graph of **facts required together**. Connect every atomic decision to the mutable predicates it reads and writes, including absence, uniqueness, range, ordering and eligibility predicates. Collapse connected components after removing only edges covered by a specific protocol below. Unconditional hashing of roots fails when two roots share a generation, a child completes a parent barrier, or a replay key spans generations. This is a conservative placement test informed by [Bailis et al. on invariant confluence](https://www.vldb.org/pvldb/vol8/p185-bailis.pdf).

| Fact family | Placement obligation |
| --- | --- |
| Generation, run, checkpoint, visit, queue, timer, input evidence, history | One domain including old receipts, replacement and operator paths |
| Ordinary children, arms, links, barriers and compensation | Parent domain, including independently addressable children. Each child's own canonical scope must derive that domain |
| Shared effect or business uniqueness key | Prove the same domain, use a separately qualified external authority, or reject |
| Admission, carrier intent, pool and queue order | Bind to cell-local rights under section 7. A strict order group must have a single home |
| Catalog and deployment eligibility | Replicated immutable bytes with coordinated changes under section 8 |
| Caller-owned business rows | Same PostgreSQL database and transaction as the workflow. Refuse cross-database enlistment |
| Explicit remote invocation | Two independent state machines joined by durable messages under section 6 |

Two domains currently on A may later separate. Enforce these rules even when both happen to share a connection string.

### 3.3 Identity through retries

Keep service schema, dispatch work ID and effect scope distinct from physical carrier, attempt and lease. Renewal keeps the lease ID. A new attempt gets its own identity. Persist a rerun ID before returning it. Historical lookups give no authority to stop or renew active work. Reject empty, default or malformed protected identities at ingress and when decoding storage.

Choose identity-only or content-checked start semantics explicitly. For the latter, fingerprint the **original submission** with the versioned codec before pure entry steps change it. Persist the scope, key, digest version and decision together. Exact retries return the original IDs. A conflicting insert loser re-reads under a fresh snapshot and compares content. Reuse the original wake token on a retried timeout. A missing predecessor blocks an ordered checkpoint. Require review if retained evidence cannot justify a replay decision.

## 4. Compiler, contracts and publication

### 4.1 Single executable contract (DR-1 and DR-14)

Read the header before binding the body. Require `ServiceDefinition.formatVersion = 5`, a supported semantics version and the full required capability set. Reject unsupported versions with `BF102`. Compile every function position in a service as one unit. Reject opaque selectors, runtime delegates and missing edges. Keep the separate `WorkflowDefinitionV1` family independent. TypeSpec owns the wire shape and emits one bundled schema, C# and Zod representation per family. The service compiler owns semantics. Use the existing workflow vocabulary for both.

Ordinary children belong to their parent's program. Only an explicit remote invocation may select a separately activated program. Classify every service member and enum value as retained, lowered or explicitly unsupported. Fail the build on an unclassified addition. Check the service graph directly, without translating through `WorkflowDefinitionV1`.

The declaration pipeline produces the common transition table for local simulation and both durable hosts. `Bifrost.Services` owns the compiled model. Under [U-1](../architecture/invariants/U-1-workflow-durability-via-wolverine-marten.md), `Bifrost.Durable` has no reference to Platform.Contracts, Marten or Wolverine. Schema migrations own the PostgreSQL objects. Keep optional external delivery behind the adapter boundary.

This decision replaces the requirement that only a worker can compute the next state. Pure expressions must survive the loss of the authoring process. Durable state belongs to the coordinator. User code can perform effects only through jobs and their authorized effect protocol.

For example, a service rooted at `account/101/order/7` derives `account/101`. The compiler checks these operations before the catalog can be activated.

| Operation | Compiler decision | Required evidence |
| --- | --- | --- |
| Reserve a child at `account/101/reservation/3` | Ordinary child | Same domain, child link and parent wake |
| Reserve an ordinary child at `account/201/reservation/3` | Reject | The required joint commit would cross domains |
| Invoke `CheckCredit` at `account/201` as R42 | Explicit remote edge | Pinned request and result schemas, target projection, origin visit and edges for success, rejection and cancellation |

### 4.2 Canonical bytes and expressions (DR-2 and DR-3)

`GraphDigest` is the lowercase SHA-256 of the RFC 8785 bytes of the document, as submitted.

- The host does not sort, fill in or strip anything before it hashes. Each SDK sorts sets for stable output.
- The validator rejects a missing outcome edge, a missing time zone, a `null` for an absent member, a duplicate key.
- JSON numbers in a program are integers within ±(2^53 − 1). Larger integers, decimals, durations and instants each have one string form. A finer value is rejected, not rounded.
- Integer and decimal strings reuse `ActionIntegerLiteralV1` and `ActionDecimalLiteralV1`. Scale has no meaning, so `1.50` is invalid.
- The store keeps exact bytes as `bytea`, because `jsonb` reorders keys and rewrites numbers. To verify, hash the stored bytes. Never serialize again.
- No existing digest moves to RFC 8785. Each imported module is hashed with the rule of its own format.

Both SDKs produce the same bytes for the same document. This design does not promise the same document for the same logic.

| Position | Named inputs | Result |
| --- | --- | --- |
| Step | `state` | state |
| Branch case, loop guard | `state` | boolean |
| Sleep | `state` | duration |
| Dispatch request, operation key, deadline | `state` | request, string, instant |
| Outcome reducer | `state`, and one of `result`, `failure`, `cancellation`, `supersession`, `review` | state |
| Signal reducer, signal timeout | `state` and `payload`, then `state` | state |
| Approval | none. It selects an edge, and a timeout takes the rejected edge | none |
| Subworkflow input, completion | `state`, then `state` and `child` | child state, state |
| First-child selection | `state` | starts and eligible keys |
| Join merge | `state`, `arms` | state |
| Compensation reducer and dispatch | `state`, `compensation` | state, request, key, deadline |
| Terminal emission | `state`, `receipt` | message |
| Pool tenant and fairness selectors | `input` | string |
| Schedule input | `occurrence` | job input or state |
| Schema adapter | `payload` | payload |
| Run migration | `state` | state |
| Remote invocation | `state` | canonical target scope and request |
| Remote continuation | `state` and the bound reply variant | state |

The host's batching key is a scheduling hint. It cannot determine program behavior.

Each expression has a constant `kind` drawn from `literal`, `field`, `unary`, `binary`, `all`, `any`, `if`, `object`, `array`, `text` or `update`. Arms that group operators carry a closed `op` value. `field` names its input and path. The set includes conditionals, object and array construction, string concatenation, integer to string, array `length` and `index`, and duration literals. Multiplication, division, aggregates and iteration are excluded, each with its own diagnostic.

- Operators work on decoded values. A result is the same before and after a `jsonb` round trip. Strings support equality only.
- The pinned schema says whether a state or payload field is a JSON number or a decimal string. The evaluator reads the token exactly and writes it back in that form.
- Decimal addition aligns scale and fails only on overflow.
- A nullable field that is absent equals null. A required field that is absent is an error (DR-5).
- The contract freezes only when each row above has a valid fixture and a wrong-type fixture that the type checker handles.

**Schema identity.** C# and TypeScript generate different JSON Schema text for the same type. Publish the job contract with an ID, schema text and digest. A worker repeats the digest of the contract it was built against and checks its own types against that contract. The schema profile supports types, required and nullable fields, enums, open or closed objects, array items and size bounds.

### 4.3 Front ends (DR-6 and DR-13)

Extend `CheckedInlineExpression` to lower expression-bodied static methods and inline lambdas into the same typed tree. Require explicit checked arithmetic. Resolve property names, enum encoding, numeric form and nullability from the declared profile. Support instant arithmetic, comparisons and bounded string interpolation. Reject captures, side effects, hidden I/O and unrecognized calls at the authoring span. No delegate backend is available.

Publish the TypeScript builder, client, publisher and worker as `@lvlup-sw/bifrost` for Node 22 and 24. Pin the generated `@lvlup-sw/bifrost-contracts` data package exactly. Scan raw JSON for duplicate keys before parsing. Use generated command bodies and the same job contracts over `node:http2` for discovery, execution, memo, effects and reusable sessions. Match by negotiated capabilities and schema digests. Both SDKs share positive and negative fixtures for bytes, limits and reductions.

At startup compare the registered serializer with the catalog profile and refuse a mismatch. Preserve `BF114` for unsupported inline constructs. Report nonportable C# at its exact span through the source diagnostic catalog. Compile TypeScript strictly and match outcomes exhaustively. Generate validators and wire bodies from the pinned contracts package. Ship the SDK on the product release train after its contracts dependency. A changed golden document means a new digest and requires a compatibility note.

### 4.4 Compilation pipeline

```mermaid
flowchart TB
  CS["C# declaration pipeline"] --> IR["Canonical format 5 service"]
  TS["TypeScript builder"] --> IR
  IR --> V["Reconstruct facts, edges and guards"]
  V --> K{"Can each atomic predicate stay in one domain?"}
  K -->|Yes| L["Local instruction and guards"]
  K -->|No| X{"Explicit supported protocol?"}
  X -->|No| E["Reject with the conflicting keys and witness path"]
  X -->|Yes| M["Remote messages, escrow or control barrier"]
  L --> P["Validate manifest and lower the flat program"]
  M --> P
  P --> A["Publish immutable bytes and activate under the catalog gate"]
```

A remote edge changes the contract to separate commits. The compiler must never turn an ordinary child or shared uniqueness constraint into a remote edge on its own.

1. **Type and canonicalize.** Extend the TypeSpec service family in `Bifrost.Platform.Contracts`, bundled C#, JSON Schema and Zod emitters and fixture corpus. Extend `CheckedInlineExpression` and the TypeScript builder with the same closed scope projections. Reuse DR-2/3 number, absence, normalization, path and evaluation limits. Validate submitted RFC 8785 bytes as supplied. Hash those bytes for `GraphDigest`. Bind grammar meaning, remote contracts, policy and outcomes into the digest. Keep physical cells, epochs and live budgets outside it.
2. **Summarize each primitive.** Generate exhaustive descriptors for generation and run keys, reads, writes, negative predicates, replay scope, admission dimensions, ordering, effect scope and recovery obligations. Include failures, retries, rollback, abandonment, cancellation and migration. An unrecognized primitive fails closed.
3. **Close over control flow.** Propagate symbolic domain expressions through every reachable edge, join, loop and ordinary child graph to a fixed point over a finite set of facts (same, distinct, runtime check, unknown). Compare canonical projections structurally. A known domain mismatch fails even when the domains hash to the same bucket. A bounded dynamic key may use an explicit equality guard if all keys can be recomputed before mutation and checked by the kernel. A guard must compare canonical domain bytes before bucket hashing. Unknown side effects, opaque selectors and unbounded predicate sets fail. A mutable field may select a target, never re-key an existing run.
4. **Discharge shared constraints.** For each nonlocal predicate require a supported protocol and its preconditions. Remote nodes produce request, wait, reply and cancellation obligations. Prohibit treating them as ordinary links or sharing a compensation stack. Reject cyclic synchronous dependencies. Require an acyclic graph of awaited remote workflow contracts across active and still-reachable pins, plus bounded fan-out and depth. Admission must also avoid resource cycles (section 7).
5. **Emit a checkable manifest.** For each node emit the descriptor version, symbolic keys, guard indices, required capabilities, target contracts, local successor writes and recovery action. Key it by digest, semantics and checker version. The server independently reconstructs and validates the manifest from the bytes. A client assertion is insufficient. The publisher checks tenant-wide grammar, shared-key ownership, capability coverage, job and remote schema coverage, and cross-service cycles before activation.
6. **Lower once.** Extend the DR-4 integer-target flat array with precomputed selectors, domain guards and remote cursor kinds. `Plan(program, snapshot, input, facts)` remains synchronous and deterministic. Facts supply ordered identities and logical time. Resolve routes and mutable admission outside planning. Retain one parse, overlay and write. The same compiled result enters local, embedded and managed execution. A local simulator records proposed remote requests without claiming durable delivery. `Bifrost.Durable` takes opaque bytes, digests and compiled results through the existing dependency boundary.

**Error contract.** Give a C# source error an AGWF diagnostic with exact span, a document error a BF diagnostic with JSON pointer, and internal bypasses a BFI diagnostic. A diagnostic identifies the violated predicate, witness path, two conflicting keys and remedy. For example, `fork[1] → child Reserve → account/201` conflicts with parent `account/101`. Select a local scope or author a remote call and handle its failure. Header-first readers reject unsupported versions per DR-1.

**Required fixtures.** Pin identical C# and TypeScript bytes, plans, digests and proposals for the positive example. Include aliases of the same scope, malformed UTF-8, Unicode variants, numeric overflow, stale grammar, a forged certificate, cross-scope replacement, cross-domain child, hidden effect uniqueness, remote cycle and absent cancellation edge. A dynamic guard failure before start stores nothing. A deterministic fault after acceptance follows DR-5 and retains the input for review.

### 4.5 Planner (DR-4)

Compile to flat instructions with integer targets, typed slots, precomputed field paths and bound input indices. Traverse pure nodes using one parsed state, a bounded overlay and one final serialization. Emit an immutable proposal with the original claims, delta, evidence and an exhaustive successor variant. Only the kernel may accept it.

```text
Plan(program, snapshot, input, facts) -> proposal | decision failure
```

- A proposal is a pure function of its four arguments. Facts include an ordered source of identities and one `now`. The same input gives the same bytes on every run.
- `now` is the snapshot's database time for approvals, signals and timers. A job outcome has no snapshot read, so it records the host time. PostgreSQL decides deadlines in both cases. That `now` is a recorded logical instant for the plan (U-16). Only the kernel clock sampled under lock can establish lease validity. A delay that the planner computes, such as a retry delay, a sleep or a job timeout, is stored as a duration, and the kernel function adds it to its own clock sample. A deadline position of DR-3 returns an instant that comes from the state, because no position has a `now` input, and it is stored as that instant. A wrong host clock therefore moves no due time.
- The planner is synchronous. A host resolves the compiled program once, when a grant or snapshot arrives, and keeps it in the resident payload.
- Compiled programs are cached by tenant, digest and semantics version, with one compile for concurrent misses and byte limits for the host and the tenant.

**Limits.** Initially allow 16,384 evaluated nodes and 4 MiB of reads and writes per transition, depth 32, 256 KiB of state and 32 fork arms. Publication computes the worst case of each pure path and rejects a program over the limit. A loop whose body crosses a durable boundary has no iteration cap.

The expired-dispatch fold can join up to 64 pure paths in one transition, and each hop is charged to the same limit. Before a hop that does not fit, the planner proposes saving the current cursor with a due wake. The fold never causes a limit failure.

### 4.6 Publication and pinning (DR-9)

| Table | Key | Content |
| --- | --- | --- |
| `portable_program` | `(tenant, graph_digest)` | Exact bytes, format and semantics version, publisher, time, retired flag, proof status. A check requires that the key equals the hash of the bytes |
| `portable_program_pointer` | `(tenant, service_schema, service_key)` | Active digest and activation id, changed by compare-and-set |
| `portable_workflow_owner` | `(tenant, workflow_name)` | The one service that can use the name |
| `portable_schema_adapter` | `(tenant, source_digest, target_digest)` | Adapter expression. The receipt records the adapter that was used |

A workflow name has one service owner per tenant because service identity is absent from the run key. Publish exact bytes under a dedicated grant. Reject unresolved ontology references and missing deployments before activation. Move the pointer for the whole service. Pin the digest, semantics, activation and deployment on each run. One resolver handles compiled and submitted catalogs. Retiring a program prohibits new starts and preserves the pinned bytes, adapters and evidence for replay. Activation follows section 8.

## 5. Local execution and the PostgreSQL kernel

### 5.1 Durable records and capabilities (DR-10)

Embedded and managed hosts start with the same format 5 schema, program resolver and conditional write path. Reject unsupported schema versions or missing capabilities before accepting work. Use restricted execution roles. Only the matching kernel functions may write. Enforce tenant isolation, bounded inputs, constrained search paths, uniqueness and exact affected-row counts in PostgreSQL.

| Authority | Key | Essential state |
| --- | --- | --- |
| Control | tenant, bucket | Policy digest, cell, epoch, pending move, immutable decision log |
| Control | tenant, catalog epoch | DR-9 owner, activation, retirement, adapters, deployment set, cut participants and acknowledgements |
| Control | tenant, resource, budget version | Limit, unit namespace, initial issuance, frozen participants and resize decision |
| Cell | tenant, bucket | Installed assignment, epoch, open/closing/sealed state, move ID and seal marker |
| Cell | tenant, catalog epoch | Verified immutable programs, adapters and deployments, active authorization and barrier state |
| Domain | Run and visit keys | Runs, generations, visits, signals, queue, attempts, checkpoints, barriers, ledger, review and receipts |
| Domain | tenant, origin domain, invocation ID, direction, message kind | Immutable envelope, fingerprint, inbox decision or outbox progress, claim, next attempt |
| Domain | tenant, origin domain, invocation ID | Target binding, run or tombstone, decision, result digest and origin visit correlation |
| Cell | tenant, resource, unit ID | Ownership version, state, holder, transfer, durable release evidence |
| Cell | tenant, resource, transfer ID | Exact unit/version set, peers, debit or credit receipt, delivery status |
| Cell | cell, pool, lane | Writer term, durable version, next ordinary turn and decision evidence |
| Control | authority, configuration, term | Voter set, candidate, boot identity, fence evidence, confirmed prefix and immutable winner |
| Recovery | authority, recovery epoch, batch | Permit, transaction receipt and confirmation state |

Derive buckets from protected keys or use a narrow indexed side relation. Keep cell-level permit ownership out of domain snapshots. Packet handlers must compare the stored target, caller and fingerprint on conflict. A matching ID alone is insufficient. Index unconfirmed outbox rows by due time, pending obligations by domain, and free rights by resource. Partition cold receipts separately only with identical uniqueness and retention semantics.

### 5.2 Prepare, authorize, apply, confirm

[Figure 3 · From planner to confirmed grant](figures/bifrost-runtime-r14.html#kernel)

1. Authenticate and derive the stable domain. Resolve a cached assignment. Obtain the pinned program with the resident grant or a batched snapshot. Resolve cold misses once per tenant, digest and semantics. Evaluate selectors, adapters and the plan before opening the kernel transaction. Never cache authoritative mutable state across replicas.
2. Place the proposal on a bounded lane for its database and pool. Include original operation ID, semantic fingerprint, scope, expected authority, input evidence, required guard values, proposed delta and typed successor. Batch independent items only. One run participates once per batch. Keep DR-7's 128-item and byte limits for wait inputs.
3. For a scheduled drain, first lock the lane row by stable key and compare writer term and version. Acquire transaction gates in canonical order for tenant catalog, budget and placement where applicable. Ordinary writers take shared gates. A controller sealing or replacing authority takes the corresponding exclusive gate. Verify installed state and expected epochs in a **fresh statement after acquiring the locks** at READ COMMITTED. Compute the bucket from protected keys. Reject a stale route even if the run is absent. A request cannot enroll an unauthorized bucket. Use the same gates on bulk claims, renewals, maintenance, schedules, inboxes, outboxes, privileged repair and control installations.
4. Preserve DR-7 order within the gates. Take history and child-order advisory locks, generation, run, visit, signal, child link or barrier, queue, slot, intent, pool and tenant count in phases with deterministic key order. Serialize competing invocation decisions by an invocation advisory key in the first advisory phase. Lock rights last in resource and unit order. A transfer that holds rights never goes back for a run or pool. Admission taking pool locks first must skip every conflicting earlier lock. Discover candidates without authority, then revalidate under these gates. A skipped row proves neither absence nor capacity.
5. Check generation, revision, node, status, applicable visit, attempt token, recovery authority, deployment and domain equality. Sample `clock_timestamp()` once after the locks for time decisions. Equality with expiry is stale. Derive relative deadlines from that sample. Use planner time only for recorded logical decisions. Drive all dependent writes from accepted rows. A stale item has no effects. Roll back the batch on impossible cardinality or violated internal consistency.
6. Write the accepted state, evidence, rights transition and successor in one commit. Return one result per item. Expose a grant, acknowledgement, transfer or message only after durable confirmation under section 9. Recheck that the lease is usable before invoking a handler. Ambiguous completion goes through reconciliation with the original identity and matching evidence before any retry that could duplicate work.

A gate can use namespaced transaction-scoped shared advisory locks and an exclusive administrative lock. Sort and deduplicate the actual lock IDs. Collisions serialize unrelated work. Bound distinct keys per batch and use try-locks to isolate busy groups. A higher isolation caller may retain a stale snapshot after waiting, so refuse movable enlistment above READ COMMITTED until a separate proof exists. See [PostgreSQL locking](https://www.postgresql.org/docs/16/explicit-locking.html#ADVISORY-LOCKS) and [statement snapshots](https://www.postgresql.org/docs/16/transaction-iso.html#XACT-READ-COMMITTED).

**Lease checks (DR-17).** Apply this same lock, clock and compare sequence to carrier rotation and parking, memo writes, effect journal and session updates. Lock the row that actually owns the live lease. A generation lock alone cannot exclude a lease replacement. Stale means zero changes to counters, evidence, attempts, cursor and delivery. Report the typed stale outcome. Exercise an owner replaced while blocked and a lease expiring during a lock wait as well as wrong scope, valid and already expired claims.

For rotation, delayed parking, session commit and renewal, and both carrier-backed and kernel-backed memo writes, lock exactly the live representation. Refuse ambiguous backing. Renewal never shortens a lease. Lock before reading or inserting a memo, recheck ownership on retry and use a fresh read when a concurrent unique-key winner was invisible to the insert. Serialize rotation, cancellation and renewal publication in memory. Ignore late success and failure for a previous rotation epoch. Settle every rotation on error and run user callbacks outside the gate.

### 5.3 Successor matrix (DR-8)

```mermaid
flowchart TD
  D["Accepted dispatch proposal"] --> P{"Target requires a carrier?"}
  P -->|Yes| I["Write one allocator intent"]
  I --> A["Allocator claims, charges and confirms a grant"]
  P -->|No| S{"Compatible held slot or reserved target with all rights?"}
  S -->|Yes| G["Rotate or grant in the transition"]
  S -->|No| Q["Write a durable queue row"]
  Q --> C["Dispatcher claims and confirms a grant"]
  G --> H["Confirm the transition and grant"]
  A --> W["Recheck lease before worker I/O"]
  H --> W
  C --> W
```

The intent, direct grant or queue row is written with the state change. Claiming an intent or queue row is a later transaction. Caller-owned starts and waits always defer dispatch until their owner commits.

Each row is one logical transition over at most one **existing** run. Multiple such transitions can share a physical commit. Neither the planner nor worker code executes in these transactions.

| Operation | Commit at home | Follow-up |
| --- | --- | --- |
| Same-pool job | State and lease rotation, transfer held charge once | Dispatch confirmed resident grant |
| Cross-pool job | State, release old slot, bind reserved target and rights if eligible, otherwise queue | Target claims if queued |
| Carrier pool | State, release and allocator intent only | Allocator grants through the same admission checks |
| Retry, sleep, approval, signal | State, release, durable due row or visit and timer, wake if already eligible | Due claim or wait application |
| Local child or fork | State, links or barrier, new runs and queue rows | Independent local claims |
| Child or arm settles | Own terminal state, outcome, grouped barrier decrement and final parent wake | Parent separately plans the join |
| Compensable success, rollback | Own ledger update with accepted state and successor | Merge arm entries by recorded time, arm index and step |
| End or emit | Terminal state, release, projected emission receipt when required | At-least-once relay with stable message identity |
| Remote invocation | Waiting visit, release and request outbox | Request relay, target acceptance |
| Remote target finishes | Terminal decision and reply outbox | Result relay |
| Remote result arrives | Deduplication, durable input and correlated wake, or late-result evidence | Origin separately plans the continuation |

A newly accepted approval commits the decision and successor together. `DecidedNotAdvanced` recovers an already recorded decision. Resume rebinds the visit and wake to the current generation under lock. A completed subworkflow follows its declared `Next` continuation. Delayed parking under a live lease must write a valid durable retry and release the old slot immediately, even for a fast-path carrier. Materialization, effect authorization and effect observation all repeat the post-lock live check.

**Choose the successor route before applying the same-pool shortcut.** Supervised, isolated, quota, fairness, relaxed and batch pools that require a carrier get one allocator intent. The ordinary queued claim skips these pools. Writing only a queue row there would strand the job. A plain pool needs no carrier even after failure or a wait. Reuse a compatible held slot on rotation, bind a reserved target slot and rights on direct transfer, or persist a queue row when capacity is unavailable. Retry, wake, compensation, rerun and reclaim each acquire or inherit capacity.

Record compensation evidence on the executing run under its accepted attempt. Keep arm state in its final checkpoint and store only the small outcome on the barrier. History reads require no new history write or full state load. A failed dispatch followed by pure reductions and an end remains failed. An explicit recovery outcome such as a successful fallback dispatch can change that settlement.

History is derived from checkpoints, visits, links and receipts. Store one outcome per arm. Aggregate newly accepted arms per barrier before advancing its count. Only the transition to the final count inserts a parent wake. A parent continuation runs later under its own revision fence.

### 5.4 Wait inputs (DR-7)

These are logical operations in the format 5 schema. The dispatcher submits a signal without a proposal first. For a waiting run the result supplies the inputs needed to plan.

| Operation | Contract |
| --- | --- |
| `read_workflow_snapshots_v1` | One statement for an array of runs, no row locks. Returns run key, generation, revision, status, node, origin, pinned digest, newest checkpoint, visit, next eligible signal and database time. Program bytes come once for each distinct digest that the host does not hold. For a run that waits on a child link or barrier, it also returns the index, outcome and final checkpoint state of each settled child or arm. For a join or rollback, it returns the ledger entries. The byte limit of the batch covers all of it |
| `register_wait_v1` | Commits the wait, its visit and its timer together, and releases capacity. If an eligible signal is buffered, it also stages a run-ready wake |
| `apply_wait_inputs_v1` | Takes typed arrays, up to 128 runs and a byte limit. Returns one result for each item. Serves approvals, signals, timers and parent wakes |

**Results.** A closed type with a required match (U-19). `Applied`, `Duplicate`, `DecidedNotAdvanced`, `Buffered`, `WaitingForDecision`, `Stale`, `Busy`, `Conflict`, `Forbidden`, `NotFound`, `Superseded`, `Terminal`, `Expired`, `NotDue`, `Invalid`. `Stale`, `WaitingForDecision` and `DecidedNotAdvanced` carry a fresh snapshot. When the run still waits and an eligible signal is buffered, `Applied` and `register_wait_v1` return that signal with the new revision and database time. The host already holds the new state, so it decides and applies with no claim and no read. The run-ready row stays as the wake after a crash.

1. Validate each payload independently on the host and with `pg_input_is_valid` in SQL. On a known abort caused by an individual payload, split and retry. Reconcile an unknown outcome before resubmitting.
2. Return `Busy` for a locked generation or run. Retry the same proposal with backoff. After 50 ms of contention use the store-and-wake path for signals. A stale revision requires replanning. A stale assignment requires rerouting.
3. Use `SKIP LOCKED` for shared lanes. Hold blocked job outcomes and renewal work in a separate bounded queue. Recover through the attempt protocol on host loss. A blocked commit never becomes a failed handler result.
4. Follow the phases in section 5.2 for the whole batch. Sort by `COLLATE "C"` and use `FOR NO KEY UPDATE` for runs. Distinguish absent from locked in a later statement.
5. Sample the database clock after locking. A decision already accepted for the same visit retains its original time and actor.
6. `Duplicate` for a decision means the run left that visit. `DecidedNotAdvanced` returns the saved outcome, ID, actor and time. Plan again and apply under that decision ID without retesting its deadline.
7. Buffer valid early signals on a live run. Recompute one `workflow_queue` row from the earliest eligible input or deadline. The visit owns the deadline. Retry, sleep and dispatch wake times remain independent.
8. A pending visit with an eligible signal always has a durable wake. Separate admission and due-wait indexes so overdue timers cannot inflate the admission scan.
9. Compare signal name and payload under the run, name and delivery ID across generations. Compare approvals by visit and decision ID. Changed content conflicts. Bind each start to its declared replay policy and immutable identity.
10. After three lost races, store the signal and wake together under the run lock or return retryable `Busy`. A reserved slot can authorize an immediate successor in an owned transaction. Without one, enqueue.

**Enlistment.** Use one authorized same-home connection, one domain and READ COMMITTED. Send savepoint, apply and release in one `NpgsqlBatch`. Hold authority gates through the owner's commit. Enqueue only. No direct grant, publication or remote call inside the transaction. Retry the whole transaction on `40P01`. Business rows move with their domain or require fixed placement. A remote outbox row can join the commit. The target's business change cannot.

**Publication authority.** An enlisted participant can stage through a savepoint. Only the owner can commit or roll back the outer transaction. Even when coalescing, keep strict inserts by full service, run and sequence identity. Roll back a failed stage to its savepoint or abort the unit. Keep result arrays and counters private until commit. Discard staged notifications on rollback. An outer callback is a hint and may be absent. Discover the committed receipt independently and apply section 9 before publishing. A caller cannot issue its own confirmation token.

An emitting end writes `workflow_emission_receipt` and the projected payload with the terminal decision. A relay retries the same message and destination after an ambiguous acknowledgement. Where receiver deduplication is promised, commit inbox evidence, business effects and the contiguous checkpoint together before acknowledging. An optional transactional adapter must enlist its durable outbox write in the owning transaction. No external send runs inside it.

### 5.5 Decision failure and review (DR-5)

| Cause | Input | Run |
| --- | --- | --- |
| A signal payload does not fit the pinned schema, and no adapter applies | Refused at delivery, or discarded with a receipt if it was buffered | Keeps waiting |
| A job result does not fit | Stored as evidence | Final failed outcome. The authored retry does not run. `ReviewRequired` if an effect permit is open |
| A limit, an overflow, or a fault of the program | Stored, not consumed | `ReviewRequired`, with program digest, node key, limit and input identity. The slot is released in the same commit |
| Start, schedule input or selector fault before run creation | A start stores nothing. A schedule occurrence is settled as failed | No run. The schedule continues |

The run uses the existing `ReviewRequired` status with a reason. Signals continue to buffer during review.

An operator has two ways out, on both hosts:

- **Migrate.** The run moves to another program with a new generation, a target node and an adapter from the old state schema. The host evaluates the adapter. A failure leaves the run unchanged.
- **Abandon.** The run becomes `Cancelled` under the generation fence. Abandon closes its visit and queue row, records the actor and reason, and refuses while an effect permit is open. A child or fork arm releases its parent in the same commit.

Retain the original evidence, generation and outstanding remote correlations during review. Resolve open effects before permitting an operation that would destroy their owner. Migration uses a checked adapter between supported programs. It never asks a worker to supply the new state.

### 5.6 Restart with empty memory

A missing pin or unavailable deployment is an infrastructure condition. Keep the obligation discoverable and alert the operator. A sweeper cannot turn the missing activation into a failed business outcome.

Declare evidence, discovery index and permitted next operation for every durable position. Scan bounded pages on startup and periodically even with empty queues. Use tenant and service isolation, expiring repair claims and the existing due timer. Preserve reclaim and timed-scan demand across gate contention. Escalate repeated failures to review with evidence intact.

| Position found | Recovery action |
| --- | --- |
| Queued, delayed, sleeping or executing | Claim eligible work, consume a matching due token, or reconcile saved outcomes before reclaiming an expired attempt |
| Waiting for a decision, child or effect | Use the saved decision, participant evidence or review path. Retain original due instants |
| Registration interrupted | For an auxiliary registration that spans commits, persist a generation- and revision-scoped repair marker with the original position. Clear it only with the matching cursor or applied decision. Normal wait entry remains atomic |
| Paused or in review | Preserve reason and continuation. Require authorized resolution |
| Terminal with outstanding deliveries | Complete delivery without running the workflow again |

A scheduled occurrence uses its recorded calendar instant, time zone, policy and version. Check live ownership against the database clock. Normalize timestamp precision and UTC at the codec. Use monotonic elapsed time for local waits. Replacement fences stale occurrences and preserves the ordered checkpoint across gaps.

## 6. Remote invocation protocol

[Figure 5 · R42 between two accounts](figures/bifrost-runtime-r14.html#invoke)

`InvokeRemote` is an explicit durable request and result. Ordinary fork, child and rollback keep local semantics. The source may react to a committed rejection, failure or cancellation. Any compensating remote work is another explicit idempotent invocation. There is no distributed rollback or atomic join.

```mermaid
sequenceDiagram
  participant A as Account 101 in A
  participant X as Retrying relays
  participant B as Account 201 in B
  A->>A: A1 commit wait and request R42, release slot
  A-->>X: Claim confirmed request
  X->>B: Deliver R42 with original fingerprint
  B->>B: B1 commit inbox and local start or rejection
  B-->>X: Acknowledge after confirmation
  X->>B: Retry R42 if acknowledgement lost
  B-->>X: Return stored decision
  B->>B: Local jobs, waits and settlements
  B->>B: B2 commit terminal result and reply R42
  B-->>X: Claim confirmed reply
  X->>A: Deliver result R42
  A->>A: A2 commit input receipt and wake
  A-->>X: Acknowledge after confirmation
  A->>A: A3 plan and commit continuation once
```

**Envelope.** Bind protocol version, tenant, origin domain and run, originating generation and visit, logical invocation ID, target domain and scope, workflow key and version, request and result schema digests, immutable input, authorization context and message kind. Hash canonical semantic fields and bytes under a versioned, domain-separated encoding. Keep transient addresses, credentials, placement epochs and transport attempts outside the fingerprint. A cancel names the original request fingerprint. Authenticate both peers, check the target grant and content limits, and bind the sender to the origin. Initial scope is intra-tenant only.

**A1.** Allocate the invocation identity from recorded planner facts, scoped to this logical visit and occurrence. Preserve the same ID in the wait, outbox and retries. Pin the requested contract. A repeated commit against the old revision cannot create another invocation. Relays claim committed rows with expiring, fenced claims, resolve the target's current home and retry with bounded backoff. An acknowledgement updates only the sender's delivery record.

**B1.** Serialize by invocation key. On first receipt, validate policy, schema, immutable target and currently authorized compatible activation. Pin the selected target digest and bind one target run identity. Insert inbox and local start or queue atomically. An existing unrelated run at that key is a conflict. A permanent authenticated refusal commits a terminal rejection and reply together. Capacity pressure, missing authority or unavailable catalog yields retry without acceptance. Route a misdelivered packet to the authoritative target derived from its authenticated request. Reject a conflicting target before any local inbox insert. Separate target inboxes cannot enforce global uniqueness for a forged second address. A byte-equivalent duplicate returns the recorded decision even if the default activation has changed. A content mismatch is a conflict with audit evidence. Authentication failure discloses no existing receipt.

**B2.** Target completion and cancellation compete under the same invocation and run fences. Select exactly one terminal decision and immutable reply. If cancellation arrives first, persist a pre-start tombstone and cancellation reply, so a delayed request cannot launch. If already running, record cancellation intent and settle under the target's cancellation policy after resolving open effects. A late cancel returns the existing decision. A source timeout can trigger a durable cancel and a status query. It proves nothing about execution at B.

**A2 and A3.** Validate the expected peer, contract, invocation and result fingerprint. Commit one receipt plus one eligible input and wake under the origin visit fence. If the origin has advanced or been replaced, retain late evidence without waking a different generation. Repeated replies return the original receipt. A3 consumes the input once under revision and visit checks. A deterministic reducer failure leaves it recoverable. Keep outstanding obligations accessible after origin cancellation or review. Refuse an operator migration that loses correlation with a live invocation. If ordered delivery is declared, persist sequence and missing predecessors, request retransmission and block release across gaps. Default ordering is per invocation only.

**Recovery and retention.** Scan due outboxes, expired claims, unresolved cancellation and accepted invocations lacking progress. A crash after any commit restarts from its durable successor. Requests and replies can cross in flight. A reply may arrive before a request acknowledgement. Keep decisions, fingerprints, tombstones and transfer receipts indefinitely in the first profile. Compact only with a later protocol proving a durable low watermark across senders, backups, moves and retries, plus rejection of older input. Bound pending bytes and publication rates, reserve response capacity on acceptance and backpressure new work before exhaustion. Deleting old deduplication evidence by age alone re-enables duplicates.

## 7. Distributed admission control

### 7.1 Conserved rights

For each hard divisible dimension, the tenant budget authority creates exactly L uniquely numbered units in a non-reusable namespace. Treat the authority as the first holder. Assign through the same transfer protocol as a cell. At a consistent logical cut, classify each unit once.

```text
L = unassigned + inTransit + free + reserved + active + uncertain
reserved + active + uncertain <= L
```

A debit with no matching committed credit is in transit. A credited unit belongs to the receiver even if its acknowledgement is lost. Historical receipts are evidence, never extra units. A dashboard assembled from asynchronous observations cannot establish this equation. Reconstruct each version chain or take a coordinated cut for audit. This adapts [Balegas et al.'s bounded counter](https://arxiv.org/pdf/1503.09052) to explicit, durable ownership transfer.

**Charge.** Under the local admission locks, reserve every required dimension together or grant none. Bind a unique holder to each charge. A host's worker reservation is additional to the durable right. Transition free → reserved → active. A same-pool rotation changes the holder conditionally, with no free interval. Release exactly once by matching holder and unit version. Double callbacks, cancellation and stale completion cannot release a successor's charge. Local reservations that never reach SQL are released by the host owner. Durable reservations have a recovery binding and a fenced release path.

**Define the resource.** A logical lease limit bounds current authorizations. For a physical job or external spend limit, a lost worker may still consume the resource. Move the charge to uncertain until independent evidence proves termination or settlement. Require a provider-side fence, idempotency or enforced ceiling as appropriate. A lease timeout alone cannot free uncertain consumption. Refuse hard physical promises that the provider cannot enforce. Keep independent recovery permits separately from capacity rights.

**Queueing.** Preserve the U-14 locked census for allocator pending and unscheduled starts. Acquire the pool lock before the count statement, filter saturated tenants before candidate limits, and exclude timed waits from that start budget. If a hard pending limit spans cells, allocate a separate set of rights. A caller-owned enqueue that cannot take the required locks must use a preallocated, transactionally consumed producer allowance or be refused for this policy. Never let a retry, wake, settlement or cancellation depend on fresh external start admission. Reserve independent connections, scheduling service, durable space and recovery capacity for accepted work.

**Avoid circular wait.** Release execution rights at remote wait entry. Before accepting a root reserve enough bounded continuation storage for its local obligations. Classify remote starts separately with protected service for already accepted requests and replies. Require an acyclic dependency order and a positive service allocation at every supported depth, or reject the policy. A wait retaining the only right required by its callee is invalid. A zero limit intentionally pauses progress.

Share producer admission per data source. Cancellation and late callbacks release each reservation at most once. A local worker holding the last permit must yield or use a nonblocking acquisition. It cannot wait for itself. Cross-pool changes order pool locks by stable key.

### 7.2 Transfer, resize and fairness

1. Request a transfer of a specific set of free units from A to B. Use a stable transfer ID bound to tenant, resource, source, destination, budget version and exact ordered list of unit IDs with prior and next ownership versions. Each holder has a unique predecessor certificate per unit, rooted in issuance.
2. A locks the units in order, verifies free possession and the expected versions, consumes local spendability and appends the immutable debit and delivery obligation atomically. A conflicting transfer loses. Only a durably confirmed debit can be sent.
3. B accepts an authenticated debit addressed to B from the preceding owner. Validate the issuance and transfer chain, namespace, version continuity, participant authority and fingerprint. Verify missing history against durable certificates before crediting. Commit one credit receipt and the owned units atomically. A unique key on resource, unit and incoming ownership version plus immutable transfer receipts prevents reuse. Check the exact receipt first on replay, even after onward transfer. A stale version never overwrites a higher one.
4. A records the acknowledgement for delivery cleanup only. A lost reply triggers a retry or receipt lookup. Never refund by timeout. To reverse, complete the credit and make a new transfer back. Unavailable peers strand capacity. Rebalancing policy may use observed demand, minimum reserves and hysteresis without granting spend authority.

For T, A begins with 1–8, B with 9–12. Assume six active at A and four at B.

| Cut | A active / free | In transit | B active / free | Uncertain | Total |
| --- | --- | --- | --- | --- | --- |
| Initial | 6 / 2 | 0 | 4 / 0 | 0 | 12 |
| A debits 7 and 8 | 6 / 0 | 2 | 4 / 0 | 0 | 12 |
| B credits, ACK lost | 6 / 0 | 0 | 4 / 2 | 0 | 12 |
| Duplicate, then B grants both | 6 / 0 | 0 | 6 / 0 | 0 | 12 |
| One physical job loses contact | 6 / 0 | 0 | 5 / 0 | 1 | 12 |

[Figure 6 · Follow units 7 and 8 through a lost acknowledgement](figures/bifrost-runtime-r14.html#permits)

```mermaid
flowchart LR
  F["Freeze new charges, issuance and debits"] --> D["Drain existing obligations"]
  C["Credit prior debits at original recipients"] --> D
  S["Settle or reconcile existing charges"] --> D
  D --> V{"All participants accounted for and consumption fits?"}
  V -->|No| P["Stay frozen and keep recovery open"]
  P --> D
  V -->|Yes| R["Stage free retirements or fresh issuance"]
  R --> A["Commit version once and reopen on that version"]
```

**Resize.** Stop intake at each participant before waiting for existing transactions to drain. Freeze issuance, new charges and new transfers under the old version. Drain in-flight debits through their original destinations and permit settlement. Reconcile all units. For a decrease, wait until consumption fits, retire enough exclusively free units and activate the new limit under one control decision. For an increase issue fresh IDs once. Stage changes before deciding, reopen only on the recorded version, and preserve holder bindings. Report pending until the cut is safe. No unreachable participant may be presumed empty.

The receive path for an already committed debit must remain enabled during the freeze. Authenticate the original transfer certificate and recipient even when the invocation has moved to a different cell. A moved invocation may need a separate transfer to fund its new home. A promotion must preserve historical credit receipts, including those for retired units. Blocking all inbound credits causes the circular wait reproduced in section 12.

Strict FIFO belongs to a single admission authority for the declared eligible-claim order. A strict global order spanning cells needs a separately specified sequencer and gap protocol. Refuse it here. For relaxed policies schedule locally using configured shares, age and occupancy. Measure starvation and quiet-tenant delay. Exact rolling rate, nonfungible quotas and hard financial limits require separate contracts. Never infer them from a concurrency proof.

## 8. Catalog cuts, placement and recovery

### 8.1 Catalog authority

Preserve DR-9's one owner per tenant/workflow name, service-wide pointer CAS, never-deleted pinned bytes, retirement of new starts only and exact adapter evidence. Extend DR-11's tenant epoch to a replicated authorization barrier. The control transaction updates the authoritative catalog and epoch together. Every local projection is either closed or enforces that decision for affected operations.

1. Reserve a change ID and expected epoch. Serialize with moves, budget reconfiguration and changes to participants. Stage immutable bytes and manifests everywhere. Validate service ownership, schema compatibility, reachable remote contracts and worker coverage for unfinished runs. Quarantine invalid deployments.
2. Mark affected intake as closing on each participant before waiting for exclusive access. New entrants must observe this fence. Wait for already authorized transactions to commit or abort under the catalog gate. Existing workflows retain their pins and can resume after activation without having to finish first. Include starts, schedules, remote acceptance, routing, grants, replay or operator paths that rely on changed policy. A state-changing authorization check must see the current installed epoch. Allow pinned progress only where authorization is independent. Default to a full tenant pause if the dependency set is unclear.
3. Collect durable closure receipts. Commit the service-wide decision and next epoch by compare-and-set. Install and reopen each participant at that epoch. A pre-decision abort is itself a durable mutually exclusive decision. Reject stale install and reopen commands using the operation ID, phase and monotone local high-water mark.
4. Refresh caches via notification and DR-11's bounded fallback. A cache hit never reopens a closed gate. An unreachable old participant blocks the cut. After the decision, a lagging participant remains closed until recovery. During a directory outage continue only previously installed, independently authorized work.

Check deployment key, version, request and result schema IDs and digests on every new attempt. Keep tenant, pool and policy with the authenticated authority. Pin the selected deployment to the attempt. Drain existing streams under the agreed policy. A worker can retire only with coverage for every remaining reachable job. Pinned programs never fall forward to a new default.

### 8.2 Offline bucket move

[Figure 7 · Seal, copy, decide and enable](figures/bifrost-runtime-r14.html#move)

**Concurrent moves.** Serialize registration of moves and tenant-wide cuts on the tenant control row. Track a separate durable operation per bucket. Reject a second active operation for the same bucket. Release the control transaction after registration. Disjoint moves may then copy and activate independently, including opposite directions between the same cells. Update only the named assignment by expected epoch. Replacing a cached tenant map can erase another controller's seal. A pending tenant-wide change stops new move registration and waits for the registered set to empty before beginning its cut. Keep cell rights outside copied snapshots and serialize any shared resource changes separately.

Movement preserves logical identifiers and pinned bytes. It changes the authority to mutate them.

```mermaid
sequenceDiagram
  participant C as Control PostgreSQL
  participant A as Old home A
  participant B as Dormant home B
  C->>C: Reserve move M at epoch e
  C->>B: Prepare disabled target
  C->>A: Close bucket intake and finish active writes
  A->>A: Exclusive gate, seal and record final marker
  A-->>C: Durable closure proof
  A-->>B: Copy sealed bucket and evidence
  B-->>C: Durable verified manifest
  C->>C: Decide M once, B at e plus 1
  C->>B: Enable exact assignment
  B-->>C: Confirm, publish route and resume
```

- **Prepare.** Persist source, destination, bucket, expected epoch, schema, tenant policy and operation ID. Close intake and new grants for this bucket only. Finish or durably requeue in-flight work, classify ambiguous attempts and wait for enlisted transactions to commit or abort. Keep recovery paths open until sealing. Check every sibling in the bucket. Refuse the move while any domain holds any active, reserved, uncertain or pending-budget charge tied to A. Resolve those charges before sealing. Cell rights stay at A. Give B sufficient free capacity independently. A long-running or uncertain effect can block mobility.
- **Seal.** Take the exclusive placement gate after prior writers finish. Recheck no bound charges, claims or outstanding local writers. Commit a tombstone and final marker. Fenced paths include direct SQL permissions, schedule generators, delayed callbacks, outbox claims, independent recovery gates and background repair. Already sent packets may still arrive and deduplicate. A sealed A rejects every stale operation, including a missing-run start.
- **Copy and verify.** Bind each chunk to the sealed move ID, table, key range and digest. Reject inconsistent duplicates. Verify complete coverage without gaps or overlaps against the source manifest. Copy all domain rows, generation floors, uniqueness evidence, program pins, deployment references, clocks and absolute deadlines, pending inbox/outbox records, cancellation, emission, effect and review evidence. Include compatible business data or refuse movement. Rebuild indexes. Verify schema, row counts and canonical per-table digests, sequence floors, references, queue reachability and control versions. Keep B dormant and stop copy access before activation.
- **Decide.** Require confirmed source seal and destination manifest for this move. CAS exactly one irreversible decision. Enable B only for that committed assignment under its own gate. Redirect stale routes and resume expired obligations. Preserve tombstones and monotone assignment history. A delayed enable after a later move must fail against the newer local phase or seal.
- **Recover.** Before decision a recorded abort disables and invalidates the staged B and permits A to reopen at a fresh epoch. After commit recover B forward. Returning to A requires a new move. Ambiguous control commits are read by move ID. Silence from A cannot substitute for its seal. If the decision or durable history is unavailable, stay closed.

This protocol can pause a bucket for the entire copy. An online variant would need a consistent snapshot plus ordered change capture through the final seal, bounded retained WAL and proof that every stream is applied exactly through that marker. It is outside this proposal's acceptance scope.

## 9. Durability and failure model

Assume non-Byzantine services, authenticated commands, crash and restart, arbitrary message loss, duplication, reordering and delay, network partitions and a trusted operator boundary. Model clock skew explicitly. Leases rely on a qualified database clock and monotone fencing tokens. Budget transfers and writer changes never rely on wall-clock expiry. Preserve absolute deadlines on moves. Gate activation on clock health and refuse tighter real-time guarantees than measured uncertainty permits.

For the proposed HA profile, tolerate loss of one availability zone without loss of acknowledged history. Require synchronous WAL flush in a separate zone for every authority, prohibit asynchronous fallback, fence the old primary before promotion and prove the chosen successor contains all required history. Stop writes when that cannot be shown. Apply this rule to control PostgreSQL too. See [PostgreSQL synchronous replication](https://www.postgresql.org/docs/16/warm-standby.html#SYNCHRONOUS-REPLICATION) and [failover](https://www.postgresql.org/docs/16/warm-standby-failover.html).

A canceled backend waiting for replication can leave locally visible changes that a promotion loses. See the [Patroni replication caveat](https://patroni.readthedocs.io/en/latest/replication_modes.html) and the reproduced history in section 12. A successful local read or SQL result alone cannot release an irreversible effect, a duplicate acknowledgement, a grant, a move proof or a budget credit. Treat interrupted replication waits and uncertain driver outcomes as unconfirmed, even when the local statement succeeded. Require a verified synchronous commit acknowledgement on the valid timeline or a fresh synchronous claim or confirmation write covering the earlier WAL on that timeline. Confirm identity and current authority again. If status cannot be established, retain uncertainty.

**Election and membership.** Use a separately fenced control directory to serialize votes. Persist one vote per voter, configuration and term. A three-member configuration needs a majority. Enter and leave joint membership with majorities of both old and new sets, each time advancing the configuration ticket. Suspend new elections during the change. Reject votes from retired members and stale tickets. Protect the directory itself with independent writer exclusion.

Before authorizing a candidate, exclude the old boot and sessions, prevent restart from retired storage and verify system identity, lineage and replay coverage. Commit the winner by compare-and-set. Retain the exact term, boot, candidate, voters, configuration and positions used for that decision. Later observations cannot rewrite the winning fence. Keep admission closed until the promoted writer has the required synchronous protection. A timeout or a majority alone cannot fence a writable database.

**Recovery authority.** If an independent recovery authority is required, acquire a permit before the batch, stage its receipt in the same transaction and confirm after durability. Hold uncertain permits until reconciled. This permission to write, a tenant capacity unit and a queue slot reserved for recovery have different owners and lifetimes.

| Failure | Safe response | Progress dependency |
| --- | --- | --- |
| Host dies before commit | Roll back, reclaim by lease or durable queue | A qualified scanner and capacity |
| Commit response disappears | Reconcile original key and fingerprint, including the original attempt | Durable history or qualified recovery |
| Worker disappears during an effect | Preserve evidence and quarantine uncertain usage | Provider proof, idempotent recovery or operator review |
| Directory unavailable | Serve installed open authorities only. Block cuts and new assignments | Control recovery |
| Cell or network unavailable | Other homes use only their own rights. Retain pending messages | Eventual delivery and intact target history |
| Restore or divergent timeline | Isolate before accepting traffic. Reconcile against external placement, transfer, message and effect evidence | Restore the missing history or remain quarantined |

Independent point-in-time rewind can resurrect a spent right or forget a remote acceptance. Forbid independent writable restores. If cross-cell evidence cannot be reconstructed, require a coordinated recovery cut and explicit reconciliation with external systems. Losing all durable copies is outside the safety claim.

**Promotion and work recovery.** Reconstruct all affected grants from the protected prefix. Rotate the writer term, invalidate stale attempts and move every unresolved physical execution to uncertain while keeping its charge. The recovery owner must reconcile each provider outcome or enter review before retry or release. A confirmed receipt can resolve a lost response. An absent receipt alone cannot prove an external action did not occur.

[Figure 8 · Visibility, writer exclusion and retry](figures/bifrost-runtime-r14.html#failover)

## 10. Correctness obligations

These are proposed distributed obligations, scoped to this design. They do not allocate new repository-wide U numbers. A safety obligation must hold in every reachable state, including a partition. Progress requires the explicit assumptions below.

| ID | Required property | Enforcement and negative control | Related rules |
| --- | --- | --- | --- |
| D1 | At most one writable cell per bucket, including after restore | Local gate through commit, sealed source before decision. Omit the seal and resume an old writer | U-10, U-13, DR-17 |
| D2 | Every required mutable predicate of an accepted local operation has one home or an explicit protocol | Compiler manifest plus kernel checks. Put a child in another domain or split an absence check | U-10, U-15, DR-6/8 |
| D3 | A committed transition advances the expected revision once and records exactly the required successor set | Guarded writes and affected-row checks. Accept an expired grant or omit the final wake | U-10, U-12, U-16, DR-7/8 |
| D4 | Every escaped action has durably confirmed evidence with matching authority | Commit owner and confirmation fence. Publish before rollback or after an unconfirmed local read | U-11, section 9 |
| D5 | One semantic identity has one accepted fingerprint, target start, terminal decision and applied result at most | Unique evidence and decision lock. Replay after a move or erase a pre-start cancellation | U-13, U-17 |
| D6 | Each issued unit has exactly one logical state. Total charge never exceeds the effective limit | Versioned escrow and holder checks. Replay credit after return, refund on timeout or release a newer holder | U-14, U-15 |
| D7 | Old authorization cannot be used after a committed cut. Existing runs keep their pins | Closure receipts, epoch gate and immutable resolver. Leave a disconnected writer open | U-10, U-13, DR-9/11 |
| D8 | Every accepted nonterminal state has sufficient durable evidence and a discoverable next action, including operator review | Closed successor table and recovery index. Remove the only intent or outbox | U-12, U-19, DR-5 |
| D9 | Routing, elapsed transport time and host replacement cannot change a replayed plan or create new time authority | Ordered facts, canonical bytes and locked clock. Read placement or ambient time in the planner | U-16, U-17, DR-2/4 |
| D10 | Each background action belongs to a live lifecycle owner and remains subject to store fences | Track, stop intake, cancel, join and dispose loops. Resume a stale relay after host replacement | U-18, U-19 |

### 10.1 Engineering rules (DR-16, DR-18 and DR-19)

The [repository catalog](../architecture/invariants/README.md) governs U-1 through U-9.

| Rules | Review decision |
| --- | --- |
| U-1, U-2, U-3 | Keep the pure SQL kernel boundary. Ontology stays self-contained and analyzer-only. MCP contracts are unchanged |
| U-4, U-5 | Both SDKs use workflow terms such as dispatch, approval and child. Keep graph terminology in compiler internals. Preserve public diagnostic identities across validation tiers |
| U-6, U-7 | Seal descriptors by default. Reducers return new immutable state, including nested values |
| U-8, U-9 | Accept symbol and CLR identities at the authoring boundary. Use portable keys, versions and digests on the wire. Record removed members in the API baseline and breaking changes in the changelog |

U-10 through U-19 below are proposal rules. Separate identity types and restricted capabilities prevent misuse. Build checks catch recognizable bypasses. Exercise each dynamic condition against a deliberately broken control.

| When a change… | Accountable owner | What the build must prevent | What a live test must establish |
|---|---|---|---|
| U-10 · Changes protected state | Store for that resource | Independent writers and commands missing the expected claim | Replaced or expired owners cannot write |
| U-11 · Stages or publishes work | Transaction owner | Publishing a stage or committing someone else's transaction | Rollback leaves no escaped effect. Lost acknowledgements reconcile. |
| U-12 · Parks durable work | Transition and recovery owner | A position without required evidence or a recovery binding | A fresh host can discover the next action |
| U-13 · Creates or carries identity | Domain that issues the identity | Substituting unrelated identifiers or using history as authority | Identity survives exactly the intended retries and handoffs |
| U-14 · Consumes a bounded resource | Owner of the physical budget | Dispatch outside the admission boundary | Competing producers conserve capacity |
| U-15 · Implements a capability | Provider and contract owner | Missing required members or scenario bindings | Each implementation meets independent expectations |
| U-16 · Makes a time-dependent decision | Planner, host or store responsible for that decision | Unapproved clocks or entropy in deterministic logic | Time is sampled at the correct decision point |
| U-17 · Accepts a replayable request | Request codec and receipt store | Omitting required identity or content evidence | Duplicate, conflict, rollback and gap outcomes are distinct |
| U-18 · Starts background work | Host lifecycle owner | Untracked launches and admission through the draining view | Old references and callbacks cannot affect a replacement |
| U-19 · Introduces an outcome | Domain defining the transition | Missing required data or unhandled cases in closed consumers | Invalid external combinations are rejected consistently |

Use one capability catalog to bind every supported operation to its implementation and conformance cases. Inspect generated and handwritten paths together. The following BFI checks are requirements for the implementation.

| Check | Reject | Required path |
| --- | --- | --- |
| BFI001 | A new raw persistence executor or protected mutation outside its declared owner | Typed conditional store command |
| BFI002 | Commit, rollback, transaction extraction or ownership conversion by an enlisted participant | Stage through the enlisted view and return to its owner |
| BFI003 | Direct dispatch, acknowledgement or publication from a staging path via a restricted sink | Durable intent or receipt-consuming publisher |
| BFI004 | Untyped identity parameters or explicit default identities at protected internal boundaries | Domain identity created by an approved codec |
| BFI005 | Ambient time or entropy in designated deterministic code | Recorded inputs or approved clock for this domain |
| BFI006 | Direct execution or bypass of a bounded writer in a capacity-managed component | Reservation-taking executor or owner-run operation |
| BFI007 | A declared durable position lacking evidence, discovery or recovery binding | Complete the position registration |
| BFI008 | Direct timer or detached launch in a managed component outside its lifecycle owner | Tracked loop or owned scheduler |
| BFI009 | Fallback consumption of a protected closed outcome that would hide an added case | Required visitor or total match |
| BFI010 | Static provider with missing capability implementation, duplicate mapping or missing required test binding | Declare supported capabilities and provide each required member and test adapter |

Test valid consumers and invalid source, wire and storage inputs. Run conformance through the public entry points for both hosts, with real migration schemas and least-privilege roles. Verify refusal paths leave no observable mutation. A new optimized writer inherits the same contract.

Load the internal analyzer through the shared build for all product projects. Keep it out of consumer packages. Fail on a missing analyzer, duplicate diagnostic ID, uncovered successor or a required negative fixture that compiles. Track public surfaces and check generated bindings against installed functions. Never silently weaken a required provider capability.

**Closed outcomes.** Use distinct variants with required data and total consumers. Refuse contradictory status flags, a missing successful result, a delivery acknowledgement without evidence, a budget refusal without a reason or an effect observation without its matching intent. Validate provider capability sets at registration and startup.

**Conformance.** Require seeded histories evaluated against an independent model for local, embedded and managed execution. Compare attempts, state, history, terminal outcome and effect multiplicity. Distinguish raw sends from receiver effects. Include lock-wait expiry, savepoint failure, lost acknowledgement, schedule replacement, cold restart, conflicting replay and a late callback after host replacement. Each case needs a broken control that fails for the expected reason. Exercise a mixed C# and TypeScript invoice in the server test suite. Missing Node, a required database fixture or an empty selection fails the required check. These are implementation acceptance rules, separate from section 12's model results.

**Host lifecycle.** Revoke the running generation before draining. Retain resources through the last waiter, releaser and callback. Repeated stop and disposal converge. Distinguish idle, saturated, disconnected, stalled and draining hosts. Record oldest due work, uncertainty, stale claims, admission refusals, replay conflicts and repairs without identifiers or payloads in metric labels.

### 10.2 Progress

Safety must hold even when communication stops. Durable work remains discoverable during a partition. Progress additionally needs restored authority, sufficient capacity, storage and compatible workers, eventual retransmission, fair service and finite provider or operator resolution. A permanent outage can leave a safe obligation pending. The precise modeled service guarantee is in section 12.

The [fixed-ring proof](../../verification/distributed-workflows/Continuity.lean) selects the first eligible class and resumes after it. In a ring of K classes a continuously eligible member can miss at most K − 1 productive selections. The order survives promotion. This bound requires the same ring and selector. It does not extend automatically to class churn, elapsed time or mixed batches with rejected heads.

The [repeated-partition check](../../verification/distributed-workflows/Continuity.tla) assumes recurring full connectivity and **strong fairness** of intermittently enabled fence, claim, promote and serve actions. Weak fairness permits losing connectivity just before each promotion. The `Weak` and `Unhealed` controls reproduce starvation. The bounded invocation check in section 12 uses different fairness assumptions.

## 11. Execution and batching

### 11.1 Flat combining

[Flat combining](https://people.csail.mit.edu/shanir/publications/Flat%20Combining%20SPAA%2010.pdf) amortizes synchronization by letting one producer drain a local lane. Each host can elect a drainer. PostgreSQL remains the serialization point across hosts.

1. Publish immutable proposals into bounded per-lane queues. Separate enlisted transactions, destinations, incompatible contract versions, isolation requirements and recovery traffic. Partition hot lanes by a stable hash of the contention key. Give each tenant a fair share of drain opportunities. Avoid one tenant-wide combiner.
2. A producer that wins the idle-to-draining transition takes the ready items up to the item, byte, distinct-lock and time limits. Test immediate flush for isolated arrivals and retain pacing for bursts. Allow short coalescing only with measured slack before the oldest deadline or lease expiry. At handoff clear ownership and recheck pending work to prevent a lost wake. Cap consecutive drains so other lanes run.
3. Collapse exact duplicates by logical ID and fingerprint. Report conflicting inputs separately. Carry an ordinal for every caller. Choose at most one transition per run and preserve causal order. Acquire the existing lock phases once in canonical order and recheck authority under the gates. Derive outcomes, receipts, charge releases and successors exclusively from accepted rows. A busy group can retry on a separate queue. An aborted transaction publishes no successful item.
4. Complete each waiter only after confirmed commit. Caller cancellation after submission cannot erase an accepted item. On an unknown outcome reconcile by stable operation ID before retrying. A combiner crash can lose queued memory. Durable input or caller retry must reconstruct the work. Keep lease renewal, reconciliation and transfer credits schedulable even while new grants are frozen.

[Figure 4 · A mixed drain with a locked arm, duplicate and one winner](figures/bifrost-runtime-r14.html#batch)

The drainer must publish ownership release and recheck pending work under the same synchronization as producers. A producer arriving after the drain snapshot must be seen by this drainer or elect the next one. Keep the original pacing policy as the default pending qualification. Fair selection, recovery reservations and durable turns apply wherever promised, independently of the fill heuristic.

### 11.2 Scheduling and recovery

**A fill target controls waiting. It never caps a ready drain.** Let B be the hard batch cap, L the minimum target and p the size of the last confirmed batch. The prototype stops waiting at `min(B, max(L, 2p))`. It also stops on a quiet queue, an absolute fill limit, an old ordinary request or an urgent recovery head, whichever comes first. Sample age from the original due time. A new arrival can reset the quiet timer only. Leave the target outside correctness-critical state. A cold owner can safely start at B.

Use two independent reservations. Reserve admission capacity so that a saturated ordinary publisher cannot prevent recovery from entering the lane. Reserve selection capacity so that admitted recovery work actually runs. Neither introduces new tenant escrow rights. For a snapshot with n ordinary and r recovery requests and a recovery floor F strictly between zero and B, select

```text
ordinary = min(n, B − min(F, r))
recovery = min(r, B − ordinary)
```

Take up to F recovery heads first, then ordinary heads in tenant rotation, then any remaining recovery work that fits. Keep FIFO order inside each class. Hold the admission slots until the batch outcome is known. A recovery-only drain leaves the ordinary cursor unchanged. If k eligible recovery items precede a request, it must receive service by committed drain `floor(k / F) + 1` from the first snapshot that includes it. This bound counts drains that honor the floor with accepted, continuously eligible items and assumes arrivals join at the tail. A locked or stale item returning `Busy` cannot count as successful service. A stuck provider needs a resolution path. Never hold the commit connection during provider I/O.

**One lane version per accepted drain.** Read the durable cursor on startup and takeover. Derive its successor from the last accepted ordinary tenant. Check writer term and expected lane version under lock and record the new turn, version, receipt set and job advances in one transaction. Order competing operations consistently. A rollback changes none of them. The benchmark deliberately accepts only independent new items and aborts an incomplete drain. A lane accepting a subset derives its next turn from that subset and preserves the DR-7 `Busy` retry path. An entirely rejected batch leaves the cursor and version unchanged. Use the order in section 5.2 for every lane writer, including takeover. A producer may never wait for the lane row while holding a gate or item lock. The final-arm fixture measures a separate delivery ordinal.

For an all-or-nothing drain after a fenced promotion, reconcile the exact outstanding IDs, attempts and image before publishing. All matching receipts and the expected advanced version complete the callers. With the old version, no receipts and the same validated input state, rebind claims to the new term and retry. Stop on a mixed result, unknown lineage, conflicting digest or unexpected version. For a lane designed to allow partial success, reconcile every ordinal against its own receipt and original claims, then replan only unresolved items. A version by itself cannot identify a commit. This simple decision assumes one outstanding batch per lane. Persist a decision identity or retain a receipt chain before allowing concurrent lane writers.

### 11.3 Hot path (DR-15)

Retain low-depth bypass, a single atomic depth counter, immediate direct dispatch when admissible, lease rotation, fused finish and start, resident payloads, carrier elision for eligible pools and reusable HTTP/2 sessions. Validate result size, duplicate keys, forbidden NULs, exponent form and schema together. Keep mutable rows compact, avoid indexing frequently changed columns and target a HOT update ratio of at least 0.99. Check batch query plans at small and large widths. Share one next-due timer per pool and coalesce notifications.

Use the ordinary paced lane for independent jobs where the contract permits it. When promising durable rotation or recovery service, require the cursor and both reservations. A short queue may skip the fill wait only. Every path still validates the same claims. A scheduled source with known due times may collect eligible work directly at selection. Arbitrary publishers need admission queues. Never scan beyond the due frontier or infer ownership from an in-memory schedule.

| Boundary | Constraint on the optimized path |
| --- | --- |
| Start and handoff | Fold pointer, retirement and epoch checks into the authorized call. A warm same-pool outcome, including failure, needs one lane exchange without a separate lookup or worker planning call |
| Lock footprint | Keep the hot handoff plan keyed and set-based. Prepare accepted settlements and conditional ledger work before taking the pool lock where the lock protocol allows. Skip the ledger statement for an empty ledger batch. Keep fresh reads after gates even inside one exchange |
| Storage | Preserve the one-small-integer run metadata budget and unchanged checkpoint layout for the reference workload. Keep placement, obligations, rights and scheduling metadata in separate indexed records. Measure their writes and WAL as part of the distributed path |
| Memory and I/O | Keep plan, counters, parsed state and overlay host-local. Do not reparse on handoff or transmit workflow state. Share the lane group depth counter and existing timer for relay and parent wakes. Avoid per-obligation polling |
| Plans | Pin planner settings where needed. Inspect indexed probes at representative small and large batch sizes, including generic plans. Verify parity between generated and installed SQL |

| Operation | Work that can be shared | Boundary to preserve |
| --- | --- | --- |
| Planner reads and dispatch | Group snapshot reads by cell and pinned program. Reuse immutable decoded programs and preallocate proposal buffers | Validate each revision and epoch at commit. A batch never advances a run twice |
| Allocator and escrow | Acquire several free units under ordered locks. Replenish local reserves in chunks with low and high watermarks | One conditional binding per holder. Debit and credit remain separate confirmed transactions. Keep the exact certificate and receipt for every unit and drain the original recipient during a freeze |
| Inbox, outbox and result delivery | Group relays by destination and contract, combine accepted results under the existing parent barrier | Preserve invocation identity, item fingerprints and per-item acknowledgements. A lost response retries the same IDs. The source cannot infer success from a partial transport response |
| Bucket movement | Stream bounded chunks into disabled staging, parallelize disjoint buckets, verify each manifest before deciding | Keep the source sealed, preserve every pin and receipt, exclude wallets and rate-limit copying by WAL and replica lag. Pre-copy while writable needs a separate delta protocol |
| Independent small exchanges | Compare pipelining with larger local transactions when network latency dominates | Maintain explicit sync and error boundaries, as in [PostgreSQL pipeline mode](https://www.postgresql.org/docs/16/libpq-pipeline-mode.html). Pipelining alone cannot provide atomicity across cells |

## 12. Verification

### 12.1 Five guarantees and their scope

The verification target is the observable history of the protocol. Treat the authority, budget and invocation transitions as one system. An accepted history must preserve all five properties at once. A completed safety proof covers the transition relation under its premises. A checked fixture demonstrates correspondence for the observed schedule. Neither certifies an unmodeled runtime.

[Five.lean](../../verification/distributed-workflows/Five.lean) describes the confirmed state of any number of invocation keys, buckets and numbered units. [History.lean](../../verification/distributed-workflows/History.lean) adds provisional transactions, loss, confirmation and publication. Its `composition` theorem preserves the joint invariant and the history of already published results across arbitrary finite sequences. No safety proof requires eventual delivery. [FiveWitness.lean](../../verification/distributed-workflows/FiveWitness.lean) constructs a successful execution from initialization through two-dimensional admission, lost settlement, retry, movement of the origin, activation, application and release.

| Guarantee | Lean result | What fails when the guard is broken |
| --- | --- | --- |
| Exclusive authority and policy (D1, D7) | `exclusive`, `mandate`, `fenced` and `fixed`. Epochs increase on reinstallation. A charged target cannot move. The original request pin survives the cut. | A stale caller inserts a missing key after A → B → A, a delayed enable restores B, or a cut changes the pin. |
| Valid durable decisions (D2, D3, D4, D9) | `legal`, `correct` and `survives` connect [checked planning](../../verification/distributed-workflows/Locality.lean), [guarded payload installation](../../verification/distributed-workflows/Persistence.lean) and permanent receipt evidence. The same instruction and logical facts determine one proposal. | A split auxiliary predicate, premature ACK or omitted final wake violates the durable state. |
| Invocation uniqueness (D5) | `increasing`, `once` and `noDuplicate`. A key binds one immutable request. The target can start once. Cancellation before start skips that milestone. Once chosen, the answer is immutable. Receipt and application separately check the origin visit. | A canceled target revives, a conflicting reply overwrites evidence or an old visit wakes its replacement. |
| Capacity (D6) | `preserve` and `budget` prove simultaneous backing, disjoint holders and a finite bound per dimension. `creditDuringFreeze`, `receiver`, `noReplay` and `staleRelease` preserve the transfer chain. Uncertainty keeps every charge. | Partial grant, refund on loss, credit rewind, blocking an owed credit or freeing a replacement's charge. |
| Recoverability and service (D8, D10) | `recover` gives a durable next action for each open phase. `advances` connects confirmed transitions to the [durable turn order](../../verification/distributed-workflows/Continuity.lean). `completes` uses strict phase progress to prove eventual application or late disposition. | Forgetting the obligation, resetting the turn, accepting an old host or starving the quiet class. |

The inductive proof uses logical records per key. Each endpoint advances in its own transaction. The confirmation relation orders successful actions at their serialization points. D10 is modeled through stale authority and durable service. Joining real host threads is an implementation requirement. A provisional entry is invisible to that relation until revalidated and covered. The model keeps one such outstanding entry per site. [Prefix](../../verification/distributed-workflows/Prefix.lean) independently handles arbitrary log suffixes. A recorded answer remains valid history even when the original ticket can no longer issue writes.

The proof assumes authenticated immutable identities, checked pinned IR and bindings, atomic local commits, complete transfer of the sealed logical image, old-writer exclusion and retention of the confirmed prefix. Provider evidence is required to settle uncertain work. The budget counts issued units in the selected dimension. The progress theorem needs eventual registration and continuous eligibility of stalled work, including sufficient capacity, retransmission, resolution and access to the store. While a key is eligible some class must eventually complete a turn. The proof uses the durable turn order to show which waiting key gets served. This gives no latency bound during an outage. The SQL evidence covers the local schedules in sections 12.3 and 12.4.

[ProofAudit.lean](../../verification/distributed-workflows/ProofAudit.lean) requires 123 named theorem declarations spanning safety, progress, constructive witnesses and replay. The runner checks that every Lean source is enrolled. It compiles them in dependency order and checks transitive axiom dependencies, including private lemmas, allowing only `propext`, `Classical.choice` and `Quot.sound`. An injected false axiom was rejected. The separate Z3 checks cover 12 arithmetic and finite-set queries.

**What connects the models.** [History.check](../../verification/distributed-workflows/History.lean) revalidates the entry against its ticket, original request, phase and funding before installation. The proof starts at decoded instructions and bindings. A logical binding must preserve **domain equality** before mapping to a bucket. Two different domains that hash to the same bucket pass a bucket-only comparison. Reject that case as an ordinary child even if it would fit in one SQL transaction. Neither source-language lowering nor hash injectivity follows from the locality theorem.

[Five](../../verification/distributed-workflows/Five.lean) treats the request book as immutable, models a confirmed installation and a policy cut as abstract steps, and takes the inventory of issued units as input to its budget bound. Deriving that inventory from a numeric limit, collecting closure records, moving bytes, retaining a WAL prefix and excluding a writer are separate obligations. Their focused models and PostgreSQL schedules test those boundaries. The composition theorem does not turn an operator's assertion of exclusion into a physical fence.

### 12.2 Composition and failure controls

[Five.tla](../../verification/distributed-workflows/Five.tla) explores one focal invocation, two resource dimensions, three wallet sites, two target moves, one origin move, a catalog cut, one lost tail, a shrink, regrant and two continuously backlogged ordinary classes. Recovery can run independently. [FinalArm.tla](../../verification/distributed-workflows/FinalArm.tla) computes winners and the cursor by accepted ordinal. The [ordered overlap test](../../verification/distributed-workflows/Overlap.tla) forces the failures into one history. A disabled step before its terminal state fails the run.

TLC 2.19 explored **14,144 distinct states** with 87,585 generated and depth 26. The same graph passed all five temporal branches under the weak fairness assumptions in `Five.Fair`. Those assumptions cover administrative steps, start, staging, confirmation, publication, receipt, application, service and release of the replacement charge. Safety was checked separately without fairness. The 35-step forced history also passed. It exercises loss of an unconfirmed settlement, provider resolution, both endpoint moves including a return to A, an obsolete visit, a debit credited during a freeze, onward transfer, regrant, a delayed credit and an old holder's release.

The runner requires six reachability witnesses. It also requires 18 broken variants to violate the named property. Sixteen fail safety or transition checks and two fail progress. The latter starve the quiet class or block an inbound credit while a freeze waits for all transfers to drain. These are exhaustive results within the bounds above.

The companion models vary the dimensions held small in that graph. The distinct state counts below are per configuration. They cannot be added to obtain a larger joint proof.

| Model | Distinct states | Additional coverage |
| --- | ---: | --- |
| [Unified](../../verification/distributed-workflows/Unified.tla) | 89,560 | Data movement, outstanding transfers, freeze, recovery and reply application |
| [Multi](../../verification/distributed-workflows/Multi.tla) | 6,796 | Three cells and two calls, concurrent copy and transfers |
| [Multi, wider configuration](../../verification/distributed-workflows/verify.py) | 98,376 | Four cells and three calls, including all three charges uncertain during a shrink |
| [Pipeline](../../verification/distributed-workflows/Pipeline.tla) | 576 | Five commands, error propagation and rollback between sync boundaries |
| [Shared](../../verification/distributed-workflows/Shared.tla) | 2,074 | Calls sharing a bucket, competing candidates and combined settlement |
| [Continuity](../../verification/distributed-workflows/Continuity.tla) | 2,784 | Partitions, repeated changes of writer and service of backlogged classes |
| [Adaptive](../../verification/distributed-workflows/Adaptive.tla) | 18,960 | Filling, durable rotation and reserved service |
| [Authority](../../verification/distributed-workflows/Authority.tla) | 48,756 | Membership, decisions and retained fence evidence |

[Adaptive.lean](../../verification/distributed-workflows/Adaptive.lean) proves the fill bounds under advancing ticks, the reservation split, the recovery drain bound and reconstruction of the cursor after promotion. [Compact.lean](../../verification/distributed-workflows/Compact.lean) proves that a summary with distinct guarded receipts and input ordinals refines the serial settlement. It also proves order preservation and the recovery floor for collection of an ordered due prefix when the previous batch has resolved and dedicated capacity is available. This says nothing about how quickly an OS schedules the watcher.

### 12.3 PostgreSQL visibility and confirmation

[The SQL function](../../verification/distributed-workflows/final_arm.sql) commits the cursor with the accepted arm updates. [The probe](../../verification/distributed-workflows/arm_probe.py) holds job 30 in a second backend and submits `[8, 30, 19, 19, 18]` after arms 8 and 18 have settled. Exactly the first occurrence of 19 wins, at ordinal 3.

| Observation on PostgreSQL 16.10 | Last arm present | Wakes | Cursor | ACK released by observer |
| --- | --- | ---: | ---: | --- |
| Before batch and after outer rollback | No | 0 | 2 | No |
| Canceled synchronous wait, local primary | Yes | 1 | 3 | No |
| Disconnected standby, then promoted writer | No | 0 | 2 | No |
| Second retry racing the uncommitted winner | No | 0 | 2 | No |
| Confirmed winner on both copies | Yes | 1 | 3 | No |
| Duplicate retry and cold restart | Yes | 1 | 3 | Yes |

The duplicate labels in figure 4 explain why those inputs lost. The fixture encodes already-settled and repeated items as stale, separate from busy and accepted. The cursor here is **a winning input ordinal** in [FinalArm](../../verification/distributed-workflows/FinalArm.tla). The scheduling cursor in section 11 identifies **the next ordinary class**. For a mixed batch, first compute the ordered winners, then derive the turn from the last accepted ordinary class. Rejected ordinals and recovery-only drains cannot move that turn. The final-arm test alone does not verify tenant fairness.

The old term returned five route refusals. The racing retry returned five busy results. The duplicate returned no new acceptance. A fresh session found the wake without a notification. The observer controls ACK release. The rows, transaction results and replication warning come from PostgreSQL.

[ArmCheck.lean](../../verification/distributed-workflows/ArmCheck.lean) computes the expected states through the kernel transaction function and pairs them with reachable worlds from the composition proof. [ArmJoint.tla](../../verification/distributed-workflows/ArmJoint.tla) checks the eight [captured observations](../../verification/distributed-workflows/arms.json) while stepping the joint model. Both tools reject an early ACK, an old-term write, a second accepted arm, a missing wake and a cursor advanced past the winner.

### 12.4 Other database boundaries

| Exercise | Observed outcome |
| --- | --- |
| [Caller and prefix](../../verification/distributed-workflows/foundation_probe.py) | Seal waited through outer commit and rollback. Stale routes failed. Independent replication interruptions discarded unconfirmed suffixes while retaining earlier receipts covered by a fresh synchronous marker |
| [Payload and membership](../../verification/distributed-workflows/assurance_probe.py) | All 17 modeled successor outcomes replayed. Changed headers and bytes, incomplete descriptors and hidden absence failed. A joint-stage control promotion retained the winning evidence. Old sessions, stale votes and a second winner were excluded |
| [Cross-cell move](../../verification/distributed-workflows/cells_probe.py) | Copied a 64 KiB payload with its pin, cursor and inbox between private primaries. Old and premature writes failed. Promotion preserved both concurrent grants and dropped the tentative reply. Credit during a freeze, retirement, duplicate settlement and reordered replies left one application per origin |
| [Shared bucket](../../verification/distributed-workflows/shared_probe.py) | Two promotion candidates competed. The observer compared the combined and handoff histories, including the surviving receipts, with the models |

The three-cell rerun yielded 29 TLC snapshots and 28 Lean snapshots after combining the placement decision and enablement. A separate [two-promotion test](../../verification/distributed-workflows/continuity_probe.py) restored each confirmed turn, rejected both stale terms and committed each of three slots once.

The local fence uses process exclusion and storage quarantine. The SQL fixtures test actual PostgreSQL behavior, including lock waits, WAL loss and physical promotion. The trusted inputs are the authenticated principal, checked instruction and binding environment, complete copy, correct old-writer exclusion, durable confirmed prefix and provider evidence. Local tests do not establish those properties for an external infrastructure provider. A real implementation must preserve these preconditions and the modeled serialization points.

## 13. Performance

### 13.1 Acceptance criteria (DR-15)

Count on a warm, authorized home with capacity available unless specified. Count a lane call once even when it contains multiple logical transitions. Track cross-domain transport, control changes, confirmation fences and recovery separately. Never remove a required check to meet a count.

| Operation | PostgreSQL round trips |
| --- | --- |
| Pure nodes | 0 |
| Three-step same-pool run | 4 lane calls, no snapshot read, no allocator row |
| Compensable job | 1, or 2 with an external evidence provider |
| Cross-pool step | 1 with room, 1 and a claim without |
| Enter a wait, buffer an early signal | 1 |
| Approval or waiting signal | 2, warm or cold |
| After one lost race | 3 |
| Child or last arm settles | 1, then 2 for the parent |
| Each further buffered signal in a chain | 1 more |

On the embedded reference workload budget at most 0.20 statements and 4,750 WAL bytes per run. Budget 5,400 WAL bytes per managed run. Require constant allocation for 1, 6 and 100 pure nodes, no state parse on handoff, one stream for a three-step run and no increase in idle traffic over the pinned baseline. A transaction on one tenant must not block another's unrelated work. Admission should read the same number of buffers with 10,000 unrelated overdue timer and ready rows as with none.

For comparable timed runs require **at least 97% throughput, at most 110% p99 and at most 110% CPU**. Report no signal when either arm's population coefficient of variation exceeds 1.5% for throughput or 5% for latency or CPU. Compare medians within paired blocks. Full-workflow qualification uses a dedicated T2 host and pinned external controls for released packages, the pre-change tree and the prior executable path alongside the candidate. No compatibility implementation belongs in the candidate.

Keep the 2% per-run comparison with the prior execution path as a matched reference check alongside the absolute statement and WAL limits. Run the control externally. Count every extra call, including any independent confirmation or recovery write. Report it separately **and** in the end-to-end totals.

Alternate matched arms in ABBA order after warmup. Fix admission, connections, traffic, data, replication and durability. Hold in-flight permits through settlement. Report errors, replays, timeouts, missing completions and backlog separately. Include sparse, burst and sustained arrivals, hot and cold pools, both lease paths, retries and a locked item. Separate fill, queue, lock, SQL and confirmation time. Compare pacing, a drainer alone and set-based SQL at several widths before attributing a gain to combining.

### 13.2 What the experiments support

The [benchmark](../../verification/benchmarks/postgres-dispatch/CombinerBench/Sustained.cs) reconstructs revision 13 FIFO pacing for a terminal lane. Its 96 retained timed windows cover 2,227,200 settlements. These are historical measurements on a shared host with PostgreSQL 16.10, synchronous physical replication, .NET 10.0.11 and Npgsql 10.0.4. A fresh smoke run checks the cleaned driver separately. The workload uses 1 KiB precharged jobs, two ordinary producers and a recovery source. Latency includes backpressure from original due time through confirmation. Throughput includes draining the backlog. CPU per settlement covers the client and the active backend separately.

The prototype bounds publication at 128 slots with 16 reserved for recovery. Its selection floor is one eighth of the batch cap. It uses a minimum target of 8, quiet limit of 50 µs, maximum fill wait of 1 ms and age cutoffs of 250 µs for recovery and 1 ms for ordinary work. These are benchmark parameters.

**Independent costs.** Each control in the [isolation matrix](../../verification/distributed-workflows/isolate.csv) removes one policy. No cursor removes the entire persisted wrapper. No reserve removes both admission and selection reservations. No adaptive fill keeps the same cap and uses paced filling. Each entry is a median of four windows.

| Offer/s | Variant | Confirmed/s | Overall p99 ms | Recovery p99 ms | Client µs | Backend µs | Median fill µs |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,200 | All | 1,198 | 280 | 264 | 124.7 | 65.6 | 0.40 |
| | No cursor | 1,198 | 286 | 238 | 122.8 | 64.6 | 0.30 |
| | No reserve | 1,197 | 266 | 272 | 131.1 | 70.8 | 0.40 |
| | No adaptive fill | 1,197 | 314 | 289 | 151.7 | 68.2 | 52.35 |
| 4,000 | All | 2,589 | 4,552 | 325 | 32.4 | 59.7 | 0.40 |
| | No cursor | 2,736 | 3,691 | 377 | 34.4 | 61.9 | 0.35 |
| | No reserve | 2,249 | 6,208 | 6,405 | 14.8 | 65.9 | 0.40 |
| | No adaptive fill | 2,714 | 4,172 | 385 | 33.5 | 61.6 | 0.60 |

- **Reserve recovery.** All four unreserved overload windows had recovery p99 above 5 s. All four full-policy windows were below 2 s. The longest gaps between completed repairs were 9.42 s and 321 ms respectively. Removing the reserve reduced client CPU while backpressuring the recovery publisher. A drain bound starts at the first snapshot including the queued item. It is not an ingress latency bound.
- **Retain cursor persistence.** Without it the overload block ratios for throughput were 0.893 and 1.193. This does not resolve a throughput cost. Removing it also eliminates the very state needed to resume rotation.
- **Keep the early flush tests in the candidate.** They cut median low-load fill wait by about 52 µs. At overload the batches were already nearly full. No reliable throughput advantage follows from these windows. Removing all three features together would not give the sum of these differences.

**Compact settlement.** Reuse the batch buffer after reconciliation, return slots per class and prepare once per connection. [The SQL function](../../verification/benchmarks/postgres-dispatch/CombinerBench/compact.sql) locks in key order, rechecks all attempts, writes every receipt and returns one version. It aborts unless all distinct inputs succeed. Keep ordinal results for mixed outcomes. A version alone cannot reconcile a lost acknowledgement.

At 4,000 offers/s the [independent publisher](../../verification/distributed-workflows/compact.csv) used 19.21 versus 12.82 µs of client CPU per settlement, **49.8% over FIFO**. [Reducing spin](../../verification/distributed-workflows/low-spin.csv) and [rounding timer delays](../../verification/distributed-workflows/timers.csv) still left a 16.7% client penalty in the timer experiment. In the [scheduled experiment](../../verification/distributed-workflows/sweep.csv) an elected drainer instead collected already-known recovery deadlines up to the dedicated reserve. Only an idle watcher needed a timer. The comparison below uses cap 32 and the same timer and spin settings in both arms.

At 4,000 offers/s the scheduled lane needed no recovery timer waits. FIFO needed a median of 94.5 per window. The rate ratio was 1.093 in the first paired block and 0.985 in the second.

| Measure | FIFO | Scheduled compact | Ratio | Max CV | Local screen |
| --- | ---: | ---: | ---: | ---: | --- |
| Confirmed/s | 2,207 | 2,221 | 1.006 | 8.41% | No signal |
| Overall p99 ms | 6,291 | 6,374 | 1.013 | 20.24% | No signal |
| Client µs/item | 6.60 | 6.12 | 0.926 | 2.59% | Inside |
| Backend µs/item | 49.06 | 21.41 | 0.436 | 2.75% | Inside |
| Recovery p99 ms | 525 | 423 | 0.807 | — | Diagnostic |
| Allocated bytes/item | 145 | 43 | 0.295 | — | Diagnostic |

Both arms accumulated backlog. The CPU reduction was measurable. Throughput and tail latency were inconclusive. Keep scheduled collection restricted to an ordered local source. The general publisher has not passed the CPU gate.

**Failover.** In the 32-window compact comparison 16 local promotions interrupted the serving connection. A lost batch required 256 item retries in aggregate. Suppressed publication required 256 item reconciliations without another application. The client retained the outstanding IDs. Rebuilding the synchronous standby dominated the pause. Variation precludes a performance claim for failover.

The results support retaining the recovery reservations and durable turn. They do not establish full-workflow performance or parity with another engine.

For N cells report efficiency `throughput(N) / (N × throughput(1))` at equal latency and error objectives. Separate saturation of PostgreSQL, the worker fleet and the configured tenant cap. Adding cells cannot overcome an unchanged binding cap. Use a representative workload to check whether adding cells improves the limiting resource while preserving isolation and correctness.

## 14. Prior art and decision limits

[Temporal's History Service](https://github.com/temporalio/temporal/blob/main/docs/architecture/history-service.md) provides a precedent for ownership fencing and persistent work associated with workflow state. [Restate's engine design](https://restate.dev/blog/building-a-modern-durable-execution-engine-from-first-principles) illustrates partition-local execution and durable messaging. [DBOS sharding](https://docs.dbos.dev/typescript/tutorials/sharding) illustrates explicit shard selection, same-shard children and shard-scoped limits. Bifrost's proposed distinction is to preserve existing scope identities and offer a hard tenant-wide divisible budget across independent PostgreSQL writers. Each guarantee requires its own evidence.

If typical workloads require cross-domain atomic predicates, frequent globally ordered operations or constant coordinated changes, revisit the domain model or evaluate a database with qualified distributed transactions. Adding a broker alone cannot make two independent database commits atomic. No benchmark or proof here establishes performance parity with another engine.

## 15. Decision crosswalk

The comparison uses revision 13 at `f93a27b2`, the surviving distributed design sections, the earlier cell diagrams and the [executable verification corpus](../../verification/distributed-workflows/README.md). This table records decisions that affect behavior. The standalone distributed draft was removed during consolidation. The comparison covers the retained protocols and evidence. Historical release dates, stack order and temporary exceptions are excluded.

| Decision | Revision 14 disposition | Where to check |
| --- | --- | --- |
| DR-1, DR-14 · executable format and state ownership | **Changed.** One format 5 service, explicit domain rules and a coordinator-owned expression language. No format 4, worker continuation or delegate path | 4.1–4.2 |
| DR-2, DR-3, DR-6 · portable semantics | Retain exact bytes, closed expression positions, checked arithmetic and serializer parity. Extend with target projections and reply reducers | 4.2–4.4 |
| DR-4, DR-5 · planning and failure | Retain one flat evaluator, recorded facts, deterministic failure evidence and operator resolution | 4.5, 5.5 |
| DR-7, DR-8, DR-17 · kernel | Retain one existing run per logical transition, atomic waits, post-lock lease checks and complete successor writes. Add domain gates and remote messages | 5–6 |
| DR-9, DR-11 · activation and routing | Retain immutable pins and exact job routing. Replace a single-database pointer change with a tenant-wide closure and activation barrier | 2.3, 4.6, 8.1 |
| DR-10 · storage | Both hosts use one format 5 schema and the same guarded kernel functions | 5.1 |
| DR-12, DR-13 · managed host and SDK | Retain full coordinator semantics and separate SDK. Reject incompatible worker responses at the protocol boundary. Revision 13 would discard a supplied continuation while keeping the outcome. Preserve uncertain effect evidence on rejection | 2.3, 4.3, 9 |
| DR-15 · performance | Retain count and timed gates. Restrict scalar summaries to all-new independent drains and scheduled collection to ordered local deadlines | 11, 13 |
| DR-16, DR-18, DR-19 · engineering rules | Retain typed ownership, build diagnostics and distinguishing tests. Repository-wide adoption beyond workflows is outside this proposal | 10, 12 |
| D1–D10 · distributed execution | One writable home, conserved rights, explicit request and reply, immutable control decisions, confirmed history and conditional service. Distinguish joint proofs from focused checks | 3, 6–12 |
