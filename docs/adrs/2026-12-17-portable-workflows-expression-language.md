# Publish workflow decisions as data, with a closed expression language

**Decision record for portable workflows in v4.2.0.** Date: 2026-12-17. Status: proposed, with the design it belongs to. [Design](../designs/2026-12-17-portable-workflows-dotnet-runtime.md) (DR-1, DR-3, DR-12, DR-13, DR-14) · [Plan](../plans/2026-12-17-portable-workflows-dotnet-runtime.md) (task 1.2) · [#395](https://github.com/lvlup-sw/bifrost/issues/395)

## Decision

A workflow in format 4 carries its pure decisions as data. A guard, a state update, a delay, a dispatch request and the other function positions of DR-3 are closed expressions in the program. The .NET runtime evaluates them. The author's process is not needed after publication.

Three rules follow.

1. **A closed language, defined by position.** Each function position has named inputs and one result type. Each expression has a constant `kind`, and grouped operators carry a closed `op`. The type checker rejects a document that is wrong at a position, with a stable id and a path.
2. **Worker-supplied continuations stay for catalogs that are not portable.** A portable run gets no continuation from a worker. The server keeps the result and discards the continuation. A legacy catalog keeps its generated delegates, its `steps:execute` continuation and its `bindings:evaluate` callback.
3. **The TypeScript SDK is in scope.** This opens phase 4 of #395. The SDK ships as `@lvlup-sw/bifrost` and builds format 4 documents with the domain words of the C# catalog.

## Why

A workflow that waits for days must still decide its next step when its author's process is gone. A decision that lives only in a C# delegate or in a worker callback is lost with that process. A decision that is data in the program can be checked at publication, pinned by digest, and run by any replica.

The older records rejected a user-facing expression language for two reasons: it added language surface, and the continuation seams (`B1` and `B2`) already kept user logic in C# or TypeScript. Both reasons are weaker now. A closed table of positions adds no open-ended surface, because each position lists its inputs and its result. The continuation seams still need a live worker on every transition, which is the problem this release removes.

## Why the action predicate language is not reused

The action calculus has a predicate fragment (`ActionGuaranteeV1`). Format 4 does not reuse it, for these reasons.

- It reads ontology properties of a subject. A workflow position reads JSON paths of state, payload or a result.
- It proves a guarantee about an action. A workflow position computes a value, such as a state, a duration or a request.
- [`kernel-v1.md`](../architecture/kernel-v1.md) ties `completion` to that predicate fragment on purpose, so that two languages do not drift. That rule is unchanged. The expression language does not appear in a `completion` slot, and `completion` does not take an expression.

## What this record replaces

Each passage below is replaced in the way that the last column states. Each passage links here.

| Id | Passage | Replaced how |
| --- | --- | --- |
| R-1 | [State-ownership design](../designs/2026-12-09-bifrost-state-ownership.md), non-goal "No user-facing wire expression language (`B3` full)" | Reversed for portable catalogs. Rule 1 |
| R-2 | [State-ownership design](../designs/2026-12-09-bifrost-state-ownership.md), decision row `B3-lite`, "Keep a user-authored expression DSL (`B3` full) out of scope" | Reversed for portable catalogs. The pointer hints stay for legacy catalogs |
| R-3 | [Server-mode record](2026-12-09-u1-server-mode-and-continuation-fusion.md), section 2 on speculative continuations (`B1`) and batched binding callbacks (`B2`) | Limited to catalogs that are not portable. Rule 2 |
| R-4 | [Server-mode record](2026-12-09-u1-server-mode-and-continuation-fusion.md), section 2 on compiler-emitted pointers (`B3-lite`), "without introducing a user-authored wire expression language" | Reversed for portable catalogs, as R-2 |
| R-5 | [Server-mode record](2026-12-09-u1-server-mode-and-continuation-fusion.md), the claim that the server executes runtime graphs "through `DurableCoordinator`" | Corrected. See the next section |
| R-6 | [`kernel-v1.md`](../architecture/kernel-v1.md), "Add slots. Do not add a parallel vocabulary." | Kept for the kernel slots. A note says that format 4 expressions are not a second predicate vocabulary, as the section above states |

## The correction to R-5

The server-mode record says that `Bifrost.Server` drives runtime-registered graphs through `DurableCoordinator`. That is not what the server does. Only the server uses the continuation lane, and it stages successors after its own commit. It has no planner, one pool, and no fork, join, child, compensation or emission. Design DR-4 and DR-12 replace this with one shared planner in `src/Bifrost` and a server that plans portable runs in process, through `Bifrost.Durable`.

## What stays the same

- `WorkflowDefinitionV1` does not change. Nothing derives it from `ServiceDefinition`.
- The legacy format family (formats 1 and 2) keeps its bytes, its digests and its delegates.
- U-1 to U-9 hold. The vocabulary rule (U-4) applies to the TypeScript builder. New words go into [`eng/api/workflow-vocabulary.yml`](../../eng/api/workflow-vocabulary.yml).
- Multiplication, division, aggregates and iteration are not in the language. Each has its own diagnostic (DR-3).

## Consequences

- The contract freezes only when each position has a valid fixture and a wrong-type fixture (DR-3).
- A worker for a portable catalog returns outcomes. It does not return state or a continuation.
- A change to a guard is a new program digest. It needs no new worker build (DR-11).
