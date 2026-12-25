# U-14: Admission conserves resources

Each physical budget has one admission owner. Execution takes a reservation or runs inside that owner. Reserved and active units stay disjoint, nonnegative and within the effective limit. Each accepted reservation is transferred to active use, durably queued or released exactly once, including on cancellation and late callbacks.

Source: Part I of [the design](../../designs/2026-12-17-portable-workflows-dotnet-runtime.md). Rule family: BFI006.

## Owner

The owner of the physical budget: the allocator and kernel pools for durable work, the local pool for in-process work, the budget guard for spending.

## Three answers

- **Construction** — Require a reservation at execution, or keep the executor private to the admission owner. Release, transfer and settle through an owner-controlled state transition so a copied reference cannot release twice.
- **Compilation** — Reject dispatch without a required reservation and direct calls that bypass the owner. BFI006 reports direct execution or a bypass of a bounded writer in a capacity-managed component.
- **Conformance** — Make two producers compete for one slot. Cancel, transfer and release under controlled ordering. Check that no slot leaks and none is spent twice.

## Enforcement scope

- **v4.2.0 (the workflow path)** — The admission suite covers the PostgreSQL allocator and the kernel pools. BFI006 is not active.
- **Second stack (v4.3.0)** — Local pool admission, producers, budgets and ledgers. BFI006 becomes active.

The workflow path is the planner and evaluator in `Bifrost`, the workflow kernel of `Bifrost.Durable` with both hosts, `Bifrost.Server` and the TypeScript SDK. Every other boundary that references Npgsql is a recorded exception in [`eng/conventions/exceptions.json`](../../../eng/conventions/exceptions.json) that expires at 4.3.0.

## Acceptance questions

- Which owner admits this work, and does every route (start, queue, retry, wake, compensation, continuation, rerun, reclaim, cross-pool transfer) acquire or inherit a reservation?
- Can a transfer charge twice?
- Does the pending-start census count allocator rows and unscheduled starts once, after the pool lock is taken?
- Does a worker that holds the only permit have a nonblocking acquisition?
- Is an estimate ever used as spending authority?

## Repo-grounded checks

- `src/Bifrost.Durable.EntityFrameworkCore/ProducerAdmission.cs`: producer admission (second stack)
- `tests/Bifrost.Concurrency.Tests/GeneratedQueueInvariantTests.cs`: queue conservation precedent
- [`deterministic-checks.md`](deterministic-checks.md): the registration checks 10.1 to 10.5 apply to this entry

## Severity guide

- **HIGH:** Work runs without a reservation, or a slot is spent twice or leaked.
- **MEDIUM:** A limit decrease discards accepted work.
- **LOW:** A blocking acquisition API is reachable from a worker that holds the only permit.
