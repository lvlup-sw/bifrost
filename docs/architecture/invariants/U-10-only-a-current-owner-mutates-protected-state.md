# U-10: Only a current owner can mutate protected state

A write to protected state (a lease, a claim, a generation, a revision, a turn token) goes through one store operation that locks the row, checks the expected claim and samples storage time once. A caller supplies a claim, never an expiry, a skip-fence flag or a bare identifier. A stale claim writes nothing: no journal entry, counter, cursor, memo, attempt or wake.

Source: Part I of [the design](../../designs/2026-12-17-portable-workflows-dotnet-runtime.md). Rule family: BFI001.

## Owner

The store that holds the protected resource: the allocator for intents and carriers, the workflow kernel for runs, the session store for agent turns, the server step store for memos and effects.

## Three answers

- **Construction** — Expose conditional commands such as `TryRotateAsync(expected, duration, cancellationToken)` and `TryParkAsync(expected, delay, cancellationToken)`. The mutation and the live ownership check stay inside the store. Remove caller-chosen expiry, skip-fence flags, bare-ID overloads and public mutation helpers from internal paths.
- **Compilation** — Reject a missing or mismatched claim type and any independent writer outside the designated owner. BFI001 reports a raw persistence executor or a protected mutation outside its owner and names the typed conditional command to call.
- **Conformance** — Block a valid request on a row lock until the lease expires or the owner is replaced, then verify the stale result and that the protected row and its evidence did not change. The present SQL must fail this control when it writes after expiry.

## Enforcement scope

- **v4.2.0 (the workflow path)** — The lease suite covers the direct carrier, the kernel run, the agent session lease and the server memo. BFI001 is active for the workflow path: the kernel stores in `Bifrost.Durable` and `Bifrost.Server`. The agent session store is a recorded exception to BFI001 until 4.3.0; the lease cases of task 0.3 are its compensating check.
- **Second stack (v4.3.0)** — Scheduled settlement, recovery and worker ownership, ontology grants and the other providers. BFI001 becomes active for the boundaries listed in `eng/conventions/exceptions.json`.

The workflow path is the planner and evaluator in `Bifrost`, the workflow kernel of `Bifrost.Durable` with both hosts, `Bifrost.Server` and the TypeScript SDK. Every other boundary that references Npgsql is a recorded exception in [`eng/conventions/exceptions.json`](../../../eng/conventions/exceptions.json) that expires at 4.3.0.

## Acceptance questions

- Does the diff add a writer for a lease, claim, generation or revision outside the store that owns the resource?
- Does a write accept an expiry, a `now` or a skip-fence flag from its caller?
- Does the SQL lock the row first and sample `clock_timestamp()` once afterwards, with an expiry equal to the sample treated as stale?
- Does a stale result leave the protected row and its evidence unchanged, and return its own stale outcome (`StaleLease` for a memo) instead of a retry, a timeout or an authorization error?
- Is there a lock-wait control: one session holds the row lock, the write starts while the lease is live, and the test releases after database time passes the expiry?

## Repo-grounded checks

- `src/Bifrost.Durable/Workflow/Execution/DirectStepExecutionService.cs`: carrier rotate and park
- `src/Bifrost.Agents.AgentFramework.Npgsql/PostgresDurableAgentSessionStore.cs`: session commit and renew (recorded exception)
- `src/Bifrost.Server/Storage/ServerStepStore.cs`: memo writes under a carrier lease or a kernel lease, and the effect permit and effect observation under a carrier lease
- [`deterministic-checks.md`](deterministic-checks.md): the registration checks 10.1 to 10.5 apply to this entry

## Severity guide

- **HIGH:** A write accepts an expired or replaced claim, or a new writer bypasses the owner.
- **MEDIUM:** A stale result is mapped to a retry, a timeout or an authorization error, or the claim carries a caller-chosen expiry.
- **LOW:** A bare-ID overload remains on an internal path with no caller.
