# U-16: Each time decision has one source

Each time decision uses its designated clock: the storage clock for leases and live eligibility, an explicit calendar instant for schedules, a recorded instant for workflow replay, an injected `TimeProvider` for local timeouts, and the host clock for telemetry only. Deterministic code reads no ambient clock and no ambient entropy.

Source: Part I of [the design](../../designs/2026-12-17-portable-workflows-dotnet-runtime.md). Rule family: BFI005.

## Owner

The planner, host or store that makes the decision. Live ownership commands accept no caller-supplied instant.

## Three answers

- **Construction** — Give each decision its designated clock type. Live ownership APIs take no `now`. Calendar code receives a calendar instant, a time zone and a policy.
- **Compilation** — Reject the wrong time type, ambient clock reads and entropy in deterministic planners. BFI005 reports `DateTime.UtcNow`, `Guid.NewGuid`, `Random` and similar sources in designated deterministic code.
- **Conformance** — Advance controlled time to the exact deadline while a wake is ready. Verify that expiry wins and that replay uses the recorded instant.

## Enforcement scope

- **v4.2.0 (the workflow path)** — BFI005 is active for the planner, the evaluator and the canonical codec. The lease and replay suites sample time at the correct decision point.
- **Second stack (v4.3.0)** — Schedule providers, local timeouts, health and lifecycle deadlines outside the workflow path.

The workflow path is the planner and evaluator in `Bifrost`, the workflow kernel of `Bifrost.Durable` with both hosts, `Bifrost.Server` and the TypeScript SDK. Every other boundary that references Npgsql is a recorded exception in [`eng/conventions/exceptions.json`](../../../eng/conventions/exceptions.json) that expires at 4.3.0.

## Acceptance questions

- Which clock makes this decision, and is it the one in the time table?
- Does a live ownership API accept a caller-supplied instant?
- Does deterministic code read an ambient clock, a random GUID or other entropy?
- Is expiry equal to the sample treated as stale, with the replacement expiry derived from the same sample?
- Does a winning wake task get treated as proof that the deadline is still live?

## Repo-grounded checks

- `src/Bifrost/Services/Scheduling/ScheduleOccurrenceCalculator.cs`: explicit calendar instant
- `src/Bifrost.Durable/Workflow/Scheduling/PostgresWorkflowScheduleJournal.Delivery.cs`: calendar instant against lease time
- `src/Bifrost/Execution/Continuation/ContinuationPlanner.cs`: deterministic planner
- [`deterministic-checks.md`](deterministic-checks.md): the registration checks 10.1 to 10.5 apply to this entry

## Severity guide

- **HIGH:** A lease or admission decision uses a caller-supplied or host clock, or the planner reads an ambient clock or entropy.
- **MEDIUM:** A local timeout uses wall-clock time instead of a monotonic source.
- **LOW:** Telemetry time is used to decide a mutation.
