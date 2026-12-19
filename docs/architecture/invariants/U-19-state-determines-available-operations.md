# U-19: State determines available operations

An outcome carries exactly the data its valid operations need. A finite set of outcomes is a closed type with a required `Match` or visitor, so adding a case breaks every consumer at compile time. Contradictory external values are rejected at the adapter and never enter the normalized model.

Source: Part I of [the design](../../designs/2026-12-17-portable-workflows-dotnet-runtime.md). Rule family: BFI009.

## Owner

The domain that defines the transition and its legal outcomes.

## Three answers

- **Construction** — Use enums for simple finite states. Use sealed implementations with restricted constructors and a required visitor or `Match` for cases that carry different data. Keep invalid default values out of the normalized model.
- **Compilation** — Reject missing case data and incomplete consumers when an outcome is added. BFI009 reports a fallback consumption of a protected closed outcome that would hide an added case.
- **Conformance** — Feed contradictory wire values through each adapter and verify rejection. Exercise every legal case and assert its expected transition.

## Enforcement scope

- **v4.2.0 (the workflow path)** — BFI009 is active for the workflow path. The 15 results of the kernel protocol and the decision failures of the planner are closed types with a required match.
- **Second stack (v4.3.0)** — Budget, delivery, effect and admission outcomes outside the workflow path.

The workflow path is the planner and evaluator in `Bifrost`, the workflow kernel of `Bifrost.Durable` with both hosts, `Bifrost.Server` and the TypeScript SDK. Every other boundary that references Npgsql is a recorded exception in [`eng/conventions/exceptions.json`](../../../eng/conventions/exceptions.json) that expires at 4.3.0.

## Acceptance questions

- Is the new outcome a case of a closed type, and does each case carry only the data its operations need?
- Does a consumer use a catch-all `switch` or `default` over a protected outcome?
- Can an external DTO express a contradictory combination (success with a final-failure flag, an acknowledgement without evidence)?
- Does adding a case change a required visitor signature so every consumer fails to compile?
- Is an unknown commit treated as a safe new request anywhere?

## Repo-grounded checks

- `src/Bifrost/Execution/Continuation/ContinuationPlanner.cs`: continuation outcomes
- No mechanical check before BFI009 is active; the closed types are the evidence
- [`deterministic-checks.md`](deterministic-checks.md): the registration checks 10.1 to 10.5 apply to this entry

## Severity guide

- **HIGH:** A catch-all consumer hides a newly added case of a protected outcome.
- **MEDIUM:** An adapter accepts a contradictory wire value.
- **LOW:** An outcome carries optional data that only one case uses.
