# U-11: Only committed changes may escape

A notification, delivery, acknowledgement or other effect that leaves a transaction exists only after the commit that owns it. An enlisted participant stages work and never commits, rolls back or extracts the transaction. A lost commit acknowledgement is reconciled by the original identity, never by minting a replacement.

Source: Part I of [the design](../../designs/2026-12-17-portable-workflows-dotnet-runtime.md). Rule family: BFI002 and BFI003.

## Owner

The transaction owner: the code that opened the transaction, or the caller that enlisted the participant. Only the owner issues the commit receipt that a publisher accepts.

## Three answers

- **Construction** — Give owned and enlisted transactions distinct stage types. Only the commit owner can issue the `CommitReceipt` that `ICommittedPublisher` accepts. Result arrays and counters stay private until commit. Only `Applied` carries a receipt.
- **Compilation** — Reject publishing a stage, committing through an enlisted view and fabricating a receipt. These are C# type errors first. BFI002 and BFI003 cover indirect bypasses in the second stack.
- **Conformance** — Interrupt each write and lose a commit acknowledgement. Verify that rollback leaves no raw delivery and that reconciliation applies a committed operation once.

## Enforcement scope

- **v4.2.0 (the workflow path)** — The transaction suite covers owned, enlisted and batched transactions. BFI002 and BFI003 are not active; the C# type restrictions and the suite carry the invariant for the workflow path.
- **Second stack (v4.3.0)** — EF Core, Wolverine and ontology transactions. BFI002 and BFI003 become active.

The workflow path is the planner and evaluator in `Bifrost`, the workflow kernel of `Bifrost.Durable` with both hosts, `Bifrost.Server` and the TypeScript SDK. Every other boundary that references Npgsql is a recorded exception in [`eng/conventions/exceptions.json`](../../../eng/conventions/exceptions.json) that expires at 4.3.0.

## Acceptance questions

- Does any code path publish, dispatch or acknowledge before the owning commit returns a receipt?
- Does an enlisted view expose commit, rollback or the native transaction?
- Is a transition staged with its history, successor, attempt records, outbox and recovery obligations in one unit?
- After an unknown commit outcome, does the code look up the original identity before it reissues a command?
- Is there a test that fails after each write and around the commit, and checks that no raw delivery escaped on rollback?

## Repo-grounded checks

- `src/Bifrost.Durable/Workflow/Transactions/WorkflowTransactionContext.cs`: stage and commit ownership
- `src/Bifrost.Durable/Workflow/Transactions/WorkflowTransactions.CallerOwned.cs`: caller-owned commit hint
- `src/Bifrost.Ontology.Npgsql/PostgresScopedOntologyActionDispatcher.cs`: scoped action binding (second stack)
- [`deterministic-checks.md`](deterministic-checks.md): the registration checks 10.1 to 10.5 apply to this entry

## Severity guide

- **HIGH:** An effect escapes before the commit, or a participant commits a transaction it does not own.
- **MEDIUM:** A lost acknowledgement is retried under a new key.
- **LOW:** A staging type is public although only one owner uses it.
