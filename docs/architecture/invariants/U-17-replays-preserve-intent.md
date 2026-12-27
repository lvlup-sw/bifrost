# U-17: Replays preserve intent

A request that can be replayed declares one deduplication policy: identity-only or content-checked. A content-checked request carries one immutable object that binds scope, key, version, normalized payload and fingerprint. An exact replay returns the original decision, a changed payload under the same identity is a conflict, and an ambiguous commit is reconciled and never replaced with a new key.

Source: Part I of [the design](../../designs/2026-12-17-portable-workflows-dotnet-runtime.md). Rule family: BFI001 and BFI004.

## Owner

The request codec and the receipt store that persists the decision with its effects.

## Three answers

- **Construction** — Keep identity-only and content-checked requests on distinct APIs. The codec produces the fingerprint and binds it to the original request. Version the digest algorithm and normalization rules per protocol.
- **Compilation** — Reject a content-checked operation that lacks a fingerprint and any attempt to substitute an identity-only request. The type system carries this; BFI004 covers untyped identity parameters on the boundary.
- **Conformance** — Submit identical and conflicting requests concurrently. Verify one committed effect, the original replay result and a conflict for changed content. Deliver an ordered successor early and check that the checkpoint stays put.

## Enforcement scope

- **v4.2.0 (the workflow path)** — The replay suite covers starts, signals, approvals and HTTP. The terminal relay of the delivery suite applies.
- **Second stack (v4.3.0)** — Events, commands and effects, and the receipt keys of the delivery providers.

The workflow path is the planner and evaluator in `Bifrost`, the workflow kernel of `Bifrost.Durable` with both hosts, `Bifrost.Server` and the TypeScript SDK. Every other boundary that references Npgsql is a recorded exception in [`eng/conventions/exceptions.json`](../../../eng/conventions/exceptions.json) that expires at 4.3.0.

## Acceptance questions

- Is the deduplication policy declared as identity-only or content-checked, and are the two on different APIs?
- Does a changed payload under the same identity conflict without mutating anything, including for concurrent insert losers?
- Does a connection lost during commit lead to a receipt lookup, never a new key?
- Does an ordered successor that arrives early leave the checkpoint at the last contiguous position?
- Are object order, whitespace, numbers, nulls, omitted fields, schema changes and tenant separation tested against the digest?

## Repo-grounded checks

- `src/Bifrost.Durable/Workflow/Execution/CanonicalJsonDigest.cs`: digest equality that the contract must match
- `src/Bifrost.Durable.RabbitMQ/DeliveryReceiver.cs`: checkpoint, receipt and business write in one transaction (second stack)
- [`deterministic-checks.md`](deterministic-checks.md): the registration checks 10.1 to 10.5 apply to this entry

## Severity guide

- **HIGH:** A replay with changed content succeeds silently, or a rollback is retried under a new key.
- **MEDIUM:** A digest is reused where its equality does not match the contract.
- **LOW:** A receipt is purged while the work is still deliverable.
