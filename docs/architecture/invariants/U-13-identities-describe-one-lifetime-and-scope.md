# U-13: Identities describe one lifetime and one scope

Each identifier has one scope and one lifetime. A historical reference is not an active command. Identifiers of different kinds are different types, so swapping them does not compile, and `default`, empty and malformed values are rejected at ingress and on storage reads.

Source: Part I of [the design](../../designs/2026-12-17-portable-workflows-dotnet-runtime.md). Rule family: BFI004.

## Owner

The domain that issues the identity: it owns the constructor, the primitive extraction and the rules for what changes on retry, handoff and rerun.

## Three answers

- **Construction** — Reuse `WorkflowRunIdentity`, `DispatchAddress`, `ScheduleScope`, `AgentSessionIdentity` and `VersionedKey` where they carry the right semantics. Add internal value types for substitutable identifiers at protected boundaries, with no implicit conversion. A history result exposes no stop, renewal or write operation.
- **Compilation** — Reject swapped identifier types, implicit conversions and operator commands that take a history result. BFI004 reports an untyped identity parameter or an explicit default identity at a protected internal boundary and names the domain identity to create.
- **Conformance** — Trace a retry, a handoff and a rerun. Check which identifiers changed, which stayed stable and that the original history is still addressable.

## Enforcement scope

- **v4.2.0 (the workflow path)** — BFI004 is active for the workflow path. The workflow and replay suites check identity across retry, carrier handoff and rerun.
- **Second stack (v4.3.0)** — Provider receipts and keys, agent session beyond the lease, ontology targets and worker generations.

The workflow path is the planner and evaluator in `Bifrost`, the workflow kernel of `Bifrost.Durable` with both hosts, `Bifrost.Server` and the TypeScript SDK. Every other boundary that references Npgsql is a recorded exception in [`eng/conventions/exceptions.json`](../../../eng/conventions/exceptions.json) that expires at 4.3.0.

## Acceptance questions

- Does the change pass a step ID where a carrier ID is required, or the reverse, and would that compile?
- Does a new identifier have one scope and one lifetime, and is the table of what it preserves and when it changes updated?
- Does a historical lookup return a type that can start, stop or renew anything?
- Is a rerun identity minted before the response and kept through the claim?
- Are `default`, empty and malformed values rejected at ingress and on storage reads?

## Repo-grounded checks

- `src/Bifrost.Durable/Workflow/Execution/DirectStepExecutionService.cs`: carrier identity against dispatch identity
- No mechanical check before BFI004 is active; the replay and workflow suites are the evidence
- [`deterministic-checks.md`](deterministic-checks.md): the registration checks 10.1 to 10.5 apply to this entry

## Severity guide

- **HIGH:** An operator command accepts a history result, or two identifier kinds convert implicitly.
- **MEDIUM:** A boundary accepts `default` or an empty identifier.
- **LOW:** A primitive identifier remains on an internal protected boundary with a single caller.
