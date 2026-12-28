# U-12: Every durable nonterminal state has a recovery path

Every durable position (queued, executing, sleeping, awaiting a signal or approval, awaiting a child or effect, paused, registration interrupted) is committed with the evidence that a fresh host needs to find the next action. A position without that evidence, or without a binding for persistence, discovery and recovery, does not build.

Source: Part I of [the design](../../designs/2026-12-17-portable-workflows-dotnet-runtime.md). Rule family: BFI007.

## Owner

The transition and recovery owner: the kernel transition that writes the position, and the recovery sweep that discovers it.

## Three answers

- **Construction** — Require each durable position to carry its next action or a repair obligation for the same revision. One declaration lists each position with its evidence, its discovery and its recovery action.
- **Compilation** — Reject a position missing required evidence or a binding. BFI007 reports a declared durable position that lacks evidence, discovery or a recovery binding and names the registration to complete.
- **Conformance** — Stop the host at each registration boundary. Start a fresh host with empty queues and verify that the current obligation survives and that a stale callback cannot consume it.

## Enforcement scope

- **v4.2.0 (the workflow path)** — BFI007 is active for the workflow path. The recovery suite covers the server, the embedded host, the supervisor and managed recovery. The lifecycle cases for kernel lanes and sweepers apply.
- **Second stack (v4.3.0)** — Durable positions outside the workflow path: agent turns, ontology obligations, provider deliveries and worker launches.

The workflow path is the planner and evaluator in `Bifrost`, the workflow kernel of `Bifrost.Durable` with both hosts, `Bifrost.Server` and the TypeScript SDK. Every other boundary that references Npgsql is a recorded exception in [`eng/conventions/exceptions.json`](../../../eng/conventions/exceptions.json) that expires at 4.3.0.

## Acceptance questions

- Which durable position does the change add, and which evidence is committed with it?
- Which sweep or startup scan discovers it with empty local queues, and is that scan bounded and scoped by service schema and tenant?
- Can an old generation or revision acknowledge a new obligation?
- Does a failed evaluation clear evidence?
- Does a restart test stop the host after each durable boundary and start a fresh one?

## Repo-grounded checks

- No mechanical check before BFI007 is active; the recovery suite is the evidence
- `src/Bifrost.Durable/Workflow/Kernel/EmbeddedWorkflowKernelStore.WaitInputs.cs`: a kernel wait position that parks with a wake token
- [`deterministic-checks.md`](deterministic-checks.md): the registration checks 10.1 to 10.5 apply to this entry

## Severity guide

- **HIGH:** A parked position has no discovery path, so a restart loses it.
- **MEDIUM:** A stale callback can consume a replacement obligation, or a failed evaluation clears its evidence.
- **LOW:** A sweep is unbounded or crosses tenants.
