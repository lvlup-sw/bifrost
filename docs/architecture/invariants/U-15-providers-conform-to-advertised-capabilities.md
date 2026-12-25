# U-15: Providers conform to the capabilities they advertise

A provider declares the capabilities it supports as narrow interfaces with required members and named behavioral contracts. A required operation has no silent fallback. An unsupported combination is rejected at registration or startup. The test oracle is independent of the engines it checks.

Source: Part I of [the design](../../designs/2026-12-17-portable-workflows-dotnet-runtime.md). Rule family: BFI010.

## Owner

The provider and the contract owner: the provider implements each capability it declares, and the contract owner names the scenarios that prove it.

## Three answers

- **Construction** — Express optional capabilities as narrow interfaces with required members. Publish the supported capability set. A local scheduler need not survive a host crash, and an advisory wake provider cannot claim durable delivery.
- **Compilation** — Reject a static registration with a missing member or a missing scenario binding. BFI010 reports a provider with a missing capability implementation, a duplicate mapping or a missing required test binding.
- **Conformance** — Run each declared capability against independent expected results. Verify that a provider that always returns success fails the relevant negative case. Compare terminal status, reduced state, history and effects against a small expected model, not one engine against another.

## Enforcement scope

- **v4.2.0 (the workflow path)** — The workflow suite compares the local, embedded kernel and server hosts with an independent expected model. BFI010 is not active.
- **Second stack (v4.3.0)** — Delivery, schedule, wake, worker-isolation and session providers get a capability catalog and BFI010.

The workflow path is the planner and evaluator in `Bifrost`, the workflow kernel of `Bifrost.Durable` with both hosts, `Bifrost.Server` and the TypeScript SDK. Every other boundary that references Npgsql is a recorded exception in [`eng/conventions/exceptions.json`](../../../eng/conventions/exceptions.json) that expires at 4.3.0.

## Acceptance questions

- Which capabilities does the provider advertise, and is each backed by a required member?
- Does any required operation fall back silently?
- Does startup reject an unsupported combination before work is accepted?
- Does a provider that always succeeds fail a negative case?
- Does the oracle compare two engines with each other, so that agreement could hide a shared violation?

## Repo-grounded checks

- `src/Bifrost.WorkerRunner.Testing/WorkerIsolationConformance.cs`: shared capability contract and its defective backends
- `src/Bifrost.Testing/ControlledDelivery.cs`: controlled delivery for provider cases
- [`deterministic-checks.md`](deterministic-checks.md): the registration checks 10.1 to 10.5 apply to this entry

## Severity guide

- **HIGH:** A provider advertises a capability it does not implement, or a required operation falls back silently.
- **MEDIUM:** A conformance case has no negative control.
- **LOW:** A supported combination is documented but not rejected at startup when unsupported.
