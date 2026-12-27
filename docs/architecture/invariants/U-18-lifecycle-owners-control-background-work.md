# U-18: Lifecycle owners control background work

Background work starts and stops under a lifecycle owner. Only the running view admits work. On stop, the owner revokes the running generation, stops new admissions, starts a bounded drain and signals tracked tasks. An old reference or callback cannot act on a replacement generation or touch a disposed resource.

Source: Part I of [the design](../../designs/2026-12-17-portable-workflows-dotnet-runtime.md). Rule family: BFI008.

## Owner

The host lifecycle owner: the component that tracks launched tasks and revokes the current generation on stop.

## Three answers

- **Construction** — Give admission only to the running view. Let the lifecycle owner track tasks. Retain the primitives that a task uses until its last callback, waiter and releaser finish. Repeated stop and disposal converge.
- **Compilation** — Reject admission through a draining view and direct launches outside the lifecycle owner. BFI008 reports a direct timer or detached launch in a managed component.
- **Conformance** — Pause a callback, drain the host and start a replacement. Release the callback and verify that it cannot act on the new generation or touch disposed resources.

## Enforcement scope

- **v4.2.0 (the workflow path)** — The lifecycle suite covers kernel lanes, sweepers, wake listeners and step sessions. BFI008 is not active.
- **Second stack (v4.3.0)** — Local pools, schedule loops, subscriptions, session renewal, worker launchers and probes. BFI008 becomes active.

The workflow path is the planner and evaluator in `Bifrost`, the workflow kernel of `Bifrost.Durable` with both hosts, `Bifrost.Server` and the TypeScript SDK. Every other boundary that references Npgsql is a recorded exception in [`eng/conventions/exceptions.json`](../../../eng/conventions/exceptions.json) that expires at 4.3.0.

## Acceptance questions

- Who launches this background work, and does the lifecycle owner track it?
- Can a draining or stopped view still admit work?
- Can a callback that was paused across a restart act on the replacement generation?
- Is repeated stop and disposal idempotent, and are owned scopes disposed asynchronously?
- Does health distinguish idle, saturated, stalled, draining and faulted from a coherent snapshot?

## Repo-grounded checks

- `src/Bifrost.Durable/Workflow/Hosting/DurableHostResources.cs`: host-owned resources
- `tests/Bifrost.Architecture.Tests/SupervisorLauncherGuardTests.cs`: launcher guard precedent
- [`deterministic-checks.md`](deterministic-checks.md): the registration checks 10.1 to 10.5 apply to this entry

## Severity guide

- **HIGH:** A callback from an old generation mutates the replacement, or work launches outside the owner.
- **MEDIUM:** Disposal of a task primitive can happen while a callback still uses it.
- **LOW:** Health collapses a stalled worker and an idle one into one state.
