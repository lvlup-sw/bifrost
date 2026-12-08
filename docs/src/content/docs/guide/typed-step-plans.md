---
title: Typed step plans (retired)
description: Typed step plans and generated Wolverine sagas have been removed. Declare workflows as service catalogs instead.
---

Typed step plans (`StepPlan<TState>` on a `[Workflow]` class) and the Wolverine sagas the generator emitted from them have been removed. Bifrost no longer generates sagas.

Declare the workflow as a `[Service]` catalog instead:

- Each step that ran an `IWorkflowStep<TState>` becomes a `Step<TState>` node whose `Run` returns the next state, or a `Dispatch` node that sends a job to a worker.
- A `StepReview` becomes an `Approval` node with a typed `Review`.
- Branches, forks, joins and loops become `Branch`, `Fork`, `Join` and `Loop<TState>` nodes connected in `Define`.

The generator compiles the catalog into a service graph that runs on `LocalWorkflowRunner` or, durably, on `DurableCoordinator`. Follow [workflow routes](../workflow-routes/) for a complete example, and keep the workflow's key, version and state schema when you migrate persisted runs.
