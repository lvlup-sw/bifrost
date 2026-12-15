---
title: "Migrate a generated saga"
---

The former `StepPlan<TState>` and the current `WorkflowPlan<TState>` use different execution models. The current generator emits a service graph and typed handles. The runtime owns progress.

| Previous responsibility | Current declaration |
| --- | --- |
| Pure state transformation | A step with a deterministic state projection |
| External call in a step | A job and a dispatch with explicit recovery semantics |
| Human decision | An approval with a required grant and rejected route |
| Generated phase lookup | A saved run ID and a snapshot, plus optional history |
| Generated command handler | A scoped client operation using the catalog handle |

Inventory existing payloads and [legacy phase storage](/bifrost/reference/phase-persistence/) before retiring readers. Keep the old host available to drain old runs unless you have verified a data migration. Reusing a name alone cannot convert stored saga documents.

[Declare the replacement](/bifrost/guide/workflow-routes/) and compare the observable decisions with recorded cases from the old application.
