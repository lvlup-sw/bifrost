# Schedules that start workflows: consumer-upgrade notice

**Date:** 2026-12-09
**Status:** Prepared for the next release candidate. Requires `LevelUp.Bifrost.Contracts` 0.23.0.
**Source:** register gaps S1, S6 and S7 of the 4.1.0-rc.5 consumer host; design [2026-12-09-schedule-workflow-targets](../designs/2026-12-09-schedule-workflow-targets.md).

A catalog schedule can now start a workflow, local hosts no longer write schedule bindings by hand, and operators can page a schedule's occurrences. Graphs whose schedules all target jobs keep their digests, and no stored data changes.

## Replace each call

| Before | After |
|---|---|
| `new Schedule<Order>("nightly", 1) { Job = Export, ... }` | `new Schedule<Order>("nightly", 1) { Target = Export, ... }`. `InstallRelativeSchedule` is the same. |
| `IScheduledJob<TRequest>` | `IScheduleTarget<TRequest>`. |
| A job that only starts a workflow, scheduled in its place | `Target = new WorkflowTarget<NightlyExport, ExportState>()`, with an `Input` projection that returns the workflow's initial state. |
| `UseLocalExecution(options => options.Schedules = new LocalScheduleBindings([...]))` | Remove it. The generated `{Catalog}ScheduleBindings` is used when the host passes none. Keep a hand-written set only to override it. |
| `new LocalScheduleDelivery(journal, dispatcher, bindings, clock)` | Same call; it takes an optional `LocalWorkflowRunner` last. |
| `history.ReadHistoryAsync(scope, status, after, limit, cancellationToken)` | Same call reads oldest first. Pass `WorkflowOccurrenceHistoryOrder.NewestFirst` before the token for the operator's order. |

## Behavior to check

- A scheduled workflow run starts under the principal `schedule:{key}` in the schedule's tenant, with no start facts, in the run scope `schedule-{key}-{occurrenceId}`. `IDurableWorkflowStartPolicy` is not called. A binding that reads a start fact gets an empty object, so take deadlines and similar values from the state or the activation clock.
- On PostgreSQL the run is staged in the transaction that settles the occurrence. The occurrence's work id is the run's first invocation (or the start's delivery id when the run issues no job), and a redelivery replays the same run. A full pool defers or rejects the occurrence as it does for a job.
- The PostgreSQL schedule delivery host must also be a durable coordinator host when any schedule targets a workflow; otherwise it fails at start. A host with an independent recovery session settles workflow occurrences for review with reason `RecoveryProtected`, because a caller-owned start cannot run under that session.
- Locally an occurrence is `Delivered` once its run starts, and the run continues in the background. Register a `LocalWorkflowRunner`; a catalog with a workflow schedule and no runner fails when the delivery service is resolved.
- `BF112` reports a workflow schedule whose workflow is not included or whose input projection does not return the workflow's state schema.
- The schedule operator route's new `occurrences` action pages newest first, at most 100 per page, with an optional `status` filter. Its `nextCursor` is opaque and only valid with the same filter.
- `ScheduleOperatorActionV1` gains the enum member `occurrences`. A client that switches over the action exhaustively, or validates receipts against the 0.22.0 schema, must accept it before an operator uses the new action.
