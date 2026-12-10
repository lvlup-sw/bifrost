# Retained activations on workers, version-free reads and the run census: consumer-upgrade notice

**Date:** 2026-12-10
**Status:** Prepared for the next release candidate. Requires `LevelUp.Bifrost.Contracts` 0.25.0.
**Source:** gaps H6, O1 and N6 of the 4.1.0-rc.7 consumer report; design [2026-12-10-retained-activation-workers](../designs/2026-12-10-retained-activation-workers.md).

A worker can now serve the jobs of a retained activation, so an old graph can finish its runs after a deployment. Tenant counts and work search accept retained and version-free jobs. A run census shows which activations still have unfinished runs. The guide [Change a deployed workflow](../src/content/docs/guide/change-a-workflow.md) shows the full procedure. No stored data changes, and no graph digest changes.

## Replace each call

| Before | After |
|---|---|
| One worker host for each graph that still has runs | `AddBifrostDurableWorker(current...).Retain(previous.Worker, previousActivation, previousActivation.Workers)`. One `Bind` serves every activation with the same job key and schemas. |
| `IRemoteTenantCounts.ReadAsync` returned null for a job of a retained graph | Same call. It now counts a job that any served activation declares. |
| One tenant-counts read for each job in a pool | `IRemotePoolTenantCounts.ReadAsync(principal, service, physicalPool)`, registered with `AddBifrostDurablePoolTenantCounts<TAccess>()`, or `BifrostClient.ReadPoolTenantCountsAsync`. |
| One search for each job version | Set `AllVersions = true` on `WorkflowWorkSearchQuery`, `WorkflowPoolWorkSearchQuery`, `JobScopeSearchV1` or `JobPoolSearchV1`. |
| A hand-written query on run documents before a drain | `IWorkflowRunCensus.ReadAsync`, registered with `AddBifrostWorkflowRunCensus<TAccess>()`, or `BifrostClient.ReadRunCensusAsync`. |

## Behavior to check

- `Retain` refuses an activation of another service, an activation whose graph digest differs from the role manifest, and a duplicate activation. A retained job with no handler fails the build, and the error names the activation. A request for an activation that the worker does not serve fails and runs nothing.
- A version-spanning search asks your search access policy once for each version that it finds, and leaves out the versions the policy refuses. Over HTTP the host also leaves out versions that it does not declare. A page can then be shorter than the limit and still have a cursor. Local hosts refuse `AllVersions` with `ArgumentException`.
- A request without `allVersions` keeps its exact bytes and its cursor. The 0.23.0 schemas do not allow `allVersions`, and an older server does not apply it. Update the server and any schema validation before a client sends it.
- The pool counts route is `GET /bifrost/v1/jobs/tenant-counts/{service}/{physicalPool}`. The census route is `GET /bifrost/v1/workflows/run-census/{service}`, with optional `tenant` and `activation` query values. Each is mapped only when its service is registered, and each answers 403 when the access policy refuses.
- The census counts a run until it records a terminal outcome, including a run that sleeps, waits or rolls back. An entry with standing `NotServed` has runs that no role on the reading host can resume. A census with more than 1000 entries fails; narrow it by tenant or activation.
- Contracts 0.25.0 adds `PoolTenantCountsV1`, `WorkflowActivationStandingV1`, `WorkflowRunCensusEntryV1` and `WorkflowRunCensusV1`, and the optional `allVersions` on `JobScopeSearchV1` and `JobPoolSearchV1`. The wire changes are additive. The generated `JobScopeSearchV1` and `JobPoolSearchV1` records gain a last constructor parameter. A constructor call that leaves out the optional arguments still compiles. A positional deconstruction does not: it now has one more output, so add a final discard (`_`) or read the properties instead. A binary built against 0.23.0 that calls their constructors or `Deconstruct` fails with `MissingMethodException`. Rebuild it against 0.25.0.
