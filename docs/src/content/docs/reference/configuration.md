---
title: "Configure durable execution"
---

## Before the first start

1. Choose [embedded execution](/bifrost/guide/workflow-consumption/#choose-the-host) or [HTTP/2 handlers](/bifrost/guide/server/). Keep storage credentials on the trusted side.
2. For an embedded host, configure `UsePostgres` and supply the activated deployment, routes, reader pins and pool limits. Register prior activations that still own runs.
3. Run `MigrateBifrostWorkflowStorageAsync` with provisioning credentials before listeners start. The allocator CLI alone cannot create the Marten and Wolverine stores.
4. Enable [history](../workflow-history/) before admission if operators need a full timeline. Verify that a fresh process can reconnect to a waiting run.

## Decide whether to opt into the shared kernel

`DurableWorkflowOptions.UseWorkflowKernel` defaults to `false`. Enabling it lets eligible embedded runs use compact PostgreSQL rows. The coordinator checks the activated graph and routes. Keep the standard coordinator available for other runs.

Start with consecutive dispatches in one pool and allocation class and a silent end. The eligibility check can follow loop edges. Signal waits, approvals, emitting ends, compensation, multi-attempt dispatches and supervised routes exclude the graph. The invoice tutorial therefore exercises a different path from the qualification workload.

Compare completed runs, tail latency and WAL bytes on your own route mix. Verify recovery with pending work before widening deployment. See the [kernel checks](https://github.com/lvlup-sw/bifrost/blob/main/src/Bifrost.Durable/Workflow/EmbeddedWorkflowKernelService.cs) and [PostgreSQL recovery procedure](https://github.com/lvlup-sw/bifrost/blob/main/docs/operations/postgresql-recovery.md).
