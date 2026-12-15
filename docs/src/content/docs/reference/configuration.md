---
title: "Configure durable execution"
---

## Before the first start

1. Choose [embedded execution](/bifrost/guide/workflow-consumption/#choose-the-host) or [HTTP/2 handlers](/bifrost/guide/server/). Keep storage credentials on the trusted side.
2. For an embedded host, configure `UsePostgres` and supply the activated deployment, routes, reader pins and pool limits. Register prior activations that still own runs.
3. Run `MigrateBifrostWorkflowStorageAsync` with provisioning credentials before listeners start. The allocator CLI alone cannot create the Marten and Wolverine stores.
4. Enable [history](../workflow-history/) before admission if operators need a full timeline. Verify that a fresh process can reconnect to a waiting run.

## Choose the workflow store

`AddAllRoles` enables the shared PostgreSQL kernel for eligible new runs. The typed client reopens both kernel and document runs. Existing document runs finish in Marten. Lower-level role registrations still require an explicit `UseWorkflowKernel = true`.

During a rolling upgrade, set `configure: options => options.UseWorkflowKernel = false` on `AddAllRoles` until all participating hosts can recover kernel leases. Apply the workflow store migration before enabling the kernel. Drain open kernel runs before removing the last kernel worker. Hosts with history recording, a transaction observer or a recovery session use the document path. New starts inside caller-owned transactions also use documents.

Start with consecutive dispatches in one pool and allocation class and a silent end. The eligibility check can follow loop edges. Signal waits, approvals, emitting ends, compensation, multi-attempt dispatches and supervised routes exclude the graph. The invoice tutorial therefore exercises a different path from the benchmark workload.

Compare completed runs, tail latency and WAL bytes on your own route mix. Verify recovery with pending work before widening deployment. See the [kernel checks](https://github.com/lvlup-sw/bifrost/blob/main/src/Bifrost.Durable/Workflow/EmbeddedWorkflowKernelService.cs) and [PostgreSQL recovery procedure](https://github.com/lvlup-sw/bifrost/blob/main/docs/operations/postgresql-recovery.md).

## Budget PostgreSQL connections

When Bifrost owns the connection string, `AddAllRoles` raises the driver’s pool ceiling to match `MaxOwned` up to 128. Bifrost.Server allows up to 128 work slots plus 32 connections for internal operations. Neither lowers the driver default. Set `Maximum Pool Size` to keep an explicit budget across replicas. Caller-owned data sources keep their configuration.

Supervisor limits and polling remain application choices. The benchmark uses 128 slots and a 10 ms polling interval. Process-wide JIT, CPU affinity and PostgreSQL settings remain under host control.
