---
title: "Configure durable execution"
---

## Before the first start

1. Choose [embedded execution](/bifrost/guide/workflow-consumption/#choose-the-host) or [HTTP/2 handlers](/bifrost/guide/server/). Keep storage credentials on the trusted side.
2. For an embedded host, configure `UsePostgres` and supply the activated deployment, routes, reader pins and pool limits. Register prior activations that still own runs.
3. Run `MigrateBifrostWorkflowStorageAsync` with provisioning credentials before listeners start to apply all `LevelUp.Bifrost.Schema` stores (and Wolverine tables when `LevelUp.Bifrost.Durable.Wolverine` is installed).
4. Enable [history](../workflow-history/) before admission if operators need a full timeline. Verify that a fresh process can reconnect to a waiting run.

## Choose the workflow store

`AddAllRoles` runs all Workflow IR constructs on the shared PostgreSQL kernel: direct and cross-pool dispatches, zero-delay and timed retries, sleeps, signals, approvals, child workflows, forks and joins, compensation unwinds, derived history, caller-owned `NpgsqlTransaction` starts under `SAVEPOINT`s, and terminal emissions. Standalone job results and visit records live in `VisitAndResultStore`.

Apply the `workflow` and `allocator` migrations before starting `4.2.0` hosts. Finish or cancel legacy `4.1.0` document-store runs before cutover; kernel runs from `4.1.0` continue after migration.

Compare completed runs, tail latency and WAL bytes on your own route mix. Verify recovery with pending work before widening deployment. See the [kernel service](https://github.com/lvlup-sw/bifrost/blob/main/src/Bifrost.Durable/Workflow/Kernel/EmbeddedWorkflowKernelService.cs) and [PostgreSQL recovery procedure](https://github.com/lvlup-sw/bifrost/blob/main/docs/operations/postgresql-recovery.md).

## Budget PostgreSQL connections

When Bifrost owns the connection string, `AddAllRoles` raises the driver’s pool ceiling to match `MaxOwned` up to 128. Bifrost.Server allows up to 128 work slots plus 32 connections for internal operations. Neither lowers the driver default. Set `Maximum Pool Size` to keep an explicit budget across replicas. Caller-owned data sources keep their configuration.

For manual supervision, call `services.AddBifrostWorkflowSupervisor()` on the dispatcher. Use `await dispatcher.TryClaimNextAsync(pool, ct)` to claim one eligible job with its pinned input. A full or empty pool returns `null`. Pass the claim to `AttemptSupervisor.AdvanceAsync`. For automatic polling, supply a `SupervisorPollingPolicy` at registration and let the dispatcher claim jobs.

Supervisor limits and polling remain application choices. The benchmark uses 128 slots and a 10 ms polling interval. Process-wide JIT, CPU affinity and PostgreSQL settings remain under host control.
