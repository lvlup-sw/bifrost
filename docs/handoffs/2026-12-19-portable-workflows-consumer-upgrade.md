# Portable workflows and the engineering convention: consumer-upgrade notice

**Date:** 2026-12-19
**Status:** Shipped in 4.2.0-rc.1. Requires `LevelUp.Bifrost.Contracts` 0.32.0.
**For:** basileus, exarchos, valkyrie and dynatoi.

Version 4.2.0 adds portable workflows. A portable workflow is a format 4 program that the server and the embedded host plan with the same planner. A C# catalog or a TypeScript program can author it, and a worker in any language can run its jobs.

## Do this first, on 4.1.0

Finish or cancel every workflow run that lives in the Marten document tables of 4.1.0. Those runs do not continue on 4.2.0. The product has no production deployment of them yet, so this is a stated break and not a migration. Runs in the kernel tables of 4.1.0 do continue: the server adopts each waiting run at its first 4.2.0 start. A run that it cannot adopt goes to `ReviewRequired` with a reason.

Then follow the four cutover steps of the [runbook](../operations/service-release.md#cut-over-from-410-to-420): stop the 4.1.0 hosts, take a backup, run the migration, start the 4.2.0 hosts.

## What breaks

| Change | What to do |
|---|---|
| Runs in Marten documents do not continue | Finish or cancel them on 4.1.0. |
| One database cannot serve 4.1.0 and 4.2.0 hosts | Stop all 4.1.0 hosts before the migration. Released function names that changed are dropped, so a forgotten host fails at once. |
| A server outside Development needs an allowlist and a transport rule | Fill `AllowedHandlerAddresses`. Use mutual TLS or `SingleTenant`. See the [server guide](../src/content/docs/guide/server.md#start-the-server-outside-development). |
| Publication routes fail closed | Set `ProgramAuthorizationPolicy`. Without it, publish, activate and retire return 403. |
| `BF120` has one meaning | It reports a direct call of a `[DurableBody]` method only. Read `BF127`, `BF128` and `BF129` for the cases that it used to report. `BF121` keeps its batch meaning. |
| A start with a changed operation key on an existing scope returns 409 | It used to return 201 with the other run. Send the same key for the same content. |
| Kernel history is derived from committed rows | `WorkflowStarted` is sequence 1. Sequence numbers of runs in flight change at the upgrade. |
| The kernel runs with no opt-in when a host has an `ITransactionObserver` or `AddWorkflowHistory()` | You no longer need `UseWorkflowKernel = true` on such hosts. |
| A kernel write on a recovery-enrolled host whose data source has no fence throws `RecoveryGateException` | Give the data source the fence of the recovery session. |
| A delayed retry is due at the database time of the park plus the delay. The start time of a kernel run comes from the database clock | Do not compare these times with the clock of the host. |

No public member of 4.2.0 is removed. The members that PR 4 removed are internal: the kernel history writers (`AppendKernelHistoryInTxAsync`, `RecordKernelWaitHistoryAsync`, `RecordKernelTerminalEmittedAsync`, `HasKernelHistoryEntriesAsync`, `ReadKernelHistoryEntriesAsync`, `KernelWaitHost.RecordHistory`) and the gates `ExplicitUseWorkflowKernel` and `ExplicitKernelEnabled`.

## What is new

- `POST /bifrost/v1/programs:publish`, `programs:activate`, `programs:retire`, `approvals/{id}/decisions`, `workflows:migrate`, `workflows:abandon` and `adapters:publish`.
- `BifrostServerOptions.AddPool` serves more pools. Job contracts route each step to a deployment that states the pinned contract.
- The TypeScript SDK `@lvlup-sw/bifrost` has a client and a worker. See its README.
- Seven alert rules in [portable-alerts.json](../operations/portable-alerts.json).
- Six benchmark arms for portable workflows in `verification/benchmarks/postgres-dispatch/`.
