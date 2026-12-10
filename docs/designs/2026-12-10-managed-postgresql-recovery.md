# Managed PostgreSQL recovery profile

- **Date:** 2026-12-10
- **Status:** Proposed. Tracks [#503](https://github.com/lvlup-sw/bifrost/issues/503), part of lvlup-sw/.github#347.
- **Source:** issue #503 (Problem, Proposal, Done when), and the "Hosting" section of `docs/designs/2026-12-09-autonomous-pr-delivery.md` in lvlup-sw/.github PR 345.

## Design & Rationale

### Problem Statement

The protected recovery mode (`AddBifrostRecoveryRuntime`, `bifrost-recovery`, `docs/operations/postgresql-recovery.md`) assumes that the operator runs PostgreSQL: a WAL archive, a named synchronous standby, three nodes in known failure domains, an independent control cluster and an external controller that fences the former writer. A managed provider (Amazon RDS and Aurora, Azure Flexible Server, Cloud SQL, Neon, Supabase, PlanetScale) runs the archive, the replicas and the failover itself and gives none of these controls. Today a user on a managed provider runs with no recovery mode at all.

The managed profile keeps the guarantees that a managed provider can support with ordinary database privileges, and it states which guarantees it does not give. It follows Temporal, DBOS, Wolverine and Marten: trust the durability of the database, make every external effect idempotent, and fence work by an epoch.

### Chosen Approach

A second recovery profile, `AddBifrostManagedRecovery`, beside the protected one. `ManagedRecoveryRuntimeGate` implements the existing `IRecoveryRuntimeGate` seam, so `RecoveryRuntimeSession`, permits, workload receipts and the worker runner's epoch check keep their shape. The epoch lives in one row of the workload database. Every host of an installation follows that row. A failover or a point-in-time restore is detected from the database and from an independent high-water mark, and the epoch moves forward before new work starts. After a restore, each external send is observed at its destination before it goes out.

Constraints: U-1 (durable execution stays in `Bifrost.Durable` on PostgreSQL, Marten and Wolverine; no new runtime dependency), U-7 (immutable records), U-9 (public surface tracked in the PublicAPI baselines, no `[Obsolete]` shims).

### DR-1: Provider guarantees are configuration, checked at preflight

`ManagedRecoveryOptions` states what the provider promises: synchronous commit acknowledgment (`Synchronous`, `Asynchronous` or `Unknown`), automatic failover (yes or no), the point-in-time recovery window, and `RequireLosslessFailover`.

**Acceptance criteria:**
- The preflight records the stated values and the observed server identity on the epoch row.
- A configuration that sets `RequireLosslessFailover` with acknowledgment `Asynchronous` or `Unknown` is refused at startup with a message that names the provider setting.
- A host whose role cannot read `pg_control_system()` starts, and the preflight records that the system identifier is unavailable.

### DR-2: An in-database writer epoch fences stale work

**Acceptance criteria:**
- `bifrost_allocation.managed_epoch` holds one row per installation: the epoch value, the server identity it was taken on, the stated provider guarantees, when it moved, and the restore mark. An allocator store migration creates it, so it follows the workload schema lifecycle.
- A host joins the current epoch at start. It moves the epoch with compare-and-swap only when it detects a failover or a restore.
- Each workload mutation permit locks the epoch row `FOR SHARE` in the mutation's own workload transaction, and the transaction fails when the row holds a different epoch. Each external effect send and each worker launch carries the epoch and is refused when the row holds a later epoch.
- Two hosts that start against the same installation end with one current epoch. After one host renews the epoch, a send prepared by the other host under the older epoch is refused, and that host then follows the new epoch.
- The runtime needs only the privileges of the workload role. No superuser, replication or `pg_monitor` role is needed.

### DR-3: Failover is detected without superuser

**Acceptance criteria:**
- Each epoch check compares the current server identity with the identity recorded on the epoch row. The identity is `inet_server_addr()` and `inet_server_port()`, the system identifier where readable, and an optional provider endpoint generation that the host supplies.
- A check on a server where `pg_is_in_recovery()` is true refuses the mutation.
- On a changed identity, the host renews the epoch in process (D-3): it stops granting permits, drains the permits in flight, advances the epoch with compare-and-swap, and then grants new permits under the new epoch. The call that found the change is refused. A send under the old epoch is refused. The change is logged and counted.
- `RecoveryRuntimeSession.Epoch` follows the renewed epoch on a managed gate (D-5). On the protected gate it stays the issued epoch.

### DR-4: Sends after a restore are observed first

After a point-in-time restore, the runs between the restore point and the failure are rewound, and the effect journal no longer shows which effects went out in that window. Effect case identities are deterministic, so a rewound effect comes back with its original case identity and idempotency key.

**Acceptance criteria:**
- A restore is detected when the restored database holds an epoch row older than the independent high-water mark, or when the operator records it with `ManagedRecoveryRuntimeGate.RecordRestoreAsync`. Detection advances the epoch past the high-water mark and sets the restore mark on the epoch row.
- While the restore mark is set, each authorized external send (effects and publications) asks the destination for the effect's current state through `IEffectDestinationObserver` before the send is released. `Applied` records the destination receipt on the effect case and does not send. `ProvenNotApplied` releases the send under the original case identity. `Unknown`, or no observer, records `Unknown` on the effect case, which sends it to review, and does not send.
- The restore mark stays until the operator clears it with `ManagedRecoveryRuntimeGate.ClearRestoreAsync` (D-6).
- The high-water mark is written after each committed epoch move. The default store is a file next to the host's data. `IManagedRecoveryHighWater` replaces it, for example with a provider object store shared by all hosts.

### DR-5: The runner ledger follows the same epoch rule

**Acceptance criteria:**
- `TrustedWorkerRunner` accepts a managed session. The runner ledger can be a database on the workload cluster or on a second managed cluster (D-4). On one cluster, a failover moves both stores together under one epoch.
- A launch or stop with a stale managed epoch is refused by the runner.
- The attempt supervisor accepts a managed session without the protected worker artifact registrar, and reads the session epoch each time it builds a launch.

### DR-6: The protected profile is unchanged

**Acceptance criteria:**
- Every existing recovery test passes unchanged.
- A host that registers both profiles fails at startup.

### DR-7: Operations guide for managed PostgreSQL

**Acceptance criteria:**
- `docs/operations/postgresql-recovery.md` has a "Managed PostgreSQL" section: a table of common providers with their acknowledgment and failover behavior, the setup steps, how to record and clear a restore, and the guarantees that the managed profile does not give, such as a witnessed recovery drill, fencing of a former writer that the provider did not demote, and lossless failover on an asynchronous provider.

### Technical Design

`ManagedRecoveryRuntimeGate : IRecoveryRuntimeGate` keeps the current epoch in memory and follows the `bifrost_allocation.managed_epoch` row. `EnterAsync` reads the row, the server identity and `pg_is_in_recovery()` in one statement, then registers the permit in an in-memory in-flight count. The workload transaction stages the permit with `SELECT ... FOR SHARE` on the row at the permit's epoch, which the existing `StageWorkloadReceiptAsync` hook already calls in every protected write path. Renewal takes an exclusive drain: new permits wait, in-flight permits finish or time out, the row moves with compare-and-swap, and the high-water mark is written. A host whose compare-and-swap loses reads the row and follows it when the row's identity is the current server.

The failover test runs two PostgreSQL clusters and routes the workload data source through an in-test TCP proxy. It switches the proxy from one cluster to the other during a run and checks that the stale send is refused, that no effect is sent twice with different results, and that the host continues under the new epoch. The restore test copies the workload database mid-run with `CREATE DATABASE ... TEMPLATE`, resumes the host on the copy, and checks that each send is observed before it goes out.

### Integration Points

- `RecoveryRuntimeSession`, `IRecoveryMutationPermit`, the workload receipt hook and the effect journal are reused.
- `TrustedWorkerRunner.VerifyStorageAsync` learns the managed ledger rule.
- `PostgresQuartzRecoveryFence` stays protected-only and refuses a managed session, as it refuses any non-protected gate today.
- The PR delivery service on PlanetScale is the first user.

### Alternatives considered

- **Running the protected controller against the provider's API.** No provider exposes fencing of the former writer or a named synchronous standby through its API.
- **Taking a new epoch at every host start.** It fences the other replicas of a scaled-out installation each time one restarts.
- **No recovery profile.** It leaves the stale-host and double-send risks open after every provider failover.

## Decomposition

```remit-plan-v1
{
  "version": 1,
  "requirements": ["DR-1", "DR-2", "DR-3", "DR-4", "DR-5", "DR-6", "DR-7"],
  "tasks": [
    {
      "id": "T-01",
      "title": "Managed epoch, preflight and failover renewal",
      "implements": ["DR-1", "DR-2", "DR-3", "DR-6"],
      "blockedBy": [],
      "files": [
        "src/Bifrost.Durable/Workflow/Recovery/ManagedRecoveryOptions.cs",
        "src/Bifrost.Durable/Workflow/Recovery/ManagedRecoveryRuntimeGate.cs",
        "src/Bifrost.Durable/Workflow/Recovery/ManagedRecoveryRuntimeGate.Epoch.cs",
        "src/Bifrost.Durable/Workflow/Recovery/ManagedRecoveryHighWater.cs",
        "src/Bifrost.Durable/Workflow/Recovery/ManagedRecoveryRegistration.cs",
        "src/Bifrost.Durable/Workflow/Recovery/RuntimeRecoveryContracts.cs",
        "src/Bifrost.Durable/Workflow/Recovery/RuntimeRecoveryRegistration.cs",
        "src/Bifrost.Durable/Workflow/Recovery/RuntimeRecoveryPostgres.Persistence.cs",
        "src/Bifrost.Durable/Workflow/WorkflowTransactions.cs",
        "src/Bifrost.Durable/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Schema/Allocator/ManagedEpoch.cs",
        "src/Bifrost.Schema/Allocator/AllocatorContext.cs",
        "src/Bifrost.Schema/Allocator/Migrations/20261204000027_ManagedRecovery.cs",
        "src/Bifrost.Schema/Allocator/Migrations/AllocatorContextModelSnapshot.cs",
        "src/Bifrost.Schema/StoreDefinition.cs",
        "docs/designs/2026-12-10-managed-postgresql-recovery.md"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/ManagedRecoveryEpochTests.cs",
        "tests/Bifrost.Durable.Tests/ManagedRecoveryFailoverTests.cs",
        "tests/Bifrost.Durable.Tests/ManagedRecoveryTests.Fixture.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "A send prepared under an epoch older than the epoch row is refused.",
        "A configuration that requires lossless failover on an asynchronous or unknown provider is refused at startup.",
        "A failover during a run renews the epoch in process, refuses the stale send, and sends no effect twice with different results.",
        "A host that registers both recovery profiles fails at startup."
      ],
      "instructions": "Run two PostgreSQL clusters (BIFROST_PG_TEST_CONN and BIFROST_RECOVERY_CONTROL_TEST_CONN) and route the workload data source through an in-test TCP proxy that switches clusters mid-run.",
      "parallelizable": false
    },
    {
      "id": "T-02",
      "title": "Observe sends after a restore",
      "implements": ["DR-4"],
      "blockedBy": ["T-01"],
      "files": [
        "src/Bifrost.Durable/Workflow/Recovery/ManagedRecoveryRuntimeGate.Restore.cs",
        "src/Bifrost.Durable/Workflow/Recovery/ManagedRecoveryRuntimeGate.cs",
        "src/Bifrost.Durable/Workflow/Recovery/ManagedRecoveryRuntimeGate.Epoch.cs",
        "src/Bifrost.Durable/Workflow/Recovery/ManagedRecoveryHighWater.cs",
        "src/Bifrost.Durable/Workflow/WorkflowTransactions.cs",
        "src/Bifrost.Durable/Workflow/Effects/WorkflowEffectJournal.cs",
        "src/Bifrost.Durable/Workflow/Effects/WorkflowEffectJournal.Publication.cs",
        "src/Bifrost.Durable/Workflow/Effects/WorkflowEffectJournal.Restore.cs",
        "src/Bifrost.Durable/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/PublicAPI/net11.0/PublicAPI.Unshipped.txt"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/ManagedRecoveryRestoreTests.cs",
        "tests/Bifrost.Durable.Tests/ManagedRecoveryTests.Fixture.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "After a restore, each authorized external send is observed at its destination before it goes out.",
        "An Applied observation records the receipt and does not send again.",
        "An effect with no observer, or an Unknown observation, goes to review and is not sent."
      ],
      "instructions": "Copy the workload database mid-run with CREATE DATABASE ... TEMPLATE, resume the host on the copy, and record each observer call and each send.",
      "parallelizable": false
    },
    {
      "id": "T-03",
      "title": "Runner and supervisor under the managed epoch",
      "implements": ["DR-5"],
      "blockedBy": ["T-01"],
      "files": [
        "src/Bifrost.Durable/Workflow/Supervisor/Runner/TrustedWorkerRunner.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/AttemptSupervisor.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/SupervisorStore.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/ManagedRecoveryRunnerTests.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "A launch or stop with a stale managed epoch is refused by the runner.",
        "A runner ledger on the workload cluster passes storage verification under the managed profile."
      ],
      "instructions": "Reuse the runner fixtures in WorkflowCoordinatorTests.Runner.cs.",
      "parallelizable": true
    },
    {
      "id": "T-04",
      "title": "Managed PostgreSQL operations guide",
      "implements": ["DR-7"],
      "blockedBy": ["T-01", "T-02", "T-03"],
      "files": [
        "docs/operations/postgresql-recovery.md",
        "CHANGELOG.md"
      ],
      "testFiles": [],
      "riskTier": "low",
      "boundaryTouching": false,
      "testLayer": "acceptance",
      "acceptance": [
        "The guide lists providers, setup, restore handling and the guarantees the profile does not give."
      ],
      "instructions": "Check each provider row against the provider's current documentation.",
      "parallelizable": false
    }
  ],
  "decisions": [
    {
      "id": "D-1",
      "question": "Restore detection: where does the independent high-water mark live by default?",
      "default": "A file next to the host's data, with IManagedRecoveryHighWater for an object store.",
      "status": "delegated",
      "tier": "delegated",
      "appliesTo": ["DR-4"],
      "round": 1
    },
    {
      "id": "D-2",
      "question": "Failover detection: which provider endpoint generation sources ship in the box?",
      "default": "None. The host supplies an optional delegate.",
      "status": "delegated",
      "tier": "delegated",
      "appliesTo": ["DR-3"],
      "round": 1
    },
    {
      "id": "D-3",
      "question": "Managed failover: restart the host, or renew the epoch in process?",
      "default": "Fail closed and restart.",
      "status": "answered",
      "answer": "Renew the epoch in process: drain the permits in flight, advance the epoch and continue without a restart.",
      "tier": "fork",
      "contrast": {
        "input": {"event": "the server identity changes during a run"},
        "optionA": "Refuse every mutation, then exit so the supervisor restarts the host under a new epoch.",
        "optionB": "Stop granting permits, drain the permits in flight, advance the epoch and continue in the same process.",
        "frame": "A send under the old epoch is refused in both."
      },
      "appliesTo": ["DR-3"],
      "round": 1
    },
    {
      "id": "D-4",
      "question": "Managed profile: may the runner ledger share the workload cluster?",
      "default": "Same cluster allowed.",
      "status": "answered",
      "answer": "Same cluster allowed: the ledger can be a second database on the workload cluster, and a second cluster stays an option.",
      "tier": "fork",
      "contrast": {
        "input": {"ledger": "a database on the workload cluster"},
        "optionA": "Startup accepts the ledger.",
        "optionB": "Startup refuses the ledger and requires a second cluster.",
        "frame": "A ledger on a second cluster is accepted in both."
      },
      "appliesTo": ["DR-5"],
      "round": 1
    },
    {
      "id": "D-5",
      "question": "After a managed failover renews the epoch, does work issued under the old epoch still count?",
      "default": "The session epoch follows the renewed epoch, and old-epoch launches, stops and callbacks are refused.",
      "status": "answered",
      "answer": "Option B: the session epoch follows the renewal. Launches, stops and callbacks issued under the old epoch are refused. A launch from the old epoch is not started, and a result accepted under the old epoch goes to review (ReviewRequired), as after a protected fence. The supervisor does not re-run it automatically.",
      "tier": "fork",
      "contrast": {
        "input": {"event": "a worker launched under epoch 4 reports its result after the host renewed to epoch 5"},
        "optionA": "Keep the session epoch fixed. The gate tracks renewals inside the process, and the result is accepted.",
        "optionB": "The session epoch follows the renewal. The result is refused and goes to review, as after a protected fence.",
        "frame": "A workload write or external send prepared under epoch 4 is refused in both."
      },
      "appliesTo": ["DR-3", "DR-5"],
      "round": 1
    },
    {
      "id": "D-6",
      "question": "After a restore, when do external sends stop needing a destination observation?",
      "default": "When the operator clears the restore mark.",
      "status": "answered",
      "answer": "Option A: the restore mark stays until the operator clears it, so every external send is observed at its destination first.",
      "tier": "fork",
      "contrast": {
        "input": {"event": "a rewound effect is reached again three days after the restore"},
        "optionA": "The restore mark stays until the operator clears it, so the send is still observed first.",
        "optionB": "The restore mark expires after a configured window (default 24 hours), so the send goes out under its original idempotency key without an observation.",
        "frame": "Sends in the first hours after the restore are observed in both."
      },
      "appliesTo": ["DR-4"],
      "round": 1
    },
    {
      "id": "D-7",
      "question": "Renewal: how long does the drain wait for permits in flight?",
      "default": "30 seconds, configurable. A permit that finishes later is refused at its workload commit.",
      "status": "delegated",
      "tier": "delegated",
      "appliesTo": ["DR-3"],
      "round": 1
    },
    {
      "id": "D-8",
      "question": "Storage: where does the epoch row live?",
      "default": "A new allocator store migration in bifrost_allocation, so the existing workload migration and the shape check cover it.",
      "status": "delegated",
      "tier": "delegated",
      "appliesTo": ["DR-2"],
      "round": 1
    }
  ]
}
```
