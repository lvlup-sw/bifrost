# Bifrost schema migrations

Install the matching version of `LevelUp.Bifrost.Schema.Tool`. Set `BIFROST_SCHEMA_CONNECTION` to the selected PostgreSQL store. Use the workload database for `allocator`, `effects`, `scheduler` and `workflow`. Apply the allocator first. The `workflow` store holds the Bifrost Server tables and lane functions in the `bifrost_server` schema; the server applies it at startup, after `allocator` and `effects`. Use the control, recovery catalog and runner identities for `control`, `catalog` and `runner` respectively. For control and catalog operations, set `BIFROST_SCHEMA_WORKLOAD_SYSTEM` to the workload's system identifier from `SELECT system_identifier FROM pg_control_system()` or the verified backup manifest. The tool rejects a target with that identifier. Set the same value for a recovery-protected runner. A runner without recovery can use the workload cluster.

Run `bifrost-schema plan STORE` to inspect the database. Review the returned migrations and pass the exact reported target to `bifrost-schema apply STORE MIGRATION`. Both `plan` and `status` run read-only transactions. Apply takes the store migration lock. Recognized objects and legacy ledgers must agree before adoption. An unknown schema or history fails the command. Each apply commits only its own store. After interruption, run the same plan and target again. When the store already has data in an older shape, `apply` refuses while another session is connected to the database, because an older host that still runs writes with the old functions. Stop every Bifrost host first. In code, `SchemaMigrator.UpgradeAsync` applies the same check. A Bifrost server start installs an empty store but does not upgrade an older one.

A deployment job can use `SchemaMigrator` with an open `NpgsqlConnection` named `connection`. Start a read-committed transaction and apply the exact target returned by the plan.

<!-- snippet: schema-migrate -->
```csharp
await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
var plan = await SchemaMigrator.PlanAsync("allocator", transaction, cancellationToken);
if (plan.State != "current")
{
    await SchemaMigrator.ApplyAsync("allocator", plan.Target, transaction, cancellationToken);
}
```csharp
await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
var plan = await SchemaMigrator.PlanAsync("allocator", transaction, cancellationToken);
if (plan.State != "current")
{
    await SchemaMigrator.ApplyAsync("allocator", plan.Target, transaction, cancellationToken);
}

await transaction.CommitAsync(cancellationToken);
```

Call `await transaction.CommitAsync(cancellationToken)` to commit the migration. Disposing the transaction before commit rolls it back.

A database created by 4.0.0 holds its stores under `strategos_*` schemas. `plan` reports state `rename` with the old schema in `RenameFrom`, and `apply` renames the store, its objects and routine bodies, verifies the result against the 4.0.0 digests and then runs the pending migrations in one transaction. Stop every 4.0.0 host first, and apply the allocator before effects. A database that holds both the old and the new schema for one store is refused.

Each store keeps an EF history table named `history` in its own `bifrost_STORE_history` schema. Grant the runtime identity schema usage and select on the history and legacy migration tables in addition to its normal DML permissions. Keep DDL privileges with the operator account. Use the existing Marten and Wolverine provisioning step for their provider-owned storage.

Allocator migration 15 preserves the absolute priorities of existing pending jobs. New physical pools can opt into virtual-time priority using `AllocationLimits.VirtualPriority`. A reservation records the database time in microseconds, less the interactive boost or plus the batch penalty. Default-class jobs use the database time directly. Equal ranks use reservation order. Tenant rotation remains the default. For whole-pool ordering, declare `PoolOrdering.PoolWidePriority` and set `DurableVirtualPriority.PoolWide` to true. Configure the same offsets and ordering on every route sharing the pool. Use a new physical pool to change a recorded policy.

For FIFO, declare `PoolOrdering.FirstInFirstOut` and set `AllocationLimits.FirstInFirstOut`. PostgreSQL uses reservation sequence across eligible tenants and keys. FIFO accepts no route priority or virtual-time offset.

### Drain a historical unbounded approval

Keep the original graph, bindings and deployed allocator available for a workflow suspended at an unbounded approval. An authorized approver decides the original cursor through the original coordinator. Its original dispatcher and worker finish the selected successor. A missing pre-upgrade decision-window row is supported by the original executable on both the legacy inbox and portable allocation.

For an approval followed by one terminal job, run `bifrost-schema verify-approval-drain DOCUMENT_SCHEMA RUN_ID APPROVAL_ID GRAPH_DIGEST` against the original workload. The command reads a repeatable snapshot and prints the original tenant, scope, generation, pool, operation, work ID and committed revision. Retain that receipt with the cutover evidence. An open approval, unresolved work, stale revision, missing retained history or ambiguous lineage leaves the check unsuccessful. Use the existing cutover writer fence to quiesce new ingress. Each receipt covers the named run and cursor.

Before moving a named dependency from the historical inbox or portable dispatcher to the native supervisor, quiesce ingress, retries, administrative replay and quota changes for that resource across every source pool. Leave the original owner running long enough to settle its last job and any uncertain external operation. Run `bifrost-schema verify-dependency-drain SOURCE_SCHEMA KEY MAXIMUM BURST STARTS_PER_SECOND` for every historical ownership scope using the intended native limits. The read-only receipt records the source database, schema, optional portable runtime generation, quota and available tokens. It requires all old work to be settled, all portable retained permits to be released and the original token balance to be full. Keep the old writers fenced after collecting the receipts. Start the native dispatcher with the same named quota and preserve the original data for authorized historical reads. A partially refilled resource remains on its original owner until this check succeeds.

### Shared command receipts

Apply effects migration `20261215000008_SharedCommands` after allocator provisioning. It adds two tables to the workload store. Existing cases, session rows and effect identities remain in place. Grant the trusted workflow role select, insert, update and delete on `bifrost_effects.shared_command` and select and insert on `bifrost_effects.shared_result`. The result table enforces tenant ownership and verifies the SHA-256 digest on write. The command expiry index covers terminal rows only. Deleting a terminal receipt removes its result in the same transaction.

Deploy capable readers and workers before enabling keyed submissions. For rollback, disable new submissions, drain outstanding attempts, reconcile unknown outcomes and retain the upgraded store. Older preflight checks reject newer schema fingerprints. Use a compatible host with the feature disabled while preserving receipts through their replay windows. Restoring an older database requires independent provider reconciliation before resuming external sends.

Effects migration `20261215000009_CommandTiming` preserves existing attempts, eligibility and retention. Revision zero keeps the caller-supplied delay. Upgrade the store and all claimants before enabling timed commands. Stop admissions, settle timed commands and review uncertain sends before restoring older binaries and a compatible store backup.

Grouped attempts store completion checkpoints under `group/<command UUID>` with schema `bifrost:group-member.v1`. Grant the effect role select, insert and delete on `bifrost_effects.attempt_step_memo` before deploying the command retention worker. Cleanup removes only that group's checkpoints when its terminal receipt expires. Reserve `after-group/<command UUID>` business keys for the successor commands.
