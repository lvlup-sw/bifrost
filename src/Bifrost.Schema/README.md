# Bifrost schema migrations

Install the matching version of `LevelUp.Bifrost.Schema.Tool`. Set `BIFROST_SCHEMA_CONNECTION` to the selected PostgreSQL store. Use the workload database for `allocator`, `effects`, `scheduler` and `workflow`. Apply the allocator first. The `workflow` store holds the Bifrost Server tables and lane functions in the `bifrost_server` schema; the server applies it at startup, after `allocator` and `effects`. Use the control, recovery catalog and runner identities for `control`, `catalog` and `runner` respectively. For control and catalog operations, set `BIFROST_SCHEMA_WORKLOAD_SYSTEM` to the workload's system identifier from `SELECT system_identifier FROM pg_control_system()` or the verified backup manifest. The tool rejects a target with that identifier. Set the same value for a recovery-protected runner. A runner without recovery can use the workload cluster.

Run `bifrost-schema plan STORE` to inspect the database. Review the returned migrations and pass the exact reported target to `bifrost-schema apply STORE MIGRATION`. Both `plan` and `status` run read-only transactions. Apply takes the store migration lock. Recognized objects and legacy ledgers must agree before adoption. An unknown schema or history fails the command. Each apply commits only its own store. After interruption, run the same plan and target again. When the store already has data in an older shape, `apply` refuses when a connected client names Bifrost in its application name or mentions a `bifrost_` object in its last statement. The command also refuses if the operator cannot inspect another session. Stop every Bifrost host and prevent reconnection first. An unmarked idle client with an unrelated last statement may be invisible to this check. In code, `SchemaMigrator.UpgradeAsync` applies the same check. A Bifrost server start installs an empty store but does not upgrade an older one. Shape validation hashes dense logical column positions, so both physical and logical (`pg_dump`/`pg_restore`) restores validate cleanly; retain ownership and privileges on `pg_restore` (do not pass `--no-privileges`), because validation checks `PUBLIC` `EXECUTE` privileges on store routines.

For a fenced 4.1.0 cutover, run `bifrost-schema apply STORE MIGRATION --exclusive`. The installed tool checks the selected database under the migration lock before making any change. Even an unmarked, idle client or an operator connection blocks this mode. Exit 1 leaves the store unchanged. Disconnect the other clients, repeat preflight and retry the exact target. An already current target is a no-op. Keep the external fence in place because the session check cannot prevent a later connection.

A deployment job can use `SchemaMigrator` with an open `NpgsqlConnection` named `connection`. Start a read-committed transaction and apply the exact target returned by the plan.

<!-- snippet: schema-migrate -->
```csharp
await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
var plan = await SchemaMigrator.PlanAsync("allocator", transaction, cancellationToken);
if (plan.State != "current")
{
    await SchemaMigrator.ApplyAsync("allocator", plan.Target, transaction, cancellationToken);
}
```

Then commit the migration. Disposing the transaction before the commit rolls it back.

```csharp
await transaction.CommitAsync(cancellationToken);
```

A database created by 4.0.0 holds its stores under `strategos_*` schemas. `plan` reports state `rename` with the old schema in `RenameFrom`, and `apply` renames the store, its objects and routine bodies, verifies the result against the 4.0.0 digests and then runs the pending migrations in one transaction. Stop every 4.0.0 host first, and apply the allocator before effects. A database that holds both the old and the new schema for one store is refused.

Each store keeps an EF history table named `history` in its own `bifrost_STORE_history` schema. Grant the runtime identity schema usage and select on the history and legacy migration tables in addition to its normal DML permissions. Keep DDL privileges with the operator account. Use the existing Marten and Wolverine provisioning step for their provider-owned storage.

Allocator migration 15 preserves the absolute priorities of existing pending jobs. New physical pools can opt into virtual-time priority using `AllocationLimits.VirtualPriority`. A reservation records the database time in microseconds, less the interactive boost or plus the batch penalty. Default-class jobs use the database time directly. Equal ranks use reservation order. Tenant rotation remains the default. For whole-pool ordering, declare `PoolOrdering.PoolWidePriority` and set `DurableVirtualPriority.PoolWide` to true. Configure the same offsets and ordering on every route sharing the pool. Use a new physical pool to change a recorded policy.

For FIFO, declare `PoolOrdering.FirstInFirstOut` and set `AllocationLimits.FirstInFirstOut`. PostgreSQL uses reservation sequence across eligible tenants and keys. FIFO accepts no route priority or virtual-time offset.

## Workflow preflight

Use the schema tool from the proposed installation. Export one JSON array with an entry for each deployed tenant and revision. Obtain the discovery manifest from the candidate build and use the deployment ID already persisted in the source store. The command compiles the exported definitions as data. It never loads application assemblies or calls handlers.

| Registration field | Required value |
| --- | --- |
| `Tenant`, `DeploymentId` | Nonempty strings. Each pair must be unique. |
| `Discovery` | A wire-format `HandlerDiscoveryManifestV1` object with `serviceDefinitionsJson` as an array of compiled service JSON strings. Include `portable-jobs.v1` in `capabilities` for any job contracts. Supply each job once with lowercase SHA-256 schema digests. Include the advertised `jobs`, protocol versions and the v4 `jobContracts` with input and result schema IDs and digests. |
| `Readers` | Object keyed by state schema ID. Values list supported positive integer versions, for example `{"order.v1":[1,2]}`. |
| `WorkerBindings` | Object mapping each `job@version` to its registered handler ID, for example `{"charge@1":"orders.charge"}`. |

To prepare one registration from the deployment export, substitute the reviewed reader and handler maps for this example. Keep the inputs and generated files private. A target digest detects mismatches. Verify the provenance of the input separately.

```sh
umask 077
jq -n --slurpfile discovery discovery.json --arg tenant "$TENANT" --arg id "$DEPLOYMENT_ID" \
  '[{Tenant:$tenant,DeploymentId:$id,Discovery:$discovery[0],
     Readers:{"order.v1":[1]},WorkerBindings:{"charge@1":"orders.charge"}}]' > registrations.json
bifrost-schema target-manifest workflow --registrations registrations.json > target.json
bifrost-schema preflight workflow --target-manifest target.json > report.json
```

Set `BIFROST_SCHEMA_CONNECTION` through the environment to an inspection identity on the workload database. Grant CONNECT, USAGE on the workflow store, its history schema and each document schema, and SELECT on their workflow tables and migration history. For a store at workflow migration 26 or later, include SELECT on `bifrost_server.workflow_open_run_keys`, `workflow_open_run`, `workflow_slot` and `workflow_run` in that schema. The view checks the inspection identity’s privileges. Also grant USAGE on `bifrost_allocation` and SELECT on `bifrost_allocation.generation`. A missing generation prevents adoption even when the workflow checkpoint is valid. Resolve a mismatched generation on the original host before proceeding. Use a login with read-only transactions, no write privileges and complete read visibility across tenants. The tool opens a repeatable-read, read-only transaction, disables row filtering for the scan and fails if a policy would filter rows. It closes the connection before returning. Run once per workload database. There is no tenant filter.

Read the exit code before using the JSON report.

| Exit | Meaning | Action |
| --- | --- | --- |
| 0 | Complete, compatible inventory | Review `Plan`. An empty or pending installation still needs the reviewed migrations. |
| 2 | Incompatible rows | Follow each group's `Remediation`. Finish or cancel document runs on the old host. Restore missing registrations, bindings and readers before retrying. |
| 3 | Incomplete or unknown | Check history, access, metadata and manifest freshness. Resolve unknowns even when other groups are blocked. |
| 64 or 130 | Bad invocation or cancellation | Correct the command or repeat the whole scan. |

`ActiveDocuments` and `ActiveKernel` count the two stores separately. Each group gives the tenant, state, revision, reason and count. Raw embedded state without an identifiable reader requires review. By default `Samples` is empty. Only an operator authorized to view IDs may set `BIFROST_SCHEMA_SAMPLE_IDS=1` for up to eight position samples including original revisions and deadlines. These samples omit business payloads and scopes. Keep the source backup for the complete per-run comparison.

For a pending dispatch, preflight compares the persisted job name, version, request schema and pool with the compiled node. The scanner reads the full wire intent and the compact server checkpoint, including the omitted version 1. It verifies the signal name and schema together, the approval grant and the node of each pending timer. Missing or conflicting visits on a declared wait need investigation. Authorized samples include the original deadline. A missing or unreadable deadline is incomplete evidence. Changes to pending signal rows invalidate the source digest even if the schema stays the same.

When the installed store has an open run index, preflight also compares its keys, service schemas and original start times with the active runs and those held for review. Missing, stale or extra keys yield `inconsistent-open-runs` and exit 3. Keep traffic fenced and restore both tables from the same backup. A successful schema status check alone cannot establish that the restored rows are complete.

A 4.1.0 kernel wait without a visit can be awaiting adoption. For a static timeout the report projects its deadline from the stored entry time and the pinned node. The report returns unknown for a duration that needs application code. An operator must resolve that wait before cutover. For newer stores, a timer with a pool needs a matching queue entry and deadline. A missing entry or inconsistent time blocks readiness. Restore the original data or drain on the original host. Never change a timer alone.

A compact dispatch may take its input from the checkpoint payload (marker `s`) or from a pinned portable program (`p`). A missing input, unknown marker, conflicting sources or unavailable checkpoint requires investigation. Preflight verifies references and declared readers without evaluating expressions or invoking a handler.

Online results are advisory. Stop admission and execution, disconnect old hosts and repeat the scan under the fence. Retain the report, `SourceDigest` and `TargetDigest`. Discard the report after any source, registration, tool or candidate change. Regenerate the manifest for a new tool build. An exit of zero never authorizes a mixed-version rollout. Close monitoring sessions that touched workload tables, verify a backup, then use the reviewed plan and explicit target for each store.

### Drain a historical unbounded approval

Keep the original graph, bindings and deployed allocator available for a workflow suspended at an unbounded approval. An authorized approver decides the original cursor through the original coordinator. Its original dispatcher and worker finish the selected successor. A missing pre-upgrade decision-window row is supported by the original executable on both the legacy inbox and portable allocation.

For an approval followed by one terminal job, run `bifrost-schema verify-approval-drain DOCUMENT_SCHEMA RUN_ID APPROVAL_ID GRAPH_DIGEST` against the original workload. The command reads a repeatable snapshot and prints the original tenant, scope, generation, pool, operation, work ID and committed revision. Retain that receipt with the cutover evidence. An open approval, unresolved work, stale revision, missing retained history or ambiguous lineage leaves the check unsuccessful. Use the existing cutover writer fence to quiesce new ingress. Each receipt covers the named run and cursor.

Before moving a named dependency from the historical inbox or portable dispatcher to the native supervisor, quiesce ingress, retries, administrative replay and quota changes for that resource across every source pool. Leave the original owner running long enough to settle its last job and any uncertain external operation. Run `bifrost-schema verify-dependency-drain SOURCE_SCHEMA KEY MAXIMUM BURST STARTS_PER_SECOND` for every historical ownership scope using the intended native limits. The read-only receipt records the source database, schema, optional portable runtime generation, quota and available tokens. It requires all old work to be settled, all portable retained permits to be released and the original token balance to be full. Keep the old writers fenced after collecting the receipts. Start the native dispatcher with the same named quota and preserve the original data for authorized historical reads. A partially refilled resource remains on its original owner until this check succeeds.

### Shared command receipts

Apply effects migration `20261215000008_SharedCommands` after allocator provisioning. It adds two tables to the workload store. Existing cases, session rows and effect identities remain in place. Grant the trusted workflow role select, insert, update and delete on `bifrost_effects.shared_command` and select and insert on `bifrost_effects.shared_result`. The result table enforces tenant ownership and verifies the SHA-256 digest on write. The command expiry index covers terminal rows only. Deleting a terminal receipt removes its result in the same transaction.

Deploy capable readers and workers before enabling keyed submissions. For rollback, disable new submissions, drain outstanding attempts, reconcile unknown outcomes and retain the upgraded store. Older preflight checks reject newer schema fingerprints. Use a compatible host with the feature disabled while preserving receipts through their replay windows. Restoring an older database requires independent provider reconciliation before resuming external sends.

Effects migration `20261215000009_CommandTiming` preserves existing attempts, eligibility and retention. Revision zero keeps the caller-supplied delay. Upgrade the store and all claimants before enabling timed commands. Stop admissions, settle timed commands and review uncertain sends before restoring older binaries and a compatible store backup.

Grouped attempts store completion checkpoints under `group/<command UUID>` with schema `bifrost:group-member.v1`. Grant the effect role select, insert and delete on `bifrost_effects.attempt_step_memo` before deploying the command retention worker. Cleanup removes only that group's checkpoints when its terminal receipt expires. Reserve `after-group/<command UUID>` business keys for the successor commands.
