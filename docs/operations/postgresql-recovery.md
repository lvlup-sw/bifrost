# PostgreSQL recovery operations

Configure recovery against the exact candidate release. Assign an operator and a rollback owner. Record the deployment ID, configuration digest, PostgreSQL system identifier, three node identities and failure domains, external controller identity, writer and probe routes, and the approved recovery and retention limits in deployment evidence. The operator owns commands that close ingress, promote a database or reopen a writer route.

## Configuration and preflight

`bifrost-recovery check` reads an installation profile. Secrets stay in libpq service/password configuration and provider credential stores. Install trusted PostgreSQL tools matching the server major version on the recovery runner. Grant the observation roles the least privileges needed for `pg_stat_replication`, `pg_stat_wal_receiver`, `pg_catalog.pg_control_system()` and `pg_catalog.pg_control_checkpoint()` on their corresponding databases. Run both administrative and application-path probes from the networks that actually carry those sessions.

```json
{
  "installation": "candidate",
  "system_identifier": "7714951992454819870",
  "writer_service": "writer_route",
  "controller": ["/opt/installation/bin/recovery-controller"],
  "nodes": [
    {"id": "writer_a", "failure_domain": "zone_a", "service": "admin_writer_a"},
    {"id": "standby_b", "failure_domain": "zone_b", "service": "admin_standby_b"},
    {"id": "repair_c", "failure_domain": "zone_c", "service": "admin_repair_c"}
  ]
}
```

Use those node IDs for PostgreSQL `cluster_name` and standby replication `application_name`. Each writer requires `synchronous_commit=on` or `remote_apply` and `synchronous_standby_names='FIRST 1 (<designated standby id>)'`. Use `fsync=on` on all nodes and ensure the storage honors durable flush. Measure the application transaction policy for every role that produces an acknowledgment. Role and session overrides to `synchronous_commit` must be controlled for the candidate. PostgreSQL exposes this as a user-settable parameter, so observing a probe's setting by itself cannot prove what a separate session uses. No lossless recovery evidence can be based on asynchronous acknowledgment.

Use a deployment provider and reverse proxy or database router with independent durable state. Revoke the former writer's platform power or storage permission and client credentials or network access. Terminate existing sessions and enforce the new epoch on reconnect. A database lock or merely changing DNS cannot establish a fence. Put the independent recovery catalog and ingress/effect evidence stores in failure domains that survive loss or rewind of the workload database. Their credentials and storage must also survive that event.

```sh
/opt/bifrost/bifrost-recovery check --writer writer_a --standby standby_b --profile "$RECOVERY_PROFILE" --epoch "$WRITER_EPOCH"
```

The command checks the designated primary and standby roles, database identity, distinct configured failure domains, named synchronous standby, and the actual routed writer. Validate configured domains against the installation inventory. Observe `SyncRep` and the independent producer while stopping the protection peer during the witnessed drill. Connections to the administrative probe are separate from application ingress.

## External controller interface

The profile names a trusted, installed executable. Each call passes one operation name as its final argument and sends a JSON request on standard input. On success the controller emits one JSON object. Record an independent, immutable, redacted evidence reference for each response. Nonzero exit, malformed observations or mismatched identity fail the gate. The deployment supplies the provider adapter behind this interface and verifies its behavior in the witnessed drill.

Every write request carries `installation`, `operation`, `expected_epoch`, `former`, `writer`, `repair`, `required_timeline`, and `required_lsn`. Enforce a durable per-installation compare-and-swap and serialize operation ownership. Use the same exact inputs for retries. Prevent concurrent handovers from transferring ownership or reopening routes. Every response returns `installation`, `operation` for operation-scoped requests, nonnegative `epoch` and an `evidence` reference. State observations come from the controller and platform probes after the action has settled.

| Operation | Required control and evidence |
| --- | --- |
| `observe` | Return `route` and `sole_writer`. Independently observe the exposure of application-routable writers. |
| `close` | Close `route` and revoke inherited connections and credentials. Return `route: null` and `old_sessions_revoked: true` at the requested epoch. Close also handles a failed reconnect on the same operation and epoch. |
| `fence` | Keep the route closed, permanently fence the former writer and advance the independent epoch by one. Return `route: null` and `former_fenced: true`. Verify denial from the application path and record provider fence receipt. |
| `promote` | At the fenced epoch, promote only the nominated successor, with the new synchronous standby requirement in force. Keep the client route closed. Return `sole_writer: <writer>`, `former_fenced: true` and `route: null`. |
| `observe-handover` | Confirm the exact operation and fenced epoch still own a sole promoted writer and closed route. Return the `sole_writer`, `former_fenced: true` and `route: null`. |
| `repair` | Start or repair the read-only standby from the nominated writer. Keep the route closed at the same epoch. Never attach the fenced node as a writable old primary. |
| `open` | At the same protected epoch atomically route application traffic, credentials and new connections only to the sole healthy protected writer. Repeat the relevant protection and fence checks at the transition. Return `sole_writer`, `route` and `former_fenced: true`. |
| `observe-restore` | Echo the requested installation, restore instance, backup ID/digest, certified child history digest and exact cluster/timeline/LSN/name. Independently verify `writer_route_closed`, `source_denied` and `independent_read_only_media`. Return all three as true and attach the source-denial/evidence record. |
| `observe-catalog` | Read the requested system and timeline from the independent catalog. Return `installation`, `system_identifier`, `backup_id`, `timeline`, `lsn`, UTC `recorded_at` and `retained_through`, with `independent`, `archive_continuous` and `inventory_verified` true for a certified point. Compute retention from the earliest expiry of its dependencies. |
| `observe-runtime-fence` | Read immutable evidence for the exact old runtime epoch and restore point. Verify that the former writer route, sessions and all old workload credential paths were revoked. |

A provider adapter must verify promotion and route uniqueness despite a service restart and loss of the former site's networks. If a controller call times out, inspect its durable operation record before retrying. Reissue only the exact operation with its authoritative epoch. `reconnect` continues a verified closed handover after promotion if repair was interrupted. Keep producer, scheduler, worker, outbox and callback credentials gated separately until application reconciliation passes.

```sh
/opt/bifrost/bifrost-recovery handover --former writer_a --writer standby_b --repair repair_c --profile "$RECOVERY_PROFILE" \
  --operation "$RECOVERY_OPERATION" --epoch "$WRITER_EPOCH" \
  --required-timeline "$ACK_TIMELINE" --required-lsn "$ACK_LSN"
/opt/bifrost/bifrost-recovery reconnect --former writer_a --writer standby_b --repair repair_c --profile "$RECOVERY_PROFILE" \
  --operation "$RECOVERY_OPERATION" --epoch "$FENCED_EPOCH" \
  --required-timeline "$ACK_TIMELINE" --required-lsn "$ACK_LSN"
```

Use the independent acknowledgment record of the known protected commit horizon on the original system and timeline. Quiesce the former route and settle writes before planned cutover. For sudden loss, identify all acknowledged operations and any operations with lost responses. Prove receipt sets and recover ambiguous operation IDs after the protected standby reconnects. The WAL check complements that inventory. Test that clients cannot receive new commit acknowledgments from the promoted writer until physical synchronous protection is restored.

## Independent backup and restore

Use a versioned, independently backed-up mount or provider adapter for each cluster's base and WAL archive. Protect archives from overwrite and deletion through the last usable recovery and rollback window, including standby timeline history files. On a POSIX mount that provides hard links and durable file and directory fsync, `bifrost-recovery publish` stages writes and refuses an existing archive name with different bytes. Use a separately administered immutable store for candidate site loss. PostgreSQL should only mark an archive transfer successful after the mount or provider has met its independent durability contract. Ensure a writer cannot delete existing versions or their recovery keys. Set PostgreSQL `archive_mode=on` and an `archive_timeout` consistent with the approved point age. Pair that with independent catalog age monitoring, since a live archiver does not prove object/key completeness.

Install the version-matched operator archive into a directory readable and executable by the PostgreSQL service account, with the .NET 10 runtime available to that account. For example, use `dotnet tool install LevelUp.Bifrost.Recovery.Tool --version VERSION --source /certified/feed --tool-path /opt/bifrost`. Grant the service account read/write access to its WAL store.

```text
archive_command = '/opt/bifrost/bifrost-recovery publish /archive/cluster-a "%f" "%p"'
restore_command = '/opt/bifrost/bifrost-recovery restore /archive/cluster-a "%f" "%p"'
```

Run the base backup using a dedicated replication service pointing to the same cluster. The backup command reserves a new ID directory, streams WAL for the base, verifies `pg_verifybackup`, checks the PostgreSQL system ID and records the manifest digest and WAL ranges. Copy its verification receipt to the independent catalog. Retain incomplete copies with no valid receipt only for incident diagnosis and remove them under the storage owner policy. Use a restore topology with all required tablespaces published in the same backup lineage if the candidate uses external tablespaces.

```sh
/opt/bifrost/bifrost-recovery backup --store "$BASE_MOUNT" --backup-id "$BACKUP_ID" \
  --service "$REPLICATION_SERVICE" --system-identifier "$SYSTEM_IDENTIFIER"
/opt/bifrost/bifrost-recovery restore-point --profile "$RECOVERY_PROFILE" --service "$RESTORE_SERVICE" \
  --instance "$RESTORE_INSTANCE" --base "$RESTORE_BASE_PATH" --backup-id "$BACKUP_ID" \
  --backup-manifest-sha256 "$BACKUP_MANIFEST_SHA256" --timeline "$RESTORE_TIMELINE" \
  --target-lsn "$RESTORE_LSN" --target-name "$RESTORE_POINT"
```

Start a fresh PostgreSQL data directory copied from the selected verified base with read-only mounts for its base and WAL catalog copies. Block all access to the source, remove `standby.signal` and `primary_conninfo`, set the numeric `recovery_target_timeline`, and use `recovery.signal` plus `recovery_target_action=pause`. Set `recovery_target_name` for a recorded named point or configure `recovery_target_lsn` to match the catalog position and omit `--target-name`. Stop if required WAL is missing, the system or numeric timeline differs, or replay has not paused at the exact LSN. For a child timeline, also supply `--timeline-history-sha256` from its independently archived history. The restore role must be able to read that file from the isolated server's `pg_wal` using a trusted probe. The verifier compares the actual retained bytes and requires replay to have passed the requested timeline's fork. It also checks every verified base WAL range against the resulting ancestry. Configuring a child timeline can still let PostgreSQL pause at an ancestor point. Keep application credentials closed. `bifrost-recovery restore-point` only certifies the PostgreSQL portion and does not open ingress. [PostgreSQL timeline history](https://www.postgresql.org/docs/16/continuous-archiving.html#BACKUP-TIMELINES)

Publish the joint point only after matching the restored backup manifest and verified archived WAL floor/ceiling to the independent catalog. Map the tool's `system_identifier`, `timeline`, `target_lsn` and `target_name` into catalog `target.systemIdentifier`, `target.timeline`, `target.logSequenceNumber` and `namedPoint`. Bind exact activation manifests, executables, schema readers, migrations, immutable object version/size/hash and recovery key version. Retain every dependency until at least the common point's effective retention expiry. Compare independently witnessed post-point ingress, receipts and effects, quarantine incomplete or ambiguous scopes, and verify eligible work and effects using original IDs and horizons before publishing new mutations. A paused claim is not settled work.

Provision `PostgresRecoveryCatalog` on its own PostgreSQL system. Initialize the schema with an operator credential and the protected workload identity. Use a separate runtime credential with catalog `SELECT` and `INSERT` on the point and artifact receipt tables. The catalog credential needs permission to read `pg_control_system()`. The supervisor's workload credential also needs `pg_control_system()` and `pg_control_checkpoint()` to identify the protected system. The catalog rejects a database on the protected PostgreSQL system, including a physical replica with the same system identifier.

Configure the supervisor with `WorkerArtifactRecovery` and an artifact adapter that resolves the worker's opaque location to an exact retained version, key and expiry. The registration path opens the independent version, checks its length and digest, then commits the receipt before recording it with the workload result. Supply the earliest verified retention expiry across the version and key. On restart the supervisor with recovery configured waits if the staged result has a missing or expired receipt. If lookup of a saved restore point succeeds, verify current artifact/key access and archive continuity again before resuming work.

Connect the following check and the protected writer check to the installation's monitored execution. Alert on nonzero exit, age exceeding approved objectives, an unverified inventory, a stalled archive, or approaching common retention expiry. Retire old versions only after the independent catalog confirms they are unreachable from every retained restore and rollback point.

```sh
/opt/bifrost/bifrost-recovery health --profile "$RECOVERY_PROFILE" \
  --timeline "$WRITER_TIMELINE" --max-point-age-seconds "$APPROVED_POINT_AGE" --min-retention-remaining-seconds "$APPROVED_RETENTION"
```

## Local recovery controls

The fixture packs and installs the candidate operator and runs it as the PostgreSQL operating-system user inside a disposable, network-isolated PostgreSQL 16 container. It exercises synchronous handover, physical restore on a child timeline, artifact and key failures, an independent effect ledger, and inventory assembly against an independently initialized catalog. The log records the candidate source commit and installed package digest.

```sh
CONTAINER_ENGINE=podman bash scripts/ci/recovery-hook.sh "$CACHED_POSTGRES_16_IMAGE" | tee "$RECOVERY_FIXTURE_LOG"
```

Record the installation's independent routing, credentials, failure domains, provider witnesses, retention, and recovery objectives during the deployment-equivalent drill.

## Workflow rewind controls

Provision `PostgresRecoveryRuntimeGate` with the workload data source, an operator-administered control cluster, and an `IRecoveryFenceAuthority` backed by the deployed routing and credential authority. The catalog and runtime controls may use the same independent infrastructure if it meets the installation's failure and retention policy. `InitializeAsync` rejects separate logical databases within the workload PostgreSQL system. Give the ordinary runtime control credential scope and epoch reads, permit insertion, and resolution of its permits. Reserve installation, fencing and scope reconciliation writes for the operator credential. Revoke old database, worker and callback credentials independently of the workload database. Epoch values are part of an issued host or worker credential and must never be refreshed opportunistically by a stale process.

Use `ControllerRecoveryFenceAuthority` with the absolute path and fixed arguments of the installed provider controller. Pass it to `AddBifrostRecoveryRuntime` and to the operator's recovery gate. The adapter calls only `observe-runtime-fence` and sends one JSON request on standard input. It closes standard input after writing the request. A failed or incomplete observation keeps the local runtime epoch closed.

The request carries `contract` (`bifrost-runtime-fence/v1`), `installation`, `previous_epoch`, `evidence_id`, `restore_point_id`, and UTC `restore_point`. The response repeats every field and returns `fenced_epoch` as the next epoch. Return each of these fields as `true` only after checking independent provider and restore evidence.

- `writer_route_closed`, `former_writer_fenced`, `old_database_sessions_revoked`, and `old_database_credentials_revoked`
- `old_ingress_credentials_revoked`, `old_scheduler_credentials_revoked`, `old_worker_credentials_revoked`, `old_callback_credentials_revoked`, and `old_publisher_credentials_revoked`
- `restore_point_verified`

Look up the exact immutable evidence when the operator retries a fence. Verify the recorded closure at that epoch and restore point. Keep the observer read-only. Mutating controller operations remain with the authorized operator.

For scope reconciliation, pass a `ControllerRecoveryReconciliationAuthority` to `ReconcileScopeAsync` on the operator's gate. The adapter reads the recorded fence and calls the controller's read-only `observe-runtime-scope` operation. It sends one JSON object with `contract` (`bifrost-runtime-scope/v1`), `installation`, `epoch`, `tenant`, `scope`, `fence_evidence_id`, `restore_point_id`, UTC `restored_through`, and UTC `fenced_at`.

Return the exact object under `request`, an immutable `evidence_id`, UTC `observed_through`, and the arrays `required_destinations`, `enumerations`, `mutations`, and `effects`. Use snake_case field names from the Bifrost evidence records. Encode dispositions as integers (applied 0, excluded 1, uncertain 2) and mutation kinds as ingress 0, claim 1, workflow write 2, worker launch 3, and callback 4. Observe through the independent fence time and account for every required authority and permit. Return incomplete enumerations with `complete: false`. The adapter checks the fence binding and rejects malformed or oversized output. The gate compares the resulting evidence to its independent permits and restored workload before allowing the scope to resume.

Use `AddBifrostRecoveryRuntime` with the issued epoch on each workflow host. It validates cluster independence and the issued epoch before listeners start. The workflow transaction boundary registers scoped starter, admission, continuation and outcome permits. Unscoped transactions remain paused during scoped recovery. Issue and enforce the same credential epoch at the provider start and effect-acceptance boundary. Validate incoming credential epochs through `RecoveryRuntimeSession.EnterCallbackAsync`. Apply the external fence to raw allocator callers, job adapters, Quartz, worker launches and callbacks before opening candidate ingress.

For protected Quartz, place the scheduler tables in a dedicated schema on the independent control database. Enroll the protected login with `PostgresQuartzRecoveryFence.EnrollAsync` before setting `UseRecoveryFence = true`. Quartz and its schedule journal share the issued `RecoveryRuntimeSession`. Database triggers reject writes by former scheduler logins and keep the epoch locked through each scheduler transaction. Continue to revoke and terminate former sessions through the external provider during handover. [Quartz setup](../../src/Bifrost.Quartz/README.md#recovery-protected-scheduler)

`PauseClaimsAsync` stops issuing new mutation permits. Inspect `InFlight`, `Uncertain`, and `WritesSettled` separately. A committed operation whose caller died or lost its acknowledgment remains uncertain until independent evidence settles it. A new epoch requires a provider revocation receipt and the catalog identity plus immutable UTC cutoff for the selected restore point. `FenceAsync` atomically advances the external epoch and moves unresolved operations to review. Reissuing the exact fence receipt returns its recorded epoch. The epoch change cannot stop a request already in flight. Revoke the old credentials and sessions at the real sinks before certifying advance.

Use `ReadScopeRewindPermitsAsync` in a recovering epoch to enumerate acknowledged and uncertain permits for the independent restore cutoff. Resolve each exact permit ID, mutation boundary and original operation. A launch and its callback can share the operation ID and still require separate provider proofs. An omitted acknowledged launch or callback keeps the scope quarantined. Use `ReadUnsettledScopeAsync` to inspect unresolved permits as recovery progresses. `IRecoveryReconciliationAuthority` provides an inventory of required destinations, complete ingress, workload and destination enumeration through at least the independent fence time, restoration matches, and retained authority proofs. Use the original operation and effect IDs. `ReconcileScopeAsync` checks exact payload, timing, destination and proof against the restored Bifrost effect journal in a repeatable-read snapshot. It retains unmatched effects as uncertain. With the PostgreSQL recovery gate enabled, `AuthorizeExternalAsync` records the exact send revision in the independent control database before it returns a send grant. Reconciliation compares those authorizations to the restored journal, including when the destination inventory omits a case. Run the control migration with the operator credential before upgrading protected writers. Keep the independent authorizations for every eligible restore point and original replay horizon. A protected retry requires the original recorded authorization and independently verified exclusion of the previous send.

Use `WorkflowEffectCase.Id` as the destination's idempotency identity and preserve the original absolute `FirstSendAt` and `ReplayUntil`. Derive the destination key with `RecoveryEffectDestination.Key` using the exact provider, account and adapter version from the authored effect. Indeterminate or incomplete enumerations, missing known operations and exclusions that end before the original effect horizon keep the scope quarantined. `ReconcileScopeAsync` records the evidence and allows only cleared scopes. A distinct verified scope can begin ingress and commit new transitions without releasing the quarantined scope. Keep the rest of the writer route closed until the independent provider adapters have verified scoped containment and the deployment operator signs off.

Apply allocation migration 4 before enabling protected ingress. Protected workflow requests and schedule registration record the independent permit ID with the workload transaction. Recovery compares acknowledged ingress across the rewind interval and uncertain ingress against exact restored receipts. A missing acknowledged receipt quarantines the scope even when a provider reports a match. A matching receipt can resolve a commit whose acknowledgment was lost. An uncertain permit without a restored receipt needs independent exclusion evidence. An unscoped protected ingress can affect every scope, so it keeps the scopes quarantined. Retain the independent permits and workload receipts through the oldest supported restore point. Receipts written after this migration cannot establish matches for older protected transactions that lacked them.

Apply allocation migration 5 and initialize the control schema with the operator credential before upgrading protected coordinators, dispatchers and schedule hosts. Protected admission, outcomes, resumption and schedule writes record their mutation kind with the permit ID in the workload transaction. A restored matching receipt can settle a lost acknowledgment. An acknowledged write with a missing or changed receipt keeps the scope quarantined. An older permit without a native receipt needs an independent proof for its exact operation and permit ID. Retain workload receipts on the same restore horizon as ingress receipts.

## Workflow kernel on a recovery host

A host with a recovery session runs workflow runs on the embedded kernel, as a host without one does. The kernel fences each of its calls under the gate of the session. A host whose gate is neither the managed gate nor `PostgresRecoveryRuntimeGate` keeps the per-visit document path.

- **Managed gate.** Each kernel function takes the epoch in its arguments `p_recovery_installation` and `p_recovery_epoch`. The function locks the epoch row `FOR SHARE` before its first write. When the epoch moved, the function raises SQLSTATE `BFR01`, and the call commits nothing. The host then follows the moved epoch through the gate, and the caller gets a `RecoveryGateException`, so it can retry under the new epoch. The check is in the call, so a lane call, a wait call and a hand-off keep their exchange count. A write of the kernel that is not a kernel function sends `require_recovery_epoch_v1` as one more statement in the batch of its first statement, so it adds no exchange either. This includes the transactions that the kernel store owns: the start of a run that waits or composes, the receipt of an operator compensation, and the fork quiesce of a rollback. A host whose kernel runs but whose data source has no fence of its session refuses each kernel write with a `RecoveryGateException` before it sends anything.
- **Independent gate.** Each kernel batch takes one permit on the control cluster before it sends anything. The permit names no scope, because one batch can write the runs of many scopes. The batch stages one workload receipt with the permit ID in its own transaction, and the host confirms the permit after the commit. A host whose epoch was fenced gets no permit, so it sends no batch. While the installation is paused or recovering, the gate refuses unscoped permits, so the kernel of the host stops until the epoch runs again.

The budget of the independent gate is its own, outside the counts of DR-15. For each kernel batch it costs two transactions on the control cluster: the permit and its confirmation. On the workload it costs one receipt statement in the batch of the call, which adds no exchange. A write of the kernel that is not a kernel function, such as the receipt of an operator compensation, stages its receipt as one more statement in the batch of the first statement of its transaction. A permit whose batch did not finish stays uncertain until reconciliation settles it, as for any other protected write.

## Assemble and seal the joint inventory

Use `PostgresRecoveryCatalog` on a separate PostgreSQL system. Its `RegisterArtifactAsync` records the exact object version, decrypted size, digest and recoverable key after reading and checking the bytes. Record the resulting receipt before publishing a workload reference. Keep the restore point fenced until the workload and an independently restored snapshot can supply their full reference inventory. Include retained activation manifests, executable and image versions, schema readers, migration state, stored objects and keys. Each application reference domain must attest complete coverage, including empty domains. Cases with incomplete evidence need quarantine or a separately qualified migration.

For catalog registration and sealing, the configured `IRecoveryArtifactReader` returns the opened stream and a `RecoveryArtifactRetention` from the storage and key authorities. Bind the evidence to the exact scope, location, version, digest and key. Supply independent version and key retention horizons. The catalog rejects an unverified or shorter horizon, even when the bytes match. The reader can still return bytes alone for integrity checks that do not certify retention.

For a recovery-protected supervised worker host, call `AddBifrostRecoveryWorkerArtifacts` with the independent catalog and the approved `IWorkerRecoveryArtifactSource`. That authority supplies the recoverable key and verified minimum retention for the worker's exact immutable version. The supervisor verifies the bytes and retention before it saves the independent registration with the launch closure. When it resumes a saved closure, it reopens the version and checks the key and retention again before publication. A protected supervisor requires the registrar at startup. Review or migrate legacy worker closures whose artifacts have no independent registration before sealing a joint recovery point.

Use `RecoveryInventoryAssembly.SealAsync` to observe the protected writer and isolated restore separately. It verifies their PostgreSQL system, timeline, replay position, and enrolled schemas in read-only snapshots. It derives requirements from persisted Bifrost run, visit and result documents and from PostgreSQL migration state. Supply an `IRecoveryInventoryAssemblyAuthority` that verifies both external snapshot witnesses, resolves each exact component version, and enumerates complete application artifact domains with their catalog receipts. The two reference inventories must agree. The catalog streams the named versions and rejects incompatible timelines, missing versions or keys, changed bytes, and expired retention. The sealed horizon is limited by the shortest verified dependency retention.

The inventory also lists the published programs that the service needs: each program that a pointer of the service selects, and each program that a run of the service pins. Each requirement has the kind `PublishedProgram`, the tenant as its scope, and the SHA-256 of the stored bytes as its digest. Retain the exact bytes of each program. A retained copy with a changed byte fails verification, and a snapshot whose program bytes no longer match their key fails with `snapshot-program-invalid`.

The assembly verifies each stored result against its exact dispatch address, activation, and schema in the visit. It hashes the result bytes and compares that digest with the committed success receipt for the same work revision. An absent or conflicting receipt prevents sealing the point.

Use `FindLatestAsync` or the provider controller's `observe-catalog` operation to select a point at or before a requested timeline and LSN. Alarm on missing, stale or expiring points with `bifrost-recovery health` and protect the catalog independently.

The assembly fixture compares a protected database and physical restore against a separate PostgreSQL catalog. The deployment supplies its durable provider witnesses, real object and key storage, application reference readers and ingress reconciliation authority. Verify those adapters and the candidate worker credential fence before opening ingress. Record deployment-equivalent proof in [Bifrost #218](https://github.com/lvlup-sw/bifrost-legacy/issues/218).

## Managed PostgreSQL

Use the managed profile when a provider runs the WAL archive, the replicas and the failover. The protected profile above needs controls that a managed provider does not give: a named synchronous standby, an independent control cluster and an external controller that fences the former writer. A host takes one profile. A host that registers both fails at startup.

### What the managed profile does

- The writer epoch is one row in `bifrost_allocation.managed_epoch`, in the workload database. Every host of an installation follows that row.
- Each workload mutation locks the row `FOR SHARE` in its own transaction. The mutation commits only under its own epoch.
- Each check compares the server identity with the identity on the row: `inet_server_addr()`, `inet_server_port()`, the current WAL timeline, the system identifier when the role can read `pg_control_system()`, and an optional endpoint generation from the host. A physical standby has the same system identifier as its primary, so the timeline, which changes on each promotion, is the part that detects a failover that keeps the address. The system identifier is compared only when both the row and the host can read it. A provider that keeps the address and the timeline across a failover needs `EndpointGeneration`. A server in recovery refuses the mutation.
- When the identity changes, the host renews the epoch in process. It stops granting permits, drains the permits in flight for at most `DrainTimeout` (30 seconds by default), moves the epoch with compare-and-swap, and continues. The renewal waits for the epoch row lock at most `DrainTimeout`, then refuses. The whole renewal has a deadline of twice `DrainTimeout` plus 30 seconds, and a permit request that waits for a renewal is refused at the same bound. A flow that holds a permit and enters a nested one during a renewal waits the same bound, and its commit is then refused. A host that only follows an epoch that another host moved reads the row without a lock. The call that found the change is refused, and the caller retries under the new epoch. `RecoveryRuntimeSession.Epoch` follows the renewal, so a launch, stop or worker callback from the old epoch is refused. A launch from the old epoch loses its authority and is not started. A result that was accepted under the old epoch goes to review, as after a protected fence.
- After each epoch move, the host writes a high-water mark outside the database. When a database holds an epoch row below that mark, the host detects a restore. It moves the epoch past the mark and sets the restore mark on the row. The mark detects only a restore to a point before the last epoch move. Call `RecordRestoreAsync` after every restore that you start, and treat the automatic detection as a backstop.
- While the restore mark is set, each external send asks `IEffectDestinationObserver` for the state of the effect at its destination before the send goes out. `Applied` records the receipt and does not send. `ProvenNotApplied` for the current send revision releases the send under the original case identity. `Unknown`, or no observer, records `Unknown` on the effect case, which sends it to review.
- The trusted worker runner accepts a ledger on the workload cluster, in its own database, or on a second managed cluster.

### Provider guarantees

Set `ManagedRecoveryOptions` from the provider's own statement. The table shows the common providers on 2026-12-10. Check the provider's current documentation for your plan and region before you set the values.

| Provider and deployment | `Acknowledgment` | `AutomaticFailover` | Point-in-time recovery |
|---|---|---|---|
| Amazon RDS for PostgreSQL, Multi-AZ DB instance | `Synchronous` (one standby) | Yes | Up to 35 days |
| Amazon RDS for PostgreSQL, Multi-AZ DB cluster | `Synchronous` (semisynchronous: one reader acknowledges) | Yes | Up to 35 days |
| Amazon Aurora PostgreSQL | `Synchronous` (storage quorum across three zones) | Yes | Up to 35 days |
| Azure Database for PostgreSQL flexible server, high availability on | `Synchronous` | Yes | Up to 35 days |
| Google Cloud SQL for PostgreSQL, high availability on | `Synchronous` (regional disk) | Yes | Set by the log retention of the edition |
| Neon | `Synchronous` (safekeeper quorum) | Yes (a new compute attaches) | The project's history window |
| Supabase | `Unknown` (one primary; read replicas are asynchronous) | No | PITR add-on, 7, 14 or 28 days |
| PlanetScale for Postgres | `Unknown` until the provider states that a commit waits for a replica | Yes | The configured backup retention |
| A provider without high availability, or a single-zone instance | `Asynchronous` or `Unknown` | No | The provider's backup window |

Set `RequireLosslessFailover` only on a `Synchronous` provider. Startup refuses it with `Asynchronous` or `Unknown`.

### Setup

1. Migrate the allocator store to `20261204000027_ManagedRecovery` with the operator credential, as for any allocator migration.
2. Grant the workload role `SELECT`, `INSERT` and `UPDATE` on `bifrost_allocation.managed_epoch`. The managed profile needs no superuser, replication or `pg_monitor` role. Without `EXECUTE` on `pg_control_system()`, the host starts and records that the system identifier is unavailable.
3. Register the profile on every host of the installation, with the same `Installation`:

   ```csharp
   services.AddBifrostManagedRecovery(options =>
   {
       options.Installation = "delivery-production";
       options.Acknowledgment = ManagedCommitAcknowledgment.Synchronous;
       options.AutomaticFailover = true;
       options.RecoveryWindow = TimeSpan.FromDays(7);
       options.HighWater = sharedHighWater;
       options.RequireSharedHighWater = true;
       options.Observer = destinationObserver;
   });
   ```

4. Give the hosts one shared `IManagedRecoveryHighWater`, in the options or registered in the container, for example in the provider's object store. The default `FileManagedRecoveryHighWater` keeps one file per host, under `HighWaterDirectory`, so only a host that kept its file detects a restore.
5. Supply an `IEffectDestinationObserver`, in the options or registered in the container, for each destination that can look up an effect by its case identity. Without one, every send after a restore goes to review.
6. If the provider exposes an endpoint or failover generation, return it from `EndpointGeneration`. It detects a failover that keeps the address and port.

With `RequireSharedHighWater`, only a fresh installation can start with an empty independent store. A replacement refuses a missing or lower floor before it joins the database epoch. A higher floor still detects a restored database. The gate confirms a new epoch with the store before admitting work. It checks the independent floor again at admission, before external sends and when staging a workload receipt. A missing, lower or higher floor stops those operations until it matches the active workload epoch. If a write or its reply is lost, fence both generations and verify the independent record before retrying. Never reconstruct it from the workload database. Reconcile uncertain effects before clearing the restore mark.

### Restore

1. Keep every host and the ingress stopped.
2. Restore the database with the provider's point-in-time recovery, and point the hosts at it.
3. Before any host serves traffic, call `ManagedRecoveryRuntimeGate.RecordRestoreAsync` once, from an operator step that starts the gate and serves no work. A host that started on its own does not set the restore mark when the restored epoch row equals the high-water mark, so it could send a rewound effect without an observation. `RecordRestoreAsync` moves the epoch above the row, the high-water mark and the epoch of the host, and sets the restore mark. When the restore lost the installation row, it creates the row first. Check that `ReadRestoreMarkAsync` returns a time.
4. Start the hosts and open the ingress.
5. Work through the review cases that the observer could not resolve.
6. When every rewound effect is observed or reviewed, read the mark with `ReadRestoreMarkAsync` and pass it to `ClearRestoreAsync`. The call clears only that mark. If a later restore set a new mark, the call returns false and the new mark stays. Sends then go out without an observation.

### Guarantees that the managed profile does not give

- **No witnessed recovery drill.** The provider runs failover and restore. The profile cannot observe or record them as the protected drill does.
- **No fence of a former writer that the provider did not demote.** The profile relies on the provider to stop the old primary. A server that reports `pg_is_in_recovery()` is refused, but a split-brain writer that still answers as a primary is not detected.
- **No lossless failover on an asynchronous provider.** A failover can lose commits that the provider acknowledged. The epoch fences the work that follows, but it cannot bring lost commits back.
- **No independent journal of external sends.** A restore rewinds the effect journal with the rest of the database. The destination observer and review replace the protected profile's independent send journal.
- **No protected Quartz recovery fence.** `PostgresQuartzRecoveryFence` stays protected-only.
