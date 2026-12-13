# Bifrost Quartz

Register the Bifrost PostgreSQL schedule journal before calling `AddBifrostQuartzWake`. `MigrateBifrostWorkflowStorageAsync` applies the journal and allocation schemas before host startup. Provision the Quartz tables through the deployment migration owner, or enable `ProvisionQuartzSchema`: then the storage migration creates the schema named in `TablePrefix`, and Quartz creates its tables at start.

<!-- snippet: quartz-wake -->
```csharp
services.AddBifrostQuartzWake(options =>
{
    options.Service = "documents";
    options.ConnectionString = configuration.GetConnectionString("Workflows")!;
    options.WakeInterval = TimeSpan.FromSeconds(5);
});
```

With `DataSourceFactory`, leave `ConnectionString` empty: the factory's data source opens every connection. `ConfigureDataSource` builds the data source from `ConnectionString`, so it still needs one.

The adapter installs a clustered periodic wake job for the configured service. Use the same service identity and table prefix on every node. A node that starts with another wake interval reschedules the stored poll trigger, so the last node to start sets the interval. Each wake lets the Bifrost journal reconcile its due cursors and record occurrences. The journal owns calendar rules, missed occurrences, and duplicate suppression. Register scheduled delivery through the durable package to admit recorded occurrences.

For a compiled interval, `CadenceDefinition.Every(interval, jitter, minimumSpacing)` spreads the actual due times while keeping the nominal occurrence identities stable. The local and PostgreSQL journals apply the same rule. The fraction must be between zero and one. The minimum spacing must be positive and no longer than the interval.

An application calendar uses `CadenceDefinition.Custom(id, version, payloadJson, minimumSpacing)` with the UTC time zone. Register the exact version with `AddBifrostScheduleCadence` in each process that runs the schedule journal, including the Quartz wake host. The payload text and spacing are part of the compiled graph. Keep each version deterministic and free of external effects because a wake can replay after a rollback. An incompatible binding or an invalid next instant leaves the cursor and occurrence journal unchanged. Applications with the compiled schedule manifest can validate its required bindings with `WorkflowScheduleCadences.Validate` during startup.

## Schedule behavior

In-memory and PostgreSQL modes share one scheduling API. Quartz wakes the scheduler, and Bifrost admits due occurrences into the same bounded pools as on-demand jobs. Apps without schedules can skip Quartz.

- **Cadence.** Five-field cron (UTC by default), intervals, or one-shots.
- **Missed fires.** After missing 09:01–09:03, skip all three, coalesce to 09:03, or replay each in order (up to 100).
- **Full queues.** Delivery retries until its admission deadline by default, or rejects immediately when configured.
- **Tracking.** A manual trigger returns an occurrence ID; once admitted, the work ID tracks execution and receipt recovery.

The [scheduling sample](../../samples/Bifrost.RuntimeParity/README.md) exercises admission, replay, and full-pool rejection in memory and PostgreSQL.

## Recovery-protected scheduler

Provision the Quartz PostgreSQL tables in a dedicated schema on the independent recovery control database. Use the version of the table definitions that matches the Quartz package. Configure a schema-qualified prefix such as `workflow_wake.qrtz_`. The scheduler login needs `EXECUTE` on `pg_catalog.pg_control_system()` to verify its database. [Quartz PostgreSQL table definitions](https://github.com/quartznet/quartznet/blob/v4.8.1/database/tables/tables_postgres.sql)

Use a separate operator login to call `PostgresQuartzRecoveryFence.EnrollAsync` with the control gate, the schema prefix, and a fresh dedicated scheduler login for the issued epoch. The enrollment grants access to the scheduler tables and installs statement triggers over all scheduler tables. The login must have no role memberships, elevated privileges, or ownership of the scheduler schema. Keep the workload and recovery operator credentials separate from the scheduler login. Use the same issued `RecoveryRuntimeSession` for the Quartz host and its PostgreSQL schedule journal. Set `UseRecoveryFence = true` and leave schema provisioning to the operator.

The triggers check the authenticated PostgreSQL login and lock the recovery epoch row until the scheduler transaction ends. Pause waits for those transactions before closing the epoch to new scheduler writes. After an epoch change, issue a fresh login and enroll it before starting Quartz. The active recovering epoch can update scheduler metadata while the schedule journal admits writes only in reconciled scopes. Revoke former provider credentials and terminate former sessions through the external fencing authority before certifying handover. [PostgreSQL statement triggers](https://www.postgresql.org/docs/16/sql-createtrigger.html) · [Recovery qualification](https://github.com/lvlup-sw/bifrost-legacy/issues/218)

## Inspect a legacy Bifrost Quartz bridge

Use `LegacyQuartzBridgeReader` with a read-only PostgreSQL connection to the existing Bifrost Quartz database. Call `ReadAsync` with the original scheduler name. This replaces the read-side use of `QuartzScheduleRegistry.GetDeliveryStatusAsync` for the supported legacy schema. Each snapshot includes pending and rejected counts and the oldest pending timestamp. It also includes delivered and operator-reviewed counts and a bounded page of original occurrence IDs, request IDs, work IDs and retry diagnostics.

`Unknown` means the legacy schema or scheduler identity could not be confirmed, or an occurrence has inconsistent delivery markers. `Outstanding` means the source contains active schedules or unresolved occurrences. `NoOutstanding` means neither was observed in the named scheduler's snapshot. The resource owner must separately verify that legacy producers and relays are fenced and reconcile retained or archived admissions before authorizing handover. The reader issues no migration, delivery, or cleanup commands.

### Reconcile retained admissions

Use `LegacyQuartzAdmissionReader` with read-only connections to the original legacy inbox and bridge. Supply the owner-verified association between the original scheduler and the inbox pool, tenant, schedule and exact generation. The legacy inbox has no scheduler-name column. Page the original scheduled-source request IDs, work IDs and statuses. The reader compares any surviving outbox row to the inbox identity and admission deadline. It reports pending acknowledgements, conflicting identities, missing bounded outbox rows and unbounded inbox-only work.

Legacy Quartz removes the outbox row after acknowledging an unbounded receipt. Such an admission can still be running after the bridge reader reports `NoOutstanding`. The two readers observe separate snapshots. Before handover, independently fence former publishers and relays, verify all original generations and retained admissions, and resolve missing or inconsistent evidence. These readers leave rows and routing untouched.

## Close reviews and compact legacy payloads

Use `LegacyQuartzBridgeMaintenance` with a separately authorized legacy database connection and the original scheduler, tenant and pool. Pass a rejected occurrence from the reader and the authenticated operator's actor and reason to `CloseReviewAsync`. It retains the same decision on exact replay. A different decision, scope or occurrence identity cannot replace it.

`CompactAsync` previews by default. It returns a bounded list of original occurrence markers ordered by admission cutoff and row ID. An explicit write clears only the payload fields of eligible settled rows at or after their recorded cutoff. The original occurrence identity, review decision and work ID remain. Pending delivery, open or ambiguous reviews, future cutoffs and unbounded receipts stay retained. The legacy resource owner supplies the scope, database permissions and operational authorization. Legacy migration and writer handover remain separate operations.

## Compare a portable Bifrost schedule before handover

Use `PortableScheduleHandoverReader.CheckAsync` with a read-only connection to the original
`bifrost_v3_*` PostgreSQL schema. Supply its authorized runtime and schedule revision, the effective
source clock settings, and the exact target `WorkflowSchedule` prepared by the compiled deployment.
The check observes one source row and immutable definition together. Its result retains the original
generation, seed, wake revision, cursor, partial late scan, and current automatic occurrence ID when
available. It also shows the target's fresh initial due time so an operator can distinguish it from
the original next due time.

`EquivalentTiming` covers a verified zero-amplitude interval, one-shot, or supported UTC cron
calendar and its checked timing policies. The result leaves handler and input mapping, existing delivery and manual receipts, external
effects, and writer fencing with the source owner. For seeded intervals select the original seed with `PortableIntervalSeed`. For compatible non-UTC cron calendars select `PortableCronTransitions`. The UTC cron check requires the same five-field expression and anchor,
a source minimum spacing of at most one minute, and a cursor within 4,096 occurrences of the
anchor. Ongoing late scans, other cron zones, and registered cadence equivalence need additional
evidence. `NoSourceWake` preserves the observed lack of a wake for a finished or removed source.
The snapshot reader supports planning before a guarded transfer.

For delivery reconciliation, call `PortableScheduleDeliveryReader.ReadAsync` for each authorized
immutable source revision. The reader pages retained automatic and manual occurrences together with
compacted manual receipts. Each page observes the source journal, accepted or rejected pins, and
inbox receipts and work in one PostgreSQL snapshot. Pending journal state and a pinned admission are
reported separately because the inbox can admit work before the relay settles its occurrence.
The reader verifies the exact occurrence ID, scheduled-source receipt, work identity and original
deadline before reporting them as matched.

A later page can observe settlement or retention changes. The original scheduler can delete settled
automatic rows, and the remaining inbox hash alone cannot identify their schedule. Retained manual
receipts can also survive the inbox work and its receipt. Use the result to reconcile retained evidence
and record gaps. Physical publisher fencing, complete historical delivery, effects, and authorization
to switch traffic require independent evidence.

Use `PortableScheduleHandoverSnapshotReader.CaptureAsync` when the comparison and delivery
observations must agree at one source point. It reads the exact live timing, a bounded horizon of
retained immutable revisions, and current-revision deliveries from the beginning in one read-only
repeatable-read transaction. `Truncated` means the requested bound excluded revisions or deliveries.
Do not extend that snapshot with a later standalone delivery page. The revision horizon identifies
older retained revisions for separate reconciliation. A later capture can observe a new wake,
new deliveries, or retention after the first snapshot.

Definitive capacity and deadline rejections are checked against the original
`scheduled_admission_rejection` ledger. The reader compares the authored handler and payload,
delivery policy, original deadline, pin, and settlement while keeping command payloads within
PostgreSQL. It reports an unverified pin or contradictory input explicitly. The original ledger
cascades when its occurrence is removed, so an archived manual receipt can preserve the scheduler's
settlement without independently proving the earlier inbox rejection.

For an unfinished zero-amplitude interval scan, a timing check can return `LateRangeEvidence`.
It verifies that the stored cursor follows the last scanned slot and translates the source's
inclusive late cutoff to the native strict cutoff at the next microsecond. For replay, it lists
the original automatic occurrence IDs selected during the completed part of the scan. Those
IDs are lookup keys for reconciliation across the original generation. They do not attest that
the scheduler recorded or admitted the work. A valid partial scan remains unresolved for handover.


For a co-located source and destination, use `PortableScheduleHandoverInstaller.ApplyAsync` with the
destination PostgreSQL journal, the approved original revision and wake token, a decision ID and an
immutable reconciliation evidence ID. The transfer authority verifies the exact job/input mapping,
old ingress and destination fences, compacted deliveries, manual keys and outstanding effects for
every original revision. Keep the legacy journal and inbox available for historical receipt lookup.
A writer with the migration role needs permission to alter the four legacy schedule tables.

The installer holds source writer locks while it checks the final cursor and pending deliveries.
It installs the frozen cursor, original paused state and manual replay markers, retires the old
calendar, and applies PostgreSQL constraints to stale writer attempts in the journal transaction.
Repeated application of the same approved decision returns its original disposition as a duplicate.
Unknown timing, incomplete evidence, active old deliveries or an occupied target leave the transfer
unapplied. Cross-database handovers require independent durable fencing at each database.


Supply the complete original writer role inventory in `PreviousWriterRoles`. The installer checks
those PostgreSQL roles and their reachable memberships. A writer who can remove the source fence,
rewrite the destination tables or create replacement objects must have those capabilities withdrawn
before handover. The approval authority independently binds the database identity, the complete set
of credentials and their continued exclusion from privileged access. It accounts for external or
security-definer capabilities beyond PostgreSQL role and table grants. The bounded preview can be
truncated. During apply the installer checks all retained revisions and delivery pages under the
writer locks. Independent destination evidence covers rows already removed by compaction.


Bifrost 0.7.3 trims occurrence history across calendars in the caller’s settlement transaction. For each transferred calendar the installer adds a restrictive PostgreSQL SELECT policy so those original writers and their reachable roles skip the retired rows during cleanup. Independent history readers retain their previous visibility. A table with existing active policies keeps them. An unrestricted table receives a permissive baseline before row security is enabled. The installer refuses dormant policies, a source view filtered for the migration role, and former writers with reachable row-security bypass privileges.

When upgrading a database with a version-eight handover receipt, replay the original authorized transfer to install its cleanup policy before resuming the former scheduler. The receipt retains the original decision and the native calendar keeps its current revision.
