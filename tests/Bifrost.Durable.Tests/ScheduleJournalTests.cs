using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Text.Json;

using Bifrost.Postgres;
using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution;
using Bifrost.Execution.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Scheduling;
using Bifrost.Testing;

namespace Bifrost.Durable.Tests;

[PostgresAllocatorTests.SkipIfNoAllocationDatabase]
public sealed partial class ScheduleJournalTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan Lease = TimeSpan.FromSeconds(1);
    private static readonly string Digest = new('a', 64);
    private static readonly VersionedKey Job = new("export", 1);

    // Simulate a committed workload transaction whose independent acknowledgement was lost.
    // Represent the restored snapshot for the other scope by removing its post-point registration and receipt.
    [Test]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    public async Task RecoveryQuarantinesAcknowledgedIngressMissingFromTheRestoredWorkload()
    {
        await using var source = DataSource();
        await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN")!);
        var gate = new PostgresRecoveryRuntimeGate(control, source, new ScheduleRevocationAuthority());
        var original = await gate.InitializeAsync($"schedule-receipts-{Guid.NewGuid():N}");
        var journal = new PostgresWorkflowScheduleJournal(source, recovery: new(gate, original));
        await journal.InitializeAsync();
        await using var clock = control.CreateCommand("SELECT clock_timestamp()");
        var restore = new DateTimeOffset((DateTime)(await clock.ExecuteScalarAsync())!);
        var retained = ScheduleAt(restore);
        var lost = ScheduleAt(restore);
        await Assert.That(await journal.RegisterAsync(retained)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
        await Assert.That(await journal.RegisterAsync(retained)).IsEqualTo(ScheduleRegistrationOutcome.Duplicate);
        await Assert.That(await journal.RegisterAsync(lost)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
        var retainedScope = PostgresWorkflowScheduleJournal.GetRecoveryScope(retained.Scope);
        var lostScope = PostgresWorkflowScheduleJournal.GetRecoveryScope(lost.Scope);

        await using (var unknown = control.CreateCommand("""
            UPDATE bifrost_recovery_control.permit SET disposition = 3
            WHERE installation = $1 AND scope = $2 AND mutation = 0 AND disposition = 1
            """))
        {
            PgParamBuilder.For(unknown.Parameters)
                .Text(original.Installation)
                .Text(retainedScope.Scope);
            await Assert.That(await unknown.ExecuteNonQueryAsync()).IsEqualTo(1);
        }

        await gate.PauseClaimsAsync(original);
        const string restorePoint = "schedule-ingress-restore-point";
        var current = await gate.FenceAsync(new(original, "verified-fence", restorePoint, restore));

        Guid lostPermit;
        Guid lostOperation;
        await using var restoredScope = await WorkflowConnectionScope.OpenAsync(source);
        var restored = restoredScope.Connection;
        await using (var rewind = await restored.BeginTransactionAsync())
        {
            await using var schedule = new NpgsqlCommand("DELETE FROM bifrost_schedule.schedule WHERE tenant = $1", restored, rewind);
            PgParamBuilder.For(schedule.Parameters).Text(lostScope.Tenant);
            await Assert.That(await schedule.ExecuteNonQueryAsync()).IsEqualTo(1);
            await using var receipt = new NpgsqlCommand("""
                DELETE FROM bifrost_allocation.ingress_receipt WHERE installation = $1 AND scope = $2
                RETURNING permit_id, operation_id
                """, restored, rewind);
            PgParamBuilder.For(receipt.Parameters)
                .Text(original.Installation)
                .Text(lostScope.Scope);
            await using (var row = await receipt.ExecuteReaderAsync())
            {
                await Assert.That(await row.ReadAsync()).IsTrue();
                lostPermit = row.GetGuid(0);
                lostOperation = row.GetGuid(1);
            }

            await FencedCommit.CommitOnceAsync(rewind);
        }

        var kept = await gate.ReconcileScopeAsync(current, retainedScope, await EvidenceAsync(retainedScope, "retained"));
        await Assert.That(kept.Cleared).IsTrue();
        await Assert.That((await gate.ReadUnsettledScopeAsync(current, retainedScope)).Count).IsEqualTo(0);

        var missing = await gate.ReconcileScopeAsync(current, lostScope, await EvidenceAsync(lostScope, "missing"));
        await Assert.That(missing.Cleared).IsFalse();
        await Assert.That(missing.Reasons).Contains("An acknowledged ingress permit has no exact receipt in the restored workload.");
        var claimed = new RecoveryMutationEvidence(lostOperation, "external-match-claim", RecoveryEvidenceDisposition.Applied,
            true, lostPermit, RecoveryMutation.Ingress);
        var claimedMatch = await gate.ReconcileScopeAsync(current, lostScope, await EvidenceAsync(lostScope, "claimed-match", claimed));
        await Assert.That(claimedMatch.Cleared).IsFalse();
        var replacement = new PostgresWorkflowScheduleJournal(source, recovery: new(gate, current));
        await Assert.ThrowsAsync<RecoveryGateException>(() => replacement.RegisterAsync(lost).AsTask());

        async Task<ScheduleReconciliation> EvidenceAsync(RecoveryScope scope, string id, params RecoveryMutationEvidence[] mutations)
        {
            var through = new DateTimeOffset((DateTime)(await clock.ExecuteScalarAsync())!);
            return new(new(current, scope, id, restorePoint, restore, through,
                [], [new("ingress", restore, through, true), new("workload", restore, through, true)], mutations, []));
        }
    }

    [Test]
    public async Task ManualRequestsReplayAfterRestartAndShareAtomicCalendarDelivery()
    {
        await using var source = DataSource();
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var harness = new ExecutionHarness(now);
        var journal = new PostgresWorkflowScheduleJournal(source, observer: harness);
        var replacement = new PostgresWorkflowScheduleJournal(source);
        await journal.InitializeAsync();
        await replacement.InitializeAsync();
        var spec = ScheduleAt(now);
        var scope = spec.Scope;
        await Assert.That((await journal.TriggerAsync(scope, new(1, 0), "request", now)).Outcome).IsEqualTo(ManualScheduleOutcome.Missing);
        await journal.RegisterAsync(spec);
        var initial = await journal.ReadScheduleAsync(scope);
        var id = ScheduleOccurrenceCalculator.ManualOccurrenceId(scope, "request");
        var barrier = harness.StopAt(new(ExecutionTransaction.Request, TransactionMoment.AfterWrite, id, "schedule-manual-occurrence"));
        var interrupted = journal.TriggerAsync(scope, new(1, 0), "request", now).AsTask();
        await InterruptAsync(barrier, interrupted);
        await Assert.That(await replacement.ReadOccurrenceAsync(scope, id)).IsNull();

        var triggers = await Task.WhenAll(journal.TriggerAsync(scope, new(1, 0), "request", now).AsTask(),
            replacement.TriggerAsync(scope, new(1, 0), "request", now).AsTask());
        await Assert.That(triggers.Count(trigger => trigger.Outcome == ManualScheduleOutcome.Accepted)).IsEqualTo(1);
        await Assert.That(triggers.Count(trigger => trigger.Outcome == ManualScheduleOutcome.Duplicate)).IsEqualTo(1);
        await Assert.That(triggers.All(trigger => trigger.OccurrenceId == id)).IsTrue();
        await Assert.That(((await replacement.ReadScheduleAsync(scope)) ?? throw new InvalidOperationException("Expected non-null value.")).NextAt).IsEqualTo((initial ?? throw new InvalidOperationException("Expected non-null value.")).NextAt);
        await Assert.That(await replacement.ReadOccurrenceAsync(scope with { Tenant = "other" }, id)).IsNull();
        await Assert.That(await journal.ReconcileAsync(initial.Wake ?? throw new InvalidOperationException("Expected non-null value."), now)).IsEqualTo(1);
        var calendarId = ScheduleOccurrenceCalculator.OccurrenceId(scope, 1, now);
        await Assert.That(calendarId).IsNotEqualTo(id);
        var receipt = TestValue.Required(await replacement.ReadOccurrenceAsync(scope, id));
        await Assert.That(receipt.Status).IsEqualTo(WorkflowOccurrenceStatus.Pending);
        await Assert.That(receipt.Occurrence.NominalAt).IsEqualTo(((await replacement.ReadOccurrenceAsync(scope, calendarId)) ?? throw new InvalidOperationException("Expected non-null value.")).Occurrence.NominalAt);

        var route = new DurableJobRoute(Digest, Job, $"pool-{Guid.NewGuid():N}", new() { Pool = 2, PerTenant = 2 });
        using var payload = JsonDocument.Parse("{}");
        for (var index = 0; index < 2; index++)
        {
            var claim = (await replacement.ClaimAsync(scope.Service, now, Lease)) ?? throw new InvalidOperationException("Expected non-null value.");
            var admitted = await replacement.AdmitAsync(claim, route, payload.RootElement, now, Lease)
                ?? throw new InvalidOperationException("The expected delivery lease did not settle.");
            await Assert.That(admitted.Status).IsEqualTo(AdmissionStatus.Accepted);
            var recorded = (await journal.ReadOccurrenceAsync(scope, claim.Occurrence.Id)) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(recorded.Status).IsEqualTo(WorkflowOccurrenceStatus.Delivered);
            await Assert.That(recorded.WorkId).IsEqualTo((admitted.Receipt ?? throw new InvalidOperationException("Expected non-null value.")).WorkId);
        }

        await replacement.RegisterAsync(spec with { Definition = spec.Definition with { Generation = 2 } });
        await Assert.That(await replacement.TriggerAsync(scope, new(1, 0), "request", now.AddSeconds(1)))
            .IsEqualTo(new ManualScheduleResult(ManualScheduleOutcome.Duplicate, id));
        await Assert.That((await replacement.TriggerAsync(scope, new(2, 0), "request", now)).Outcome).IsEqualTo(ManualScheduleOutcome.Conflict);
        await Assert.That((await replacement.TriggerAsync(scope, new(1, 0), "new-request", now)).Outcome).IsEqualTo(ManualScheduleOutcome.Conflict);
    }

    [Test]
    public async Task ConcurrentManualRequestsAcrossSchedulesShareTheServiceLimit()
    {
        await using var source = DataSource();
        var journal = new PostgresWorkflowScheduleJournal(source);
        await journal.InitializeAsync();
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var first = ScheduleAt(now);
        var second = first with { Scope = first.Scope with { Tenant = "second" } };
        await journal.RegisterAsync(first);
        await journal.RegisterAsync(second);
        var scopes = new[] { first.Scope, second.Scope };
        var results = await Task.WhenAll(Enumerable.Range(0, 8).Select(index =>
            new PostgresWorkflowScheduleJournal(source).TriggerAsync(scopes[index % 2], new(1, 0), $"request-{index}", now).AsTask()));
        await Assert.That(results.Count(result => result.Outcome == ManualScheduleOutcome.Accepted))
            .IsEqualTo(new WorkflowScheduleLimits().ManualSlotsPerService);
        await Assert.That(results.Count(result => result.Outcome == ManualScheduleOutcome.Capacity)).IsEqualTo(4);
        var accepted = Array.FindIndex(results, result => result.Outcome == ManualScheduleOutcome.Accepted);
        var refused = Array.FindIndex(results, result => result.Outcome == ManualScheduleOutcome.Capacity);
        await Assert.That((await journal.TriggerAsync(scopes[accepted % 2], new(1, 0), $"request-{accepted}", now)).Outcome)
            .IsEqualTo(ManualScheduleOutcome.Duplicate);
        var claim = (await journal.ClaimAsync(first.Scope.Service, now, Lease)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(await journal.SettleAsync(claim, ScheduleSettlement.Delivered, now)).IsTrue();
        await Assert.That((await journal.TriggerAsync(scopes[refused % 2], new(1, 0), $"request-{refused}", now)).Outcome)
            .IsEqualTo(ManualScheduleOutcome.Accepted);
    }

    [Test]
    public async Task TenantCalendarControlsFenceOldWakesAndPreserveRecordedOccurrences()
    {
        await using var source = DataSource();
        var journal = new PostgresWorkflowScheduleJournal(source);
        var replica = new PostgresWorkflowScheduleJournal(source);
        await journal.InitializeAsync();
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var original = ScheduleAt(now);
        var scope = original.Scope;
        var other = original with { Scope = scope with { Key = "after" }, Definition = original.Definition with { Key = "after" } };
        await journal.RegisterAsync(original);
        await journal.RegisterAsync(other);
        await journal.RegisterAsync(original with { Scope = scope with { Tenant = "other-tenant" } });
        var firstPage = await journal.ReadSchedulesAsync(scope.Service, scope.Tenant, limit: 1);
        await Assert.That(firstPage.Single().Schedule.Scope).IsEqualTo(other.Scope);
        var secondPage = await journal.ReadSchedulesAsync(scope.Service, scope.Tenant, afterKey: other.Scope.Key);
        await Assert.That(secondPage.Single().Schedule.Scope).IsEqualTo(scope);

        var staleWake = secondPage.Single().Wake ?? throw new InvalidOperationException("Expected non-null value.");
        var changes = await Task.WhenAll(journal.ChangeLifecycleAsync(scope, new(1, 0), ScheduleControl.Pause).AsTask(),
            replica.ChangeLifecycleAsync(scope, new(1, 0), ScheduleControl.Pause).AsTask());
        await Assert.That(changes.Count(change => change.Outcome == ScheduleControlOutcome.Updated)).IsEqualTo(1);
        await Assert.That(changes.Count(change => change.Outcome == ScheduleControlOutcome.Conflict)).IsEqualTo(1);
        var paused = (await replica.ReadScheduleAsync(scope)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(paused.Lifecycle).IsEqualTo(ScheduleLifecycle.Paused);
        await Assert.That(paused.NextAt).IsEqualTo(staleWake.DueAt);
        await Assert.That((await replica.ReadDueAsync(scope.Service, now, 10)).Any(wake => wake.Scope == scope)).IsFalse();
        var manual = await replica.TriggerAsync(scope, new(1, paused.Revision), "paused", now);
        await Assert.That(manual.Outcome).IsEqualTo(ManualScheduleOutcome.Accepted);
        var resumed = await journal.ChangeLifecycleAsync(scope, new(1, paused.Revision), ScheduleControl.Resume);
        await Assert.That(resumed.Outcome).IsEqualTo(ScheduleControlOutcome.Updated);
        var activeWake = (await journal.ReadDueAsync(scope.Service, now, 10)).Single(wake => wake.Scope == scope);
        await Assert.That(activeWake).IsEqualTo(TestValue.Required((resumed.State ?? throw new InvalidOperationException("Expected non-null value.")).Wake));
        await Assert.That(await journal.ReconcileAsync(staleWake, now)).IsEqualTo(0);
        await Assert.That((await replica.TriggerAsync(scope, new(1, resumed.State!.Revision), "paused", now)).Outcome)
            .IsEqualTo(ManualScheduleOutcome.Conflict);

        var removed = await replica.ChangeLifecycleAsync(scope, new(1, resumed.State!.Revision), ScheduleControl.Remove);
        await Assert.That(removed.Outcome).IsEqualTo(ScheduleControlOutcome.Updated);
        await Assert.That(await journal.ReadScheduleAsync(scope)).IsNull();
        await Assert.That((await journal.ReadSchedulesAsync(scope.Service, scope.Tenant)).Single().Schedule.Scope).IsEqualTo(other.Scope);
        await Assert.That(await journal.ReconcileAsync(activeWake, now)).IsEqualTo(0);
        await Assert.That((await journal.TriggerAsync(scope, new(1, TestValue.Required(removed.State).Revision), "new", now)).Outcome)
            .IsEqualTo(ManualScheduleOutcome.Missing);
        await Assert.That((await journal.TriggerAsync(scope, new(1, paused.Revision), "paused", now)).Outcome)
            .IsEqualTo(ManualScheduleOutcome.Duplicate);
        var pending = (await journal.ClaimAsync(scope.Service, now, Lease)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(pending.Occurrence.Id).IsEqualTo(manual.OccurrenceId ?? throw new InvalidOperationException("Expected non-null value."));
        await Assert.That(await replica.SettleAsync(pending, ScheduleSettlement.Delivered, now)).IsTrue();
        await Assert.That(((await journal.ReadOccurrenceAsync(scope, manual.OccurrenceId!)) ?? throw new InvalidOperationException("Expected non-null value.")).Status)
            .IsEqualTo(WorkflowOccurrenceStatus.Delivered);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ScheduleCapacitySeparatesRegistrationAndPendingTenantAndServiceLimits(bool durable)
    {
        await using var source = DataSource();
        var limits = new WorkflowScheduleLimits
        {
            SchedulesPerTenant = 2,
            SchedulesPerService = 3,
            PendingPerTenant = 1,
            PendingPerService = 2,
        };
        IWorkflowScheduleJournal journal;
        if (durable)
        {
            var postgres = new PostgresWorkflowScheduleJournal(source, allocator: null, observer: null, recovery: null, limits);
            await postgres.InitializeAsync();
            journal = postgres;
        }
        else
        {
            journal = new InMemoryWorkflowScheduleJournal(limits);
        }

        var operations = (IWorkflowScheduleOperations)journal;
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var original = ScheduleAt(now);
        var otherKey = At("also-due", original.Scope.Tenant);
        var tenantOverflow = At("tenant-overflow", original.Scope.Tenant);
        var secondTenant = At("second", "tenant-2");
        var serviceOverflow = At("service-overflow", "tenant-3");
        await Assert.That(await journal.RegisterAsync(original)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
        if (durable)
        {
            var mismatched = new PostgresWorkflowScheduleJournal(source);
            await Assert.ThrowsAsync<InvalidOperationException>(() => mismatched.RegisterAsync(otherKey).AsTask());
            await Assert.That(await operations.ReadScheduleAsync(otherKey.Scope)).IsNull();
        }

        await Assert.That(await journal.RegisterAsync(otherKey)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
        await Assert.That(await journal.RegisterAsync(tenantOverflow)).IsEqualTo(ScheduleRegistrationOutcome.Capacity);
        var registrations = await Task.WhenAll(journal.RegisterAsync(secondTenant).AsTask(), journal.RegisterAsync(serviceOverflow).AsTask());
        await Assert.That(registrations.Count(result => result == ScheduleRegistrationOutcome.Registered)).IsEqualTo(1);
        await Assert.That(registrations.Count(result => result == ScheduleRegistrationOutcome.Capacity)).IsEqualTo(1);
        var admittedTenant = registrations[0] == ScheduleRegistrationOutcome.Registered ? secondTenant : serviceOverflow;
        var rejectedTenant = registrations[0] == ScheduleRegistrationOutcome.Registered ? serviceOverflow : secondTenant;

        var manual = await operations.TriggerAsync(original.Scope, new(1, 0), "manual", now);
        await Assert.That(manual.Outcome).IsEqualTo(ManualScheduleOutcome.Accepted);
        await Assert.That((await operations.TriggerAsync(otherKey.Scope, new(1, 0), "tenant-full", now)).Outcome)
            .IsEqualTo(ManualScheduleOutcome.Capacity);
        var wake = (await journal.ReadDueAsync(original.Scope.Service, now, 10)).Single(item => item.Scope == otherKey.Scope);
        await Assert.That(await journal.ReconcileAsync(wake, now)).IsEqualTo(1);
        await Assert.That(await journal.ReconcileAsync(wake, now)).IsEqualTo(0);
        var throttled = ScheduleOccurrenceCalculator.OccurrenceId(otherKey.Scope, 1, now);
        await Assert.That(((await operations.ReadOccurrenceAsync(otherKey.Scope, throttled)) ?? throw new InvalidOperationException("Expected non-null value.")).Status)
            .IsEqualTo(WorkflowOccurrenceStatus.Throttled);
        await Assert.That((await operations.TriggerAsync(admittedTenant.Scope, new(1, 0), "other-tenant", now)).Outcome)
            .IsEqualTo(ManualScheduleOutcome.Accepted);

        await Assert.That((await operations.ChangeLifecycleAsync(original.Scope, new(1, 0), ScheduleControl.Remove)).Outcome)
            .IsEqualTo(ScheduleControlOutcome.Updated);
        await Assert.That(await journal.RegisterAsync(rejectedTenant)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
        await Assert.That((await operations.TriggerAsync(rejectedTenant.Scope, new(1, 0), "service-full", now)).Outcome)
            .IsEqualTo(ManualScheduleOutcome.Capacity);
        var claim = (await journal.ClaimAsync(original.Scope.Service, now, Lease)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(await journal.SettleAsync(claim, ScheduleSettlement.Delivered, now)).IsTrue();
        await Assert.That((await operations.TriggerAsync(rejectedTenant.Scope, new(1, 0), "service-full", now)).Outcome)
            .IsEqualTo(ManualScheduleOutcome.Accepted);

        WorkflowSchedule At(string key, string tenant) => original with
        {
            Scope = original.Scope with { Key = key, Tenant = tenant },
            Definition = original.Definition with { Key = key },
        };
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ReplacingACalendarRequiresItsExactVersionAndRetainsItsPause(bool durable)
    {
        await using var source = DataSource();
        IWorkflowScheduleJournal journal;
        if (durable)
        {
            var postgres = new PostgresWorkflowScheduleJournal(source);
            await postgres.InitializeAsync();
            journal = postgres;
        }
        else
        {
            journal = new InMemoryWorkflowScheduleJournal();
        }

        var operations = (IWorkflowScheduleOperations)journal;
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var original = ScheduleAt(now);
        var replacement = original with
        {
            Anchor = now,
            Definition = original.Definition with { Generation = 2, Cadence = CadenceDefinition.Once(now.AddMinutes(5)) },
        };
        var alternative = replacement with { Definition = replacement.Definition with { Cadence = CadenceDefinition.Once(now.AddMinutes(6)) } };
        await Assert.That(await operations.ReplaceAsync(new(1, 0), replacement)).IsEqualTo(ScheduleRegistrationOutcome.Missing);
        await Assert.That(await journal.RegisterAsync(original)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
        var manual = await operations.TriggerAsync(original.Scope, new(1, 0), "before-update", now);
        var staleWake = ((await operations.ReadScheduleAsync(original.Scope)) ?? throw new InvalidOperationException("Expected non-null value.")).Wake ?? throw new InvalidOperationException("Expected non-null value.");
        var paused = await operations.ChangeLifecycleAsync(original.Scope, new(1, 0), ScheduleControl.Pause);
        await Assert.That(await operations.ReplaceAsync(new(1, 0), replacement)).IsEqualTo(ScheduleRegistrationOutcome.Conflict);

        var version = new ScheduleVersion(1, (paused.State ?? throw new InvalidOperationException("Expected non-null value.")).Revision);
        var updates = await Task.WhenAll(operations.ReplaceAsync(version, replacement).AsTask(),
            operations.ReplaceAsync(version, alternative).AsTask());
        await Assert.That(updates.Count(update => update == ScheduleRegistrationOutcome.Registered)).IsEqualTo(1);
        await Assert.That(updates.Count(update => update == ScheduleRegistrationOutcome.Conflict)).IsEqualTo(1);
        var updated = (await operations.ReadScheduleAsync(original.Scope)) ?? throw new InvalidOperationException("Expected non-null value.");
        var selected = updates[0] == ScheduleRegistrationOutcome.Registered ? replacement : alternative;
        await Assert.That(updated.Schedule.Definition.Generation).IsEqualTo(2);
        await Assert.That(updated.Lifecycle).IsEqualTo(ScheduleLifecycle.Paused);
        await Assert.That(updated.NextAt).IsEqualTo(selected.Definition.Cadence.At ?? throw new InvalidOperationException("Expected non-null value."));
        await Assert.That(updated.Wake).IsNull();
        await Assert.That(await journal.ReconcileAsync(staleWake, now)).IsEqualTo(0);
        var oldReceipt = (await operations.ReadOccurrenceAsync(original.Scope, manual.OccurrenceId ?? throw new InvalidOperationException("Expected non-null value."))) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(oldReceipt.Status).IsEqualTo(WorkflowOccurrenceStatus.Superseded);
        await Assert.That((await operations.TriggerAsync(original.Scope, new(1, 0), "before-update", now)).Outcome)
            .IsEqualTo(ManualScheduleOutcome.Duplicate);
        await Assert.That((await operations.ChangeLifecycleAsync(original.Scope, new(2, updated.Revision), ScheduleControl.Resume)).Outcome)
            .IsEqualTo(ScheduleControlOutcome.Updated);
    }

    [Test]
    public async Task SimultaneousDuplicateWakesAndAbortedCursorWriteEmitOneOccurrence()
    {
        await using var source = DataSource();
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var harness = new ExecutionHarness(now);
        var journal = new PostgresWorkflowScheduleJournal(source, observer: harness);
        await journal.InitializeAsync();
        var spec = ScheduleAt(now);
        await Assert.That(await journal.RegisterAsync(spec)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
        await Assert.That(await journal.RegisterAsync(spec)).IsEqualTo(ScheduleRegistrationOutcome.Duplicate);
        await Assert.That(await journal.RegisterAsync(spec with { AdmissionWindow = TimeSpan.FromMinutes(2) }))
            .IsEqualTo(ScheduleRegistrationOutcome.Conflict);

        var wake = (await journal.ReadDueAsync(spec.Scope.Service, now, 1)).Single();
        var id = ScheduleOccurrenceCalculator.OccurrenceId(wake.Scope, wake.Generation, wake.DueAt);
        var barrier = harness.StopAt(new(ExecutionTransaction.Request, TransactionMoment.AfterWrite, id, "schedule-occurrences"));
        var interrupted = journal.ReconcileAsync(wake, now).AsTask();
        await InterruptAsync(barrier, interrupted);
        await Assert.That(await ReadScalarAsync(source, "SELECT count(*) FROM bifrost_schedule.occurrence WHERE id = $1", id))
            .IsEqualTo(0L);
        var other = new PostgresWorkflowScheduleJournal(source);
        int[] emitted = await Task.WhenAll(journal.ReconcileAsync(wake, now).AsTask(), other.ReconcileAsync(wake, now).AsTask());
        await Assert.That(emitted.Sum()).IsEqualTo(1);
        await Assert.That(await ReadScalarAsync(source, "SELECT count(*) FROM bifrost_schedule.occurrence WHERE id = $1", id))
            .IsEqualTo(1L);

        var old = (await journal.ClaimAsync(spec.Scope.Service, now, Lease)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(await other.ClaimAsync(spec.Scope.Service, now, Lease)).IsNull();
        var active = (await other.ClaimAsync(spec.Scope.Service, now + Lease, Lease)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(active.Occurrence.Id).IsEqualTo(old.Occurrence.Id);
        await Assert.That(active.Occurrence.AdmissionDeadline).IsEqualTo(old.Occurrence.AdmissionDeadline);
        await Assert.That(active.Token).IsNotEqualTo(old.Token);
        await Assert.That(await journal.SettleAsync(old, ScheduleSettlement.Delivered, now + Lease)).IsFalse();

        var replacement = spec with { Definition = spec.Definition with { Generation = 2 } };
        await Assert.That(await other.RegisterAsync(replacement)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
        await Assert.That(await journal.SettleAsync(active, ScheduleSettlement.Delivered, now + Lease)).IsFalse();
        await Assert.That(await journal.ReconcileAsync(wake, now)).IsEqualTo(0);
        var next = (await other.ReadDueAsync(spec.Scope.Service, now, 1)).Single();
        await Assert.That(await other.ReconcileAsync(next, now)).IsEqualTo(1);
        var nextClaim = TestValue.Required(await other.ClaimAsync(spec.Scope.Service, now, Lease));
        await Assert.That(nextClaim.Occurrence.NominalAt).IsEqualTo(old.Occurrence.NominalAt);
        await Assert.That(nextClaim.Occurrence.Id).IsNotEqualTo(old.Occurrence.Id);
    }

    // Pause after the allocation and occurrence have both been written, before either can commit.
    // A separate retention connection cannot prune work out of their atomic handoff.
    [Test]
    [NotInParallel]
    public async Task FullPoolAndInterruptedSettlementKeepTheOriginalScheduledReceiptIdentity()
    {
        await using var source = DataSource();
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var harness = new ExecutionHarness(now);
        var allocator = new PostgresAllocator();
        var journal = new PostgresWorkflowScheduleJournal(source, allocator, harness);
        var settlements = new ConcurrentQueue<(long Count, KeyValuePair<string, object?>[] Tags)>();
        var latencies = new ConcurrentQueue<double>();
        using var listener = new MeterListener
        {
            InstrumentPublished = static (instrument, owner) =>
            {
                if (instrument.Meter.Name == "Bifrost.Dispatch.PostgreSql" && instrument.Name is
                    "bifrost.scheduling.settlements" or "bifrost.scheduling.nominal_to_delivery")
                {
                    owner.EnableMeasurementEvents(instrument);
                }
            },
        };
        listener.SetMeasurementEventCallback<long>((_, count, tags, _) => settlements.Enqueue((count, tags.ToArray())));
        listener.SetMeasurementEventCallback<double>((_, seconds, _, _) => latencies.Enqueue(seconds));
        listener.Start();
        await journal.InitializeAsync();
        var spec = ScheduleAt(now);
        await journal.RegisterAsync(spec);
        await journal.ReconcileAsync((await journal.ReadDueAsync(spec.Scope.Service, now, 1)).Single(), now);
        var route = new DurableJobRoute(Digest, Job, $"pool-{Guid.NewGuid():N}", new() { Pool = 1, PerTenant = 1 });
        var payload = JsonSerializer.SerializeToElement("immutable input");

        await using var ownerScope = await WorkflowConnectionScope.OpenAsync(source);
        var owner = ownerScope.Connection;
        var blocker = new AllocationRequest(spec.Scope.Tenant, "blocker", 1, Guid.NewGuid(), route.Pool, "busy", "{}", now.AddMinutes(5));
        await using (var seed = await owner.BeginTransactionAsync())
        {
            await allocator.SetGenerationAsync(seed, blocker.Tenant, blocker.Scope, 1);
            await allocator.RecordIntentAsync(seed, blocker);
            await Assert.That((await allocator.AdmitAsync(seed, blocker, route.Limits)).Status).IsEqualTo(AdmissionStatus.Accepted);
            await FencedCommit.CommitOnceAsync(seed);
        }

        var rejectOnFull = ScheduleAt(now) with { RejectOnFull = true };
        await Assert.That(await journal.RegisterAsync(rejectOnFull)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
        await Assert.That(await journal.RegisterAsync(rejectOnFull with { RejectOnFull = false }))
            .IsEqualTo(ScheduleRegistrationOutcome.Conflict);
        var manual = await journal.TriggerAsync(rejectOnFull.Scope, new(1, 0), "while-full", now);
        var rejected = (await journal.ClaimAsync(rejectOnFull.Scope.Service, now, Lease))!;
        await Assert.That(rejected.Occurrence.Id).IsEqualTo(manual.OccurrenceId!);
        await Assert.That((await journal.AdmitAsync(rejected, route, payload, now, Lease))!.Value.Status)
            .IsEqualTo(AdmissionStatus.Full);
        var refused = (await journal.ReadOccurrenceAsync(rejectOnFull.Scope, manual.OccurrenceId!))!;
        await Assert.That(refused.Status).IsEqualTo(WorkflowOccurrenceStatus.Rejected);
        await Assert.That(refused.Reason).IsEqualTo("Full");
        await Assert.That(refused.WorkId).IsNull();
        await Assert.That(await journal.ClaimAsync(rejectOnFull.Scope.Service, now + Lease, Lease)).IsNull();

        var original = (await journal.ClaimAsync(spec.Scope.Service, now, Lease))!;
        var id = original.Occurrence.Id;
        var full = await journal.AdmitAsync(original, route, payload, now, Lease);
        await Assert.That(full?.Status).IsEqualTo(AdmissionStatus.Full);
        var replacement = new PostgresWorkflowScheduleJournal(source, allocator, harness);
        await Assert.That(await replacement.ClaimAsync(spec.Scope.Service, now, Lease)).IsNull();
        await using (var free = await owner.BeginTransactionAsync())
        {
            var receipt = await allocator.FindReceiptAsync(free, blocker.Tenant, blocker.Scope, blocker.Pool, blocker.OperationKey);
            await allocator.DecideAsync(free, blocker.Tenant, receipt!.WorkId,
                new(Guid.NewGuid(), 0, "operator", "free capacity", new(AllocationOutcomeKind.Cancelled, Reason: "free capacity")));
            await FencedCommit.CommitOnceAsync(free);
        }

        var retry = (await replacement.ClaimAsync(spec.Scope.Service, now + Lease, Lease))!;
        await Assert.That(retry.Occurrence.Id).IsEqualTo(id);
        await Assert.That(retry.Occurrence.AdmissionDeadline).IsEqualTo(original.Occurrence.AdmissionDeadline);
        await Assert.That(retry.Token).IsNotEqualTo(original.Token);
        await Assert.That(await journal.AdmitAsync(original, route, payload, now + Lease, Lease)).IsNull();
        var invocation = new Guid(Convert.FromHexString(id.AsSpan(0, 32)));
        var barrier = harness.StopAt(new(ExecutionTransaction.Admit, TransactionMoment.AfterWrite, invocation.ToString("N"), "scheduled-settlement"));
        var interrupted = replacement.AdmitAsync(retry, route, payload, now + Lease, Lease);
        try
        {
            await barrier.Reached.WaitAsync(Timeout);
            await using var sweep = await owner.BeginTransactionAsync();
            var eligible = await allocator.PreviewReceiptPruningAsync(sweep, spec.Scope.Tenant, route.Pool, 100);
            foreach (var candidate in eligible)
                await allocator.PruneReceiptAsync(sweep, spec.Scope.Tenant, candidate);
            await FencedCommit.CommitOnceAsync(sweep);
            await Assert.That(await ReadScalarAsync(source, "SELECT work_id FROM bifrost_allocation.intent WHERE invocation_id = $1", invocation)).IsNull();
            var retained = await journal.ReadOccurrenceAsync(spec.Scope, id);
            await Assert.That(retained!.Status).IsEqualTo(WorkflowOccurrenceStatus.Pending);
            await Assert.That(retained.WorkId).IsNull();
        }
        finally
        {
            barrier.Interrupt();
        }

        await InterruptAsync(barrier, interrupted);
        await Assert.That(await ReadScalarAsync(source, "SELECT work_id FROM bifrost_allocation.intent WHERE invocation_id = $1", invocation))
            .IsNull();
        await Assert.That(await ReadScalarAsync(source,
            "SELECT work_id FROM bifrost_schedule.occurrence WHERE id = $1", id)).IsNull();

        await Assert.That(settlements.Sum(item => item.Count)).IsEqualTo(2L);
        await Assert.That(latencies).IsEmpty();

        var accepted = await replacement.AdmitAsync(retry, route, payload, now + Lease, Lease);
        await Assert.That(accepted?.Status).IsEqualTo(AdmissionStatus.Accepted);
        await Assert.That(await ReadScalarAsync(source, "SELECT work_id FROM bifrost_schedule.occurrence WHERE id = $1", id))
            .IsEqualTo(accepted!.Value.Receipt!.WorkId);
        await Assert.That(await ReadScalarAsync(source,
            "SELECT operation_key FROM bifrost_allocation.intent WHERE work_id = $1", accepted.Value.Receipt.WorkId)).IsEqualTo(id);
        await Assert.That(await replacement.AdmitAsync(retry, route, payload, now + Lease, Lease)).IsNull();
        await Assert.That(await replacement.ClaimAsync(spec.Scope.Service, now + Lease, Lease)).IsNull();

        await Assert.That(settlements.Sum(item => item.Count)).IsEqualTo(3L);
        await Assert.That(settlements.SelectMany(item => item.Tags).Select(tag => tag.Key)).IsEquivalentTo(
            new[] { "outcome", "outcome", "outcome" });
        await Assert.That(settlements.SelectMany(item => item.Tags).Select(tag => tag.Value?.ToString() ?? string.Empty)).IsEquivalentTo(
            new[] { "Rejected", "Pending", "Delivered" });
        await Assert.That(latencies.ToArray()).IsEquivalentTo(new[] { Lease.TotalSeconds });
    }

    [Test]
    public async Task ADispatcherForAnOlderGraphCannotTakeANewerOccurrence()
    {
        await using var source = DataSource();
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var original = ScheduleAt(now);
        var previous = new PostgresWorkflowScheduleJournal(source);
        await previous.InitializeAsync();
        await previous.RegisterAsync(original);
        var newer = original with { GraphDigest = new('b', 64), Definition = original.Definition with { Generation = 2 } };
        await previous.RegisterAsync(newer);
        await previous.ReconcileAsync((await previous.ReadDueAsync(newer.Scope.Service, now, 1)).Single(), now);
        var priorRole = await previous.ClaimCompatibleAsync(newer.Scope.Service, [original.GraphDigest], now, Lease);
        await Assert.That(priorRole).IsNull();

        var replacement = new PostgresWorkflowScheduleJournal(source);
        var newRole = await replacement.ClaimCompatibleAsync(newer.Scope.Service, [newer.GraphDigest], now, Lease);
        await Assert.That((newRole ?? throw new InvalidOperationException("Expected non-null value.")).Occurrence.GraphDigest).IsEqualTo(newer.GraphDigest);
        await Assert.That(newRole.Occurrence.Generation).IsEqualTo(2L);
        await Assert.That(newRole.Occurrence.Id)
            .IsEqualTo(ScheduleOccurrenceCalculator.OccurrenceId(newer.Scope, newer.Definition.Generation, now));
    }

    [Test]
    [Arguments(MissedOccurrencePolicy.Skip, "5")]
    [Arguments(MissedOccurrencePolicy.Coalesce, "4,5")]
    [Arguments(MissedOccurrencePolicy.Replay, "1,2,5")]
    public async Task PostgresJournalMatchesTheLocalMissedIntervalVector(MissedOccurrencePolicy policy, string expected)
    {
        await using var source = DataSource();
        var journal = new PostgresWorkflowScheduleJournal(source);
        await journal.InitializeAsync();
        var anchor = DateTimeOffset.UnixEpoch;
        var initial = ScheduleAt(anchor);
        var schedule = initial with
        {
            Anchor = anchor,
            MissedAfter = TimeSpan.Zero,
            Definition = initial.Definition with
            {
                Cadence = CadenceDefinition.Every(TimeSpan.FromSeconds(1)),
                Missed = policy,
                ReplayLimit = policy == MissedOccurrencePolicy.Replay ? 2 : null,
            },
        };
        var now = anchor.AddSeconds(5);
        await journal.RegisterAsync(schedule);
        var wake = (await journal.ReadDueAsync(schedule.Scope.Service, now, 1)).Single();
        await journal.ReconcileAsync(wake, now);
        var payload = new List<int>();
        while (await journal.ClaimAsync(schedule.Scope.Service, now, Lease) is { } claim)
        {
            payload.Add((int)(claim.Occurrence.NominalAt - anchor).TotalSeconds);
            await journal.SettleAsync(claim, ScheduleSettlement.Delivered, now);
        }

        await Assert.That(string.Join(',', payload)).IsEqualTo(expected);
    }

    [Test]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    public async Task ProtectedDeliveryFencesAnOldEpochAndKeepsTheExactScheduleScope()
    {
        await using var source = DataSource();
        await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN") ?? throw new InvalidOperationException("Expected non-null value."));
        var gate = new PostgresRecoveryRuntimeGate(control, source, new ScheduleRevocationAuthority());
        var epoch = await gate.InitializeAsync($"schedule-{Guid.NewGuid():N}");
        var journal = new PostgresWorkflowScheduleJournal(source, recovery: new(gate, epoch));
        await journal.InitializeAsync();
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var spec = ScheduleAt(now);
        await journal.RegisterAsync(spec);
        var wake = (await journal.ReadDueAsync(spec.Scope.Service, now, 1)).Single();
        await journal.ReconcileAsync(wake, now);
        var claim = (await journal.ClaimAsync(spec.Scope.Service, now, Lease)) ?? throw new InvalidOperationException("Expected non-null value.");
        var scope = PostgresWorkflowScheduleJournal.GetRecoveryScope(spec.Scope);
        var original = new Guid(Convert.FromHexString(claim.Occurrence.Id.AsSpan(0, 32)));
        var route = new DurableJobRoute(Digest, Job, $"pool-{Guid.NewGuid():N}", new() { Pool = 1, PerTenant = 1 });
        var input = JsonSerializer.SerializeToElement("payload");

        await Assert.That((await gate.PauseClaimsAsync(epoch)).WritesSettled).IsTrue();
        await Assert.ThrowsAsync<RecoveryGateException>(() => journal.AdmitAsync(claim, route, input, now, Lease));
        await Assert.ThrowsAsync<RecoveryGateException>(() => journal.SettleAsync(claim, ScheduleSettlement.Delivered, now).AsTask());
        await Assert.ThrowsAsync<RecoveryGateException>(() => journal.ClaimAsync(spec.Scope.Service, now + Lease, Lease).AsTask());

        var restore = now.AddMinutes(-1);
        const string restorePoint = "schedule-fixture-point";
        var replacement = await gate.FenceAsync(new(epoch, "verified-fence", restorePoint, restore));
        await using var clock = control.CreateCommand("SELECT clock_timestamp()");
        var through = new DateTimeOffset((DateTime)((await clock.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value.")));
        var restarted = new PostgresWorkflowScheduleJournal(source, recovery: new(gate, replacement));
        await Assert.ThrowsAsync<RecoveryGateException>(() => restarted.AdmitAsync(claim, route, input, now, Lease));
        var complete = new ScheduleReconciliation(new(replacement, scope, "verified-schedule", restorePoint, restore, through,
            [], [new("ingress", restore, through, true), new("workload", restore, through, true)], [], []));
        await Assert.That((await gate.ReconcileScopeAsync(replacement, scope, complete)).Cleared).IsTrue();

        await Assert.ThrowsAsync<RecoveryGateException>(() => journal.AdmitAsync(claim, route, input, now, Lease));
        await Assert.That((await restarted.AdmitAsync(claim, route, input, now, Lease))?.Status).IsEqualTo(AdmissionStatus.Accepted);
        await Assert.That(await restarted.ClaimAsync(spec.Scope.Service, now, Lease)).IsNull();
        await using var permit = control.CreateCommand("""
            SELECT count(*) FROM bifrost_recovery_control.permit WHERE installation = $1 AND epoch = $2
                AND tenant = $3 AND scope = $4 AND operation_id = $5 AND mutation = $6 AND disposition = 1
            """);
        PgParamBuilder.For(permit.Parameters)
            .Text(replacement.Installation)
            .BigInt(replacement.Value)
            .Text(scope.Tenant)
            .Text(scope.Scope)
            .Uuid(original)
            .SmallInt((short)RecoveryMutation.Claim);
        await Assert.That((long)((await permit.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."))).IsEqualTo(1L);
    }

    [Test]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    public async Task ProtectedWakeBatchContinuesPastAnEntireQuarantinedPage()
    {
        await using var source = DataSource();
        await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN") ?? throw new InvalidOperationException("Expected non-null value."));
        var gate = new PostgresRecoveryRuntimeGate(control, source, new ScheduleRevocationAuthority());
        var original = await gate.InitializeAsync($"scope-waker-{Guid.NewGuid():N}");
        var limits = new WorkflowScheduleLimits { SchedulesPerTenant = 68 };
        var first = new PostgresWorkflowScheduleJournal(source, allocator: null, observer: null, new(gate, original), limits);
        await first.InitializeAsync();

        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var seed = ScheduleAt(now);
        var blocked = Enumerable.Range(0, 66).Select(index => Fixture($"blocked-{index:D3}")).ToArray();
        var cleared = new[] { Fixture("cleared-first"), Fixture("cleared-second") };
        foreach (var schedule in blocked.Concat(cleared))
        {
            await Assert.That(await first.RegisterAsync(schedule)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
        }

        await gate.PauseClaimsAsync(original);
        var restore = now.AddMinutes(-1);
        const string restorePoint = "waker-fixture-point";
        var current = await gate.FenceAsync(new(original, "verified-fence", restorePoint, restore));
        await using var clock = control.CreateCommand("SELECT clock_timestamp()");
        var through = new DateTimeOffset((DateTime)((await clock.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value.")));
        foreach (var schedule in cleared)
        {
            var scope = PostgresWorkflowScheduleJournal.GetRecoveryScope(schedule.Scope);
            var complete = new ScheduleReconciliation(new(current, scope, schedule.Scope.Key, restorePoint, restore, through,
                [], [new("ingress", restore, through, true), new("workload", restore, through, true)], [], []));
            await Assert.That((await gate.ReconcileScopeAsync(current, scope, complete)).Cleared).IsTrue();
        }

        var replacement = new PostgresWorkflowScheduleJournal(source, allocator: null, observer: null, new(gate, current), limits);
        var runner = new WorkflowScheduleRunner(replacement, new ExecutionHarness(now).Clock);
        var oldRunner = new WorkflowScheduleRunner(first, new ExecutionHarness(now).Clock);
        await Assert.ThrowsAsync<RecoveryGateException>(() => oldRunner.WakeDueAsync(seed.Scope.Service, 1).AsTask());
        await Assert.That(await runner.WakeDueAsync(seed.Scope.Service, 1)).IsEqualTo(1);
        var firstClaim = (await replacement.ClaimAsync(seed.Scope.Service, now, Lease)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(firstClaim.Occurrence.Scope).IsEqualTo(cleared[0].Scope);
        await Assert.That(await replacement.SettleAsync(firstClaim, ScheduleSettlement.Delivered, now)).IsTrue();
        await Assert.That(await replacement.ClaimAsync(seed.Scope.Service, now, Lease)).IsNull();

        await Assert.That(await runner.WakeDueAsync(seed.Scope.Service, 1)).IsEqualTo(1);
        var secondClaim = TestValue.Required(await replacement.ClaimAsync(seed.Scope.Service, now, Lease));
        await Assert.That(secondClaim.Occurrence.Scope).IsEqualTo(cleared[1].Scope);
        await Assert.That(await runner.WakeDueAsync(seed.Scope.Service, 1)).IsEqualTo(0);
        var untouched = await replacement.ReadDueAsync(seed.Scope.Service, now, 100);
        await Assert.That(untouched.Select(wake => wake.Scope)).IsEquivalentTo(blocked.Select(schedule => schedule.Scope));
        await Assert.That(await ReadScalarAsync(source, """
            SELECT count(*) FROM bifrost_schedule.occurrence
            WHERE service = $1 AND schedule_key LIKE 'blocked-%'
            """, seed.Scope.Service)).IsEqualTo(0L);

        WorkflowSchedule Fixture(string key) => seed with
        {
            Scope = seed.Scope with { Key = key },
            Definition = seed.Definition with { Key = key },
        };
    }

    [Test]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    public async Task ProtectedPollerPagesPastQuarantinedClaimsAndExpirations()
    {
        await using var source = DataSource();
        await using var control = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN") ?? throw new InvalidOperationException("Expected non-null value."));
        var gate = new PostgresRecoveryRuntimeGate(control, source, new ScheduleRevocationAuthority());
        var original = await gate.InitializeAsync($"scope-poller-{Guid.NewGuid():N}");
        var limits = new WorkflowScheduleLimits { PendingPerTenant = 162 };
        var first = new PostgresWorkflowScheduleJournal(source, allocator: null, observer: null, new(gate, original), limits);
        await first.InitializeAsync();
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var seed = ScheduleAt(now);
        var blockedClaim = Fixture("blocked-claim", TimeSpan.FromMinutes(5), recurring: true);
        var blockedExpiry = Fixture("blocked-expiry", Lease, recurring: true);
        var clearedClaim = Fixture("cleared-claim", TimeSpan.FromMinutes(5), recurring: false);
        var clearedExpiry = Fixture("cleared-expiry", Lease, recurring: false);
        foreach (var schedule in new[] { blockedClaim, blockedExpiry, clearedClaim, clearedExpiry })
        {
            await first.RegisterAsync(schedule);
        }

        var wakes = await first.ReadDueAsync(seed.Scope.Service, now, 4);
        foreach (var wake in wakes)
        {
            var count = await first.ReconcileAsync(wake, now);
            await Assert.That(count).IsEqualTo(wake.Scope.Key.StartsWith("blocked", StringComparison.Ordinal) ? 80 : 1);
        }

        await gate.PauseClaimsAsync(original);
        var restore = now.AddMinutes(-1);
        const string restorePoint = "poller-fixture-point";
        var current = await gate.FenceAsync(new(original, "verified-fence", restorePoint, restore));
        await using var clock = control.CreateCommand("SELECT clock_timestamp()");
        var through = new DateTimeOffset((DateTime)((await clock.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value.")));
        foreach (var schedule in new[] { clearedClaim, clearedExpiry })
        {
            var scope = PostgresWorkflowScheduleJournal.GetRecoveryScope(schedule.Scope);
            var complete = new ScheduleReconciliation(new(current, scope, schedule.Scope.Key, restorePoint, restore, through,
                [], [new("ingress", restore, through, true), new("workload", restore, through, true)], [], []));
            await Assert.That((await gate.ReconcileScopeAsync(current, scope, complete)).Cleared).IsTrue();
        }

        var pollAt = now + Lease + Lease;
        var replacement = new PostgresWorkflowScheduleJournal(source, allocator: null, observer: null, new(gate, current), limits);
        await Assert.ThrowsAsync<RecoveryGateException>(() => first.ClaimAsync(seed.Scope.Service, pollAt, Lease).AsTask());
        var results = await Task.WhenAll(
            replacement.ClaimCompatibleAsync(seed.Scope.Service, [Digest], pollAt, Lease).AsTask(),
            replacement.ClaimCompatibleAsync(seed.Scope.Service, [Digest], pollAt, Lease).AsTask());
        var claim = results.OfType<ScheduleDeliveryClaim>().Single();
        await Assert.That(claim.Occurrence.Scope).IsEqualTo(clearedClaim.Scope);
        var expiredId = ScheduleOccurrenceCalculator.OccurrenceId(clearedExpiry.Scope, 1, now);
        await Assert.That(await ReadScalarAsync(source, "SELECT disposition FROM bifrost_schedule.occurrence WHERE id = $1", expiredId))
            .IsEqualTo((short)2);
        await Assert.That(await ReadScalarAsync(source, """
            SELECT count(*) FROM bifrost_schedule.occurrence
            WHERE service = $1 AND schedule_key LIKE 'blocked-%' AND disposition = 0 AND lease_token IS NULL
            """, seed.Scope.Service)).IsEqualTo(160L);
        await using var permits = control.CreateCommand("""
            SELECT scope, operation_id, mutation FROM bifrost_recovery_control.permit
            WHERE installation = $1 AND epoch = $2 AND disposition = 1 ORDER BY mutation
            """);
        PgParamBuilder.For(permits.Parameters)
            .Text(current.Installation)
            .BigInt(current.Value);
        await using var rows = await permits.ExecuteReaderAsync();
        foreach (var (schedule, id, mutation) in new[]
        {
            (clearedClaim, claim.Occurrence.Id, RecoveryMutation.Claim), (clearedExpiry, expiredId, RecoveryMutation.WorkflowWrite),
        })
        {
            await Assert.That(await rows.ReadAsync()).IsTrue();
            await Assert.That(rows.GetString(0)).IsEqualTo(PostgresWorkflowScheduleJournal.GetRecoveryScope(schedule.Scope).Scope);
            await Assert.That(rows.GetGuid(1)).IsEqualTo(new Guid(Convert.FromHexString(id.AsSpan(0, 32))));
            await Assert.That(rows.GetInt16(2)).IsEqualTo((short)mutation);
        }

        await Assert.That(await rows.ReadAsync()).IsFalse();

        WorkflowSchedule Fixture(string key, TimeSpan window, bool recurring) => seed with
        {
            Scope = seed.Scope with { Key = key },
            Anchor = now.AddSeconds(-80),
            AdmissionWindow = window,
            MissedAfter = TimeSpan.Zero,
            Definition = seed.Definition with
            {
                Key = key,
                Cadence = recurring ? CadenceDefinition.Every(TimeSpan.FromSeconds(1)) : CadenceDefinition.Once(now),
                Missed = recurring ? MissedOccurrencePolicy.Replay : MissedOccurrencePolicy.Skip,
                ReplayLimit = recurring ? 80 : null,
            },
        };
    }

    private sealed class ScheduleRevocationAuthority : IRecoveryFenceAuthority
    {
        public ValueTask<bool> VerifyRevocationAsync(RecoveryFenceEvidence evidence, CancellationToken cancellationToken) =>
            ValueTask.FromResult(evidence.EvidenceId == "verified-fence");
    }

    private sealed class ScheduleReconciliation(RecoveryScopeEvidence evidence) : IRecoveryReconciliationAuthority
    {
        public ValueTask<RecoveryScopeEvidence> ReadScopeAsync(RecoveryEpoch epoch, RecoveryScope scope,
            CancellationToken cancellationToken) => ValueTask.FromResult(evidence);
    }

    private static WorkflowSchedule ScheduleAt(DateTimeOffset now) =>
        new(new($"svc-{Guid.NewGuid():N}", $"tenant-{Guid.NewGuid():N}", "once"),
            new("once", 1, Job, CadenceDefinition.Once(now), "UTC", MissedOccurrencePolicy.Skip, null,
                new("project", [PlatformSchemas.Occurrence], "job-input")),
            Digest, now.AddMinutes(-1), TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(5));

    private static string AllocationConnectionString => Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN") ?? throw new InvalidOperationException("Expected non-null value.");

    private static NpgsqlDataSource DataSource() => BifrostNpgsqlDataSourceDefaults.CreatePooled(AllocationConnectionString);

    private static async Task<object?> ReadScalarAsync(NpgsqlDataSource source, string sql, object parameter)
    {
        await using var command = source.CreateCommand(sql);
        PgParamBuilder.For(command.Parameters).Dynamic(parameter);
        var value = await command.ExecuteScalarAsync();
        return value is DBNull ? null : value;
    }

    private static async Task InterruptAsync(CheckpointBarrier barrier, Task work)
    {
        try
        {
            if (ReferenceEquals(await Task.WhenAny(barrier.Reached, work).WaitAsync(Timeout), work))
            {
                await work.WaitAsync(Timeout);
                throw new InvalidOperationException("The role never reached the requested transaction fault point.");
            }
        }
        finally
        {
            barrier.Interrupt();
        }

        var interrupted = await Assert.ThrowsAsync<CheckpointInterruptedException>(() => work.WaitAsync(Timeout));
        await Assert.That(interrupted).IsNotNull();
    }
}
