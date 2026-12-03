using System.Text.Json;

using Npgsql;

using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow;
using Strategos.Durable.Workflow.Recovery;
using Strategos.Durable.Workflow.Scheduling;
using Strategos.Execution;
using Strategos.Services;
using Strategos.Services.Scheduling;
using Strategos.Testing;

namespace Strategos.Durable.Tests;

[PostgresAllocatorTests.SkipIfNoAllocationDatabase]
public sealed class ScheduleJournalTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan Lease = TimeSpan.FromSeconds(1);
    private static readonly string Digest = new('a', 64);
    private static readonly VersionedKey Job = new("export", 1);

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
        await Assert.That(await ReadScalarAsync(source, "SELECT count(*) FROM strategos_schedule.occurrence WHERE id = $1", id))
            .IsEqualTo(0L);
        var other = new PostgresWorkflowScheduleJournal(source);
        int[] emitted = await Task.WhenAll(journal.ReconcileAsync(wake, now).AsTask(), other.ReconcileAsync(wake, now).AsTask());
        await Assert.That(emitted.Sum()).IsEqualTo(1);
        await Assert.That(await ReadScalarAsync(source, "SELECT count(*) FROM strategos_schedule.occurrence WHERE id = $1", id))
            .IsEqualTo(1L);

        var old = (await journal.ClaimAsync(spec.Scope.Service, now, Lease))!;
        await Assert.That(await other.ClaimAsync(spec.Scope.Service, now, Lease)).IsNull();
        var active = (await other.ClaimAsync(spec.Scope.Service, now + Lease, Lease))!;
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
        var nextClaim = (await other.ClaimAsync(spec.Scope.Service, now, Lease))!;
        await Assert.That(nextClaim.Occurrence.NominalAt).IsEqualTo(old.Occurrence.NominalAt);
        await Assert.That(nextClaim.Occurrence.Id).IsNotEqualTo(old.Occurrence.Id);
    }

    [Test]
    public async Task FullPoolAndInterruptedSettlementKeepTheOriginalScheduledReceiptIdentity()
    {
        await using var source = DataSource();
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var harness = new ExecutionHarness(now);
        var allocator = new PostgresAllocator();
        var journal = new PostgresWorkflowScheduleJournal(source, allocator, harness);
        await journal.InitializeAsync();
        var spec = ScheduleAt(now);
        await journal.RegisterAsync(spec);
        await journal.ReconcileAsync((await journal.ReadDueAsync(spec.Scope.Service, now, 1)).Single(), now);
        var route = new DurableJobRoute(Digest, Job, $"pool-{Guid.NewGuid():N}", new(1, 1));
        var payload = JsonSerializer.SerializeToElement("immutable input");

        await using var owner = await source.OpenConnectionAsync();
        var blocker = new AllocationRequest(spec.Scope.Tenant, "blocker", 1, Guid.NewGuid(), route.Pool, "busy", "{}", now.AddMinutes(5));
        await using (var seed = await owner.BeginTransactionAsync())
        {
            await allocator.SetGenerationAsync(seed, blocker.Tenant, blocker.Scope, 1);
            await allocator.RecordIntentAsync(seed, blocker);
            await Assert.That((await allocator.AdmitAsync(seed, blocker, route.Limits)).Status).IsEqualTo(AdmissionStatus.Accepted);
            await seed.CommitAsync();
        }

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
            await free.CommitAsync();
        }

        var retry = (await replacement.ClaimAsync(spec.Scope.Service, now + Lease, Lease))!;
        await Assert.That(retry.Occurrence.Id).IsEqualTo(id);
        await Assert.That(retry.Occurrence.AdmissionDeadline).IsEqualTo(original.Occurrence.AdmissionDeadline);
        await Assert.That(retry.Token).IsNotEqualTo(original.Token);
        await Assert.That(await journal.AdmitAsync(original, route, payload, now + Lease, Lease)).IsNull();
        var invocation = new Guid(Convert.FromHexString(id.AsSpan(0, 32)));
        var barrier = harness.StopAt(new(ExecutionTransaction.Admit, TransactionMoment.AfterWrite, invocation.ToString("N"), "scheduled-settlement"));
        var interrupted = replacement.AdmitAsync(retry, route, payload, now + Lease, Lease);
        await InterruptAsync(barrier, interrupted);
        await Assert.That(await ReadScalarAsync(source, "SELECT work_id FROM strategos_allocation.intent WHERE invocation_id = $1", invocation))
            .IsNull();
        await Assert.That(await ReadScalarAsync(source,
            "SELECT work_id FROM strategos_schedule.occurrence WHERE id = $1", id)).IsNull();

        var accepted = await replacement.AdmitAsync(retry, route, payload, now + Lease, Lease);
        await Assert.That(accepted?.Status).IsEqualTo(AdmissionStatus.Accepted);
        await Assert.That(await ReadScalarAsync(source, "SELECT work_id FROM strategos_schedule.occurrence WHERE id = $1", id))
            .IsEqualTo(accepted!.Value.Receipt!.WorkId);
        await Assert.That(await ReadScalarAsync(source,
            "SELECT operation_key FROM strategos_allocation.intent WHERE work_id = $1", accepted.Value.Receipt.WorkId)).IsEqualTo(id);
        await Assert.That(await replacement.AdmitAsync(retry, route, payload, now + Lease, Lease)).IsNull();
        await Assert.That(await replacement.ClaimAsync(spec.Scope.Service, now + Lease, Lease)).IsNull();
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
        await Assert.That(newRole!.Occurrence.GraphDigest).IsEqualTo(newer.GraphDigest);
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
        await using var control = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("STRATEGOS_RECOVERY_CONTROL_TEST_CONN")!);
        var gate = new PostgresRecoveryRuntimeGate(control, source, new ScheduleRevocationAuthority());
        var epoch = await gate.InitializeAsync($"schedule-{Guid.NewGuid():N}");
        var journal = new PostgresWorkflowScheduleJournal(source, recovery: new(gate, epoch));
        await journal.InitializeAsync();
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var spec = ScheduleAt(now);
        await journal.RegisterAsync(spec);
        var wake = (await journal.ReadDueAsync(spec.Scope.Service, now, 1)).Single();
        await journal.ReconcileAsync(wake, now);
        var claim = (await journal.ClaimAsync(spec.Scope.Service, now, Lease))!;
        var scope = PostgresWorkflowScheduleJournal.GetRecoveryScope(spec.Scope);
        var original = new Guid(Convert.FromHexString(claim.Occurrence.Id.AsSpan(0, 32)));
        var route = new DurableJobRoute(Digest, Job, $"pool-{Guid.NewGuid():N}", new(1, 1));
        var input = JsonSerializer.SerializeToElement("payload");

        await Assert.That((await gate.PauseClaimsAsync(epoch)).WritesSettled).IsTrue();
        await Assert.ThrowsAsync<RecoveryGateException>(() => journal.AdmitAsync(claim, route, input, now, Lease));
        await Assert.ThrowsAsync<RecoveryGateException>(() => journal.SettleAsync(claim, ScheduleSettlement.Delivered, now).AsTask());
        await Assert.ThrowsAsync<RecoveryGateException>(() => journal.ClaimAsync(spec.Scope.Service, now, Lease).AsTask());

        var restore = now.AddMinutes(-1);
        const string restorePoint = "schedule-fixture-point";
        var replacement = await gate.FenceAsync(new(epoch, "verified-fence", restorePoint, restore));
        await using var clock = control.CreateCommand("SELECT clock_timestamp()");
        var through = new DateTimeOffset((DateTime)(await clock.ExecuteScalarAsync())!);
        var restarted = new PostgresWorkflowScheduleJournal(source, recovery: new(gate, replacement));
        await Assert.ThrowsAsync<RecoveryGateException>(() => restarted.AdmitAsync(claim, route, input, now, Lease));
        var complete = new ScheduleReconciliation(new(replacement, scope, "verified-schedule", restorePoint, restore, through,
            [], [new("ingress", restore, through, true), new("workload", restore, through, true)], [], []));
        await Assert.That((await gate.ReconcileScopeAsync(replacement, scope, complete)).Cleared).IsTrue();

        await Assert.ThrowsAsync<RecoveryGateException>(() => journal.AdmitAsync(claim, route, input, now, Lease));
        await Assert.That((await restarted.AdmitAsync(claim, route, input, now, Lease))?.Status).IsEqualTo(AdmissionStatus.Accepted);
        await Assert.ThrowsAsync<RecoveryGateException>(() => restarted.ClaimAsync(spec.Scope.Service, now, Lease).AsTask());
        await using var permit = control.CreateCommand("""
            SELECT count(*) FROM strategos_recovery_control.permit WHERE installation = $1 AND epoch = $2
                AND tenant = $3 AND scope = $4 AND operation_id = $5 AND mutation = $6 AND disposition = 1
            """);
        permit.Parameters.AddWithValue(replacement.Installation);
        permit.Parameters.AddWithValue(replacement.Value);
        permit.Parameters.AddWithValue(scope.Tenant);
        permit.Parameters.AddWithValue(scope.Scope);
        permit.Parameters.AddWithValue(original);
        permit.Parameters.AddWithValue((short)RecoveryMutation.Claim);
        await Assert.That((long)(await permit.ExecuteScalarAsync())!).IsEqualTo(1L);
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

    private static NpgsqlDataSource DataSource() =>
        NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("STRATEGOS_ALLOCATION_TEST_CONN")!);

    private static async Task<object?> ReadScalarAsync(NpgsqlDataSource source, string sql, object parameter)
    {
        await using var command = source.CreateCommand(sql);
        command.Parameters.AddWithValue(parameter);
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
