using Microsoft.Extensions.DependencyInjection;
using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Services.Compilation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public Task BatchCommitsTwoOutcomesAndTheirFairReplacementsInOneTransaction() => VerifyCompletionBatchAsync(null);

    [Test]
    [PostgresAllocatorTests.RequiresCrashDriver]
    public Task InterruptedCompletionBatchRecoversBothSlotsAfterDatabaseRestart() =>
        VerifyCompletionBatchAsync(Environment.GetEnvironmentVariable("BIFROST_GRANT_CRASH_SIGNALS"));

    private static async Task VerifyCompletionBatchAsync(string? crashSignals)
    {
        var barrier = new CompletionBarrier(crashSignals);
        var service = Compile();
        var role = Fixture.Check(RoleArtifacts.Requirements(service.Dispatcher));
        await using var fixture = await Fixture.StartAsync(service: service, allocationLimits: new() { Pool = 2, PerTenant = 2 }, pending: new() { Pool = 8, PerTenant = 8 },
            transactionObserver: barrier, configureProducer: services =>
            {
                services.AddSingleton(role);
                services.AddSingleton<DurableCompletionBatch>();
                services.AddSingleton<DurableCapacityWakes>();
            });

        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var work = new List<Guid>();
        var finish = new List<Func<Task<OutcomeResult>>>();
        for (int i = 0; i < 2; i++)
        {
            var visit = await fixture.StageDispatchAsync(fixture.NewRun(), Json(i), inputs);
            var receipt = (await fixture.Dispatcher.DispatchNextAsync(new(visit.Address), null, default)).Receipt ?? throw new InvalidOperationException("Expected non-null value.");
            var lease = (await fixture.ClaimAsync(visit.Run.Tenant, receipt.WorkId)) ?? throw new InvalidOperationException("Expected non-null value.");
            work.Add(receipt.WorkId);
            finish.Add(() => fixture.Writer.CompleteAsync(visit.Address, receipt.WorkId, lease.LeaseId,
                new(AllocationOutcomeKind.Succeeded), new(Schema, Json(1))));
        }

        var replacements = new List<Guid>();
        for (int i = 0; i < 2; i++)
        {
            var visit = await fixture.StageDispatchAsync(fixture.NewRun(), Json(i + 2), inputs);
            replacements.Add(visit.InvocationId);
        }

        var first = finish[0]();
        await barrier.Started.Task.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(10)));
        var second = finish[1]();
        barrier.Continue.TrySetResult();
        if (crashSignals is not null)
        {
            bool uncertain = false;
            try
            {
                await Task.WhenAll(first, second);
            }
            catch (WorkflowCommitUncertainException)
            {
                uncertain = true;
            }

            await Assert.That(uncertain).IsTrue();
            var rolledBack = await fixture.ExecuteEffectFixtureSqlAsync("""
                SELECT count(*)=4 FROM bifrost_allocation.intent WHERE
                    (work_id=ANY($1) AND outcome_kind IS NULL AND lease_id IS NOT NULL) OR
                    (invocation_id=ANY($2) AND work_id IS NULL)
                """, work.ToArray(), replacements.ToArray());
            await Assert.That(rolledBack is true).IsTrue();
            barrier.ResetForReplay();
            first = finish[0]();
            await barrier.Started.Task.WaitAsync(TestTiming.Deadline(TimeSpan.FromSeconds(10)));
            second = finish[1]();
            barrier.Continue.TrySetResult();
        }

        foreach (var result in await Task.WhenAll(first, second))
            await Assert.That(result.Status).IsEqualTo(OutcomeStatus.Applied);
        var singleCommit = await fixture.ExecuteEffectFixtureSqlAsync("""
            SELECT count(*)=4 AND count(DISTINCT xmin::text)=1 FROM bifrost_allocation.intent
            WHERE (work_id=ANY($1) AND outcome_kind IS NOT NULL)
                OR (invocation_id=ANY($2) AND work_id IS NOT NULL AND outcome_kind IS NULL)
            """, work.ToArray(), replacements.ToArray());
        await Assert.That(singleCommit is true).IsTrue();
    }

    private sealed class CompletionBarrier(string? crashSignals) : ITransactionObserver
    {
        internal TaskCompletionSource Started { get; private set; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Continue { get; private set; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void ResetForReplay()
        {
            this.Started = new(TaskCreationOptions.RunContinuationsAsynchronously);
            this.Continue = new(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        public async ValueTask ReachAsync(TransactionCheckpoint checkpoint, CancellationToken cancellationToken = default)
        {
            if (crashSignals is not null && checkpoint.Transaction == ExecutionTransaction.Outcome &&
                checkpoint.Moment == TransactionMoment.BeforeCommit && !File.Exists(Path.Combine(crashSignals, "restarted")))
            {
                await File.WriteAllTextAsync(Path.Combine(crashSignals, "ready"), "staged outcomes and replacements", cancellationToken);
                using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                timeout.CancelAfter(TimeSpan.FromMinutes(1));
                await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                    _ => Task.FromResult(File.Exists(Path.Combine(crashSignals, "restarted"))),
                    TimeSpan.FromMinutes(1),
                    timeout.Token);
            }

            if (checkpoint.Transaction == ExecutionTransaction.Outcome && checkpoint.Moment == TransactionMoment.BeforeBegin)
            {
                this.Started.TrySetResult();
                await this.Continue.Task.WaitAsync(TimeSpan.FromSeconds(10), cancellationToken);
            }
        }
    }

    [Test]
    public async Task CombinedGrantAndLeaseRefillUsesTheWinningActivationAndRollsBackTogether()
    {
        string pool = "combined-" + Guid.NewGuid().ToString("N");
        var service = Compile(keyed: true, relaxed: true);
        var role = Fixture.Check(RoleArtifacts.Requirements(service.Dispatcher));
        var slot = new SupervisorRefillSlot { Duration = TimeSpan.FromMinutes(1), Pools = [pool] };
        await using var fixture = await Fixture.StartAsync(service: service, physicalPool: pool, pending: new() { Pool = 8, PerTenant = 8 },
            allocationLimits: new() { Pool = 1, PerTenant = 1, FairnessKey = new() { Pending = 8, Concurrency = 1 }, RelaxedPriority = new(4, 4) },
            fairnessKey: value => value.ToString(), configureProducer: services =>
            {
                services.AddSingleton(role);
                services.AddSingleton(slot);
                services.AddSingleton<DurableCapacityWakes>();
                services.AddSingleton<DurableCompletionBatch>();
            });
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var first = await fixture.StageDispatchAsync(fixture.NewRun(), Json(0), inputs);
        var second = await fixture.StageDispatchAsync(fixture.NewRun(), Json(1), inputs);
        var duration = TimeSpan.FromMinutes(1);
        await Assert.That(await fixture.Dispatcher.GrantAndClaimAsync(pool, [role with { ActivationId = "other" }], duration, default)).IsNull();
        fixture.Fault.Cut(ExecutionTransaction.Admit);
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Dispatcher.GrantAndClaimAsync(pool, [role], duration, default));
        await Assert.That(await fixture.FindReceiptAsync(first)).IsNull();
        var claim = (await fixture.Dispatcher.GrantAndClaimAsync(pool, [role], duration, default)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(claim.Address).IsEqualTo(first.Address);
        await Assert.That(await fixture.ClaimAsync(first.Run.Tenant, claim.WorkId)).IsNull();
        await Assert.That(await fixture.Dispatcher.GrantAndClaimAsync(pool, [role], duration, default)).IsNull();
        slot.ReleasingWork = claim.WorkId;
        fixture.Fault.Cut(ExecutionTransaction.Outcome, "capacity-refill");
        Task<OutcomeResult> Complete() => fixture.Writer.CompleteAsync(first.Address, claim.WorkId, claim.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(1)));
        await Assert.ThrowsAsync<FixtureFault>(Complete);
        await Assert.That(await fixture.FindOutcomeAsync(first.Run.Tenant, claim.WorkId, 1)).IsNull();
        await Assert.That(slot.Replacement).IsNull();
        await Assert.That(await fixture.FindReceiptAsync(second)).IsNull();
        await Assert.That((await Complete()).Status).IsEqualTo(OutcomeStatus.Applied);
        await Assert.That(TestValue.Required(slot.Replacement).Address).IsEqualTo(second.Address);
        await Assert.That(await fixture.ClaimAsync(second.Run.Tenant, slot.Replacement.WorkId)).IsNull();
        await Assert.That(await fixture.FindReceiptAsync(second)).IsNotNull();
        await Assert.That((await Complete()).Status).IsEqualTo(OutcomeStatus.Duplicate);
    }

    [Test]
    public async Task OutOfOrderWakeCommitsWinnerAndSourceRetryTogether()
    {
        await using var fixture = await Fixture.StartAsync(pending: new() { Pool = 4, PerTenant = 4 }, allocationLimits: new() { Pool = 1, PerTenant = 1 });
        var input = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var winner = await fixture.StageDispatchAsync(fixture.NewRun("tenant-a"), Json(0), input);
        var source = await fixture.StageDispatchAsync(fixture.NewRun("tenant-b"), Json(1), input);
        var wake = new DurableAdmissionMessage(source.Address);
        fixture.Fault.Cut(ExecutionTransaction.Admit);
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Dispatcher.DispatchNextAsync(wake, null, default));
        await Assert.That(await fixture.FindReceiptAsync(winner)).IsNull();
        await Assert.That(((await fixture.ReadVisitAsync(source.InvocationId)) ?? throw new InvalidOperationException("Expected non-null value.")).WakeToken).IsNull();

        var result = await fixture.Dispatcher.DispatchNextAsync(wake, null, default);
        await Assert.That(result.Status).IsEqualTo(AdmissionStatus.Full);
        await Assert.That(result.Receipt).IsNull();
        var linked = ((await fixture.ReadVisitAsync(winner.InvocationId)) ?? throw new InvalidOperationException("Expected non-null value.")).Visit.WorkId;
        await Assert.That(linked).IsEqualTo(TestValue.Required(await fixture.FindReceiptAsync(winner)).WorkId);
        var retry = TestValue.Required(await fixture.ReadVisitAsync(source.InvocationId));
        await Assert.That(retry.WakeToken).IsNotNull();
        await fixture.Dispatcher.DispatchNextAsync(wake, null, default);
        await Assert.That(TestValue.Required(await fixture.ReadVisitAsync(source.InvocationId)).WakeToken).IsEqualTo(retry.WakeToken);
        await Assert.That(await fixture.FindReceiptAsync(source)).IsNull();
        await Assert.That(TestValue.Required((await fixture.Dispatcher.AdmitAsync(new(winner.Address))).Receipt).WorkId).IsEqualTo(TestValue.Required(linked));
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task OnlyCapacityRetriesCanBeServedByAnotherWake(bool paused)
    {
        await using var fixture = await Fixture.StartAsync(pending: new() { Pool = 4, PerTenant = 4 }, allocationLimits: new() { Pool = 1, PerTenant = 1 },
            configureProducer: services => services.AddSingleton<DurableCapacityWakes>());
        var window = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var active = await fixture.StageDispatchAsync(fixture.NewRun(), Json(0), window);
        var work = (await fixture.Dispatcher.DispatchNextAsync(new(active.Address), null, default)).Receipt ?? throw new InvalidOperationException("Expected non-null value.");
        var waiting = await fixture.StageDispatchAsync(fixture.NewRun(), Json(1), window);
        var source = await fixture.StageDispatchAsync(fixture.NewRun(), Json(2), window);
        var first = paused
            ? await fixture.Dispatcher.DeferAdmissionAsync(new(waiting.Address), TimeSpan.FromMinutes(1))
            : await fixture.Dispatcher.DispatchNextAsync(new(waiting.Address), null, default);
        await Assert.That(first.Status).IsEqualTo(AdmissionStatus.Full);
        await Assert.That(((await fixture.ReadVisitAsync(waiting.InvocationId)) ?? throw new InvalidOperationException("Expected non-null value.")).CapacityRetry).IsEqualTo(!paused);
        var lease = (await fixture.ClaimAsync(active.Run.Tenant, work.WorkId)) ?? throw new InvalidOperationException("Expected non-null value.");
        fixture.Fault.Cut(ExecutionTransaction.Outcome, "capacity-wake");
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Writer.CompleteAsync(active.Address, work.WorkId, lease.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(1))));
        await Assert.That(await fixture.FindOutcomeAsync(active.Run.Tenant, work.WorkId, 1)).IsNull();
        var release = new DurableAdmissionMessage(active.Address) { ReleasedWorkId = work.WorkId };
        await Assert.That((await fixture.Dispatcher.DispatchNextAsync(release, null, default)).Status)
            .IsEqualTo(AdmissionStatus.UnknownInvocation);

        await fixture.Writer.CompleteAsync(active.Address, work.WorkId, lease.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(1)));
        var otherWake = await fixture.Dispatcher.DispatchNextAsync(release, null, default);
        await Assert.That(otherWake.Receipt?.InvocationId).IsEqualTo(paused ? (Guid?)null : waiting.InvocationId);
        await fixture.Dispatcher.DispatchNextAsync(release, null, default);
        await Assert.That(await fixture.FindReceiptAsync(waiting) is not null).IsEqualTo(!paused);
        await Assert.That(await fixture.FindReceiptAsync(source)).IsNull();
    }

    [Test]
    public async Task CommittedReleasesRefillDifferentSlotsAfterRetriesChange()
    {
        await using var fixture = await Fixture.StartAsync(pending: new() { Pool = 8, PerTenant = 8 }, allocationLimits: new() { Pool = 2, PerTenant = 2 },
            configureProducer: services => services.AddSingleton<DurableCapacityWakes>());
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var releases = new List<DurableAdmissionMessage>();
        var completed = new List<Func<Task>>();
        for (int i = 0; i < 2; i++)
        {
            var active = await fixture.StageDispatchAsync(fixture.NewRun(), Json(i), inputs);
            var work = (await fixture.Dispatcher.DispatchNextAsync(new(active.Address), null, default)).Receipt ?? throw new InvalidOperationException("Expected non-null value.");
            var lease = (await fixture.ClaimAsync(active.Run.Tenant, work.WorkId)) ?? throw new InvalidOperationException("Expected non-null value.");
            completed.Add(() => fixture.Writer.CompleteAsync(active.Address, work.WorkId, lease.LeaseId,
                new(AllocationOutcomeKind.Succeeded), new(Schema, Json(1))));
            releases.Add(new(active.Address) { ReleasedWorkId = work.WorkId });
        }

        var waiting = new List<Guid>();
        for (int i = 0; i < 3; i++)
        {
            var intent = await fixture.StageDispatchAsync(fixture.NewRun(), Json(i + 2), inputs);
            await Assert.That((await fixture.Dispatcher.DispatchNextAsync(new(intent.Address), null, default)).Status)
                .IsEqualTo(AdmissionStatus.Full);
            waiting.Add(intent.InvocationId);
        }

        await Task.WhenAll(completed.Select(finish => finish()));
        fixture.Fault.Cut(ExecutionTransaction.Admit, "workflow-link");
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Dispatcher.DispatchNextAsync(releases[0], null, default));
        var first = await fixture.Dispatcher.DispatchNextAsync(releases[0], null, default);
        var second = await fixture.Dispatcher.DispatchNextAsync(releases[1], null, default);
        await Assert.That(TestValue.Required(first.Receipt).InvocationId).IsEqualTo(waiting[0]);
        await Assert.That(TestValue.Required(second.Receipt).InvocationId).IsEqualTo(waiting[1]);
        await Assert.That((await fixture.Dispatcher.DispatchNextAsync(releases[0], null, default)).Status).IsEqualTo(AdmissionStatus.Full);
        await Assert.That(((await fixture.ReadVisitAsync(waiting[2])) ?? throw new InvalidOperationException("Expected non-null value.")).Visit.WorkId).IsNull();
    }

    [Test]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    public async Task GrantNextCommitsClaimPermitForTheActualWinner()
    {
        await using var workload = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value."));
        await using var control = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("BIFROST_RECOVERY_CONTROL_TEST_CONN") ?? throw new InvalidOperationException("Expected non-null value."));
        var gate = new PostgresRecoveryRuntimeGate(control, workload, new EffectRevocationAuthority());
        var epoch = await gate.InitializeAsync($"grant-next-{Guid.NewGuid():N}");
        await using var fixture = await Fixture.StartAsync(pending: new() { Pool = 4, PerTenant = 4 }, allocationLimits: new() { Pool = 1, PerTenant = 1 }, recovery: new(gate, epoch));
        var input = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var winner = await fixture.StageDispatchAsync(fixture.NewRun("tenant-a"), Json(0), input);
        var source = await fixture.StageDispatchAsync(fixture.NewRun("tenant-b"), Json(1), input);
        await fixture.Dispatcher.DispatchNextAsync(new(source.Address), null, default);
        foreach (var intent in new[] { winner, source })
        {
            await using var query = control.CreateCommand("""
                SELECT id FROM bifrost_recovery_control.permit WHERE installation=$1 AND tenant=$2 AND scope=$3
                    AND operation_id=$4 AND mutation=$5 AND workload_receipt AND disposition=1
                """);
            query.Parameters.AddWithValue(epoch.Installation);
            query.Parameters.AddWithValue(intent.Run.Tenant);
            query.Parameters.AddWithValue(intent.Run.Scope);
            query.Parameters.AddWithValue(intent.InvocationId);
            query.Parameters.AddWithValue((short)RecoveryMutation.Claim);
            var permit = (Guid)((await query.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
            await using var receipt = workload.CreateCommand("""
                SELECT operation_id FROM bifrost_allocation.workload_receipt WHERE permit_id=$1 AND tenant=$2 AND scope=$3 AND mutation=$4
                """);
            receipt.Parameters.AddWithValue(permit);
            receipt.Parameters.AddWithValue(intent.Run.Tenant);
            receipt.Parameters.AddWithValue(intent.Run.Scope);
            receipt.Parameters.AddWithValue((short)RecoveryMutation.Claim);
            await Assert.That(await receipt.ExecuteScalarAsync()).IsEqualTo(intent.InvocationId);
        }

        await Assert.That(await fixture.FindReceiptAsync(winner)).IsNotNull();
        await Assert.That(await fixture.FindReceiptAsync(source)).IsNull();
    }
}
