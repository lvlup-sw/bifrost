using Microsoft.Extensions.DependencyInjection;
using Npgsql;

using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow;
using Strategos.Durable.Workflow.Recovery;
using Strategos.Execution;

namespace Strategos.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task OutOfOrderWakeCommitsWinnerAndSourceRetryTogether()
    {
        await using var fixture = await Fixture.StartAsync(pending: new(4, 4), allocationLimits: new(1, 1));
        var input = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var winner = (await fixture.Coordinator.StartAsync(fixture.NewRun("tenant-a"), Json(0), input))!;
        var source = (await fixture.Coordinator.StartAsync(fixture.NewRun("tenant-b"), Json(1), input))!;
        var wake = new DurableAdmissionMessage(source.Address);
        fixture.Fault.Cut(ExecutionTransaction.Admit);
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Dispatcher.DispatchNextAsync(wake, null, default));
        await Assert.That(await fixture.FindReceiptAsync(winner)).IsNull();
        await Assert.That((await fixture.ReadVisitAsync(source.InvocationId))!.WakeToken).IsNull();

        var result = await fixture.Dispatcher.DispatchNextAsync(wake, null, default);
        await Assert.That(result.Status).IsEqualTo(AdmissionStatus.Full);
        await Assert.That(result.Receipt).IsNull();
        var linked = (await fixture.ReadVisitAsync(winner.InvocationId))!.Visit.WorkId;
        await Assert.That(linked).IsEqualTo((await fixture.FindReceiptAsync(winner))!.WorkId);
        var retry = (await fixture.ReadVisitAsync(source.InvocationId))!;
        await Assert.That(retry.WakeToken).IsNotNull();
        await fixture.Dispatcher.DispatchNextAsync(wake, null, default);
        await Assert.That((await fixture.ReadVisitAsync(source.InvocationId))!.WakeToken).IsEqualTo(retry.WakeToken);
        await Assert.That(await fixture.FindReceiptAsync(source)).IsNull();
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(winner.Address))).Receipt!.WorkId).IsEqualTo(linked!.Value);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task OnlyCapacityRetriesCanBeServedByAnotherWake(bool paused)
    {
        await using var fixture = await Fixture.StartAsync(pending: new(4, 4), allocationLimits: new(1, 1),
            configureProducer: services => services.AddSingleton<DurableCapacityWakes>());
        var window = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var active = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(0), window))!;
        var work = (await fixture.Dispatcher.DispatchNextAsync(new(active.Address), null, default)).Receipt!;
        var waiting = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(1), window))!;
        var source = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(2), window))!;
        var first = paused
            ? await fixture.Dispatcher.DeferAdmissionAsync(new(waiting.Address), TimeSpan.FromMinutes(1))
            : await fixture.Dispatcher.DispatchNextAsync(new(waiting.Address), null, default);
        await Assert.That(first.Status).IsEqualTo(AdmissionStatus.Full);
        await Assert.That((await fixture.ReadVisitAsync(waiting.InvocationId))!.CapacityRetry).IsEqualTo(!paused);
        var lease = (await fixture.ClaimAsync(active.Run.Tenant, work.WorkId))!;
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
        await using var fixture = await Fixture.StartAsync(pending: new(8, 8), allocationLimits: new(2, 2),
            configureProducer: services => services.AddSingleton<DurableCapacityWakes>());
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var releases = new List<DurableAdmissionMessage>();
        var completed = new List<Func<Task>>();
        for (int i = 0; i < 2; i++)
        {
            var active = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(i), inputs))!;
            var work = (await fixture.Dispatcher.DispatchNextAsync(new(active.Address), null, default)).Receipt!;
            var lease = (await fixture.ClaimAsync(active.Run.Tenant, work.WorkId))!;
            completed.Add(() => fixture.Writer.CompleteAsync(active.Address, work.WorkId, lease.LeaseId,
                new(AllocationOutcomeKind.Succeeded), new(Schema, Json(1))));
            releases.Add(new(active.Address) { ReleasedWorkId = work.WorkId });
        }

        var waiting = new List<Guid>();
        for (int i = 0; i < 3; i++)
        {
            var intent = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(i + 2), inputs))!;
            await Assert.That((await fixture.Dispatcher.DispatchNextAsync(new(intent.Address), null, default)).Status)
                .IsEqualTo(AdmissionStatus.Full);
            waiting.Add(intent.InvocationId);
        }

        await Task.WhenAll(completed.Select(finish => finish()));
        fixture.Fault.Cut(ExecutionTransaction.Admit, "workflow-link");
        await Assert.ThrowsAsync<FixtureFault>(() => fixture.Dispatcher.DispatchNextAsync(releases[0], null, default));
        var first = await fixture.Dispatcher.DispatchNextAsync(releases[0], null, default);
        var second = await fixture.Dispatcher.DispatchNextAsync(releases[1], null, default);
        await Assert.That(first.Receipt!.InvocationId).IsEqualTo(waiting[0]);
        await Assert.That(second.Receipt!.InvocationId).IsEqualTo(waiting[1]);
        await Assert.That((await fixture.Dispatcher.DispatchNextAsync(releases[0], null, default)).Status).IsEqualTo(AdmissionStatus.Full);
        await Assert.That((await fixture.ReadVisitAsync(waiting[2]))!.Visit.WorkId).IsNull();
    }

    [Test]
    [RecoveryRuntimeTests.IndependentRecoveryRequired]
    public async Task GrantNextCommitsClaimPermitForTheActualWinner()
    {
        await using var workload = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        await using var control = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("STRATEGOS_RECOVERY_CONTROL_TEST_CONN")!);
        var gate = new PostgresRecoveryRuntimeGate(control, workload, new EffectRevocationAuthority());
        var epoch = await gate.InitializeAsync($"grant-next-{Guid.NewGuid():N}");
        await using var fixture = await Fixture.StartAsync(pending: new(4, 4), allocationLimits: new(1, 1), recovery: new(gate, epoch));
        var input = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var winner = (await fixture.Coordinator.StartAsync(fixture.NewRun("tenant-a"), Json(0), input))!;
        var source = (await fixture.Coordinator.StartAsync(fixture.NewRun("tenant-b"), Json(1), input))!;
        await fixture.Dispatcher.DispatchNextAsync(new(source.Address), null, default);
        foreach (var intent in new[] { winner, source })
        {
            await using var query = control.CreateCommand("""
                SELECT id FROM strategos_recovery_control.permit WHERE installation=$1 AND tenant=$2 AND scope=$3
                    AND operation_id=$4 AND mutation=$5 AND workload_receipt AND disposition=1
                """);
            query.Parameters.AddWithValue(epoch.Installation);
            query.Parameters.AddWithValue(intent.Run.Tenant);
            query.Parameters.AddWithValue(intent.Run.Scope);
            query.Parameters.AddWithValue(intent.InvocationId);
            query.Parameters.AddWithValue((short)RecoveryMutation.Claim);
            var permit = (Guid)(await query.ExecuteScalarAsync())!;
            await using var receipt = workload.CreateCommand("""
                SELECT operation_id FROM strategos_allocation.workload_receipt WHERE permit_id=$1 AND tenant=$2 AND scope=$3 AND mutation=$4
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
