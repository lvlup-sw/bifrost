using System.Text.Json.Serialization;

using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow;
using Strategos.Execution.Continuation;

namespace Strategos.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ArbitraryKeyCapacityAndReplayPreserveIndependentKeyAndTenantProgress(bool relaxed)
    {
        int projections = 0;
        await using var fixture = await Fixture.StartAsync(pending: new WorkflowPendingLimits(8, 4),
            allocationLimits: new AllocationLimits(4, 3) { FairnessKey = new(1, 1), RelaxedPriority = relaxed ? new(2, 8) : null },
            fairnessKey: value =>
            {
                Interlocked.Increment(ref projections);
                return ConversationKey(value);
            });
        var window = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));

        var originalRun = fixture.NewRun("tenant-a");
        var original = (await fixture.Coordinator.StartAsync(originalRun, Json(0), window))!;
        var first = await fixture.Dispatcher.AdmitAsync(new(original.Address));
        await Assert.That(first.Status).IsEqualTo(AdmissionStatus.Accepted);
        await Assert.That((await fixture.ReadVisitAsync(original.InvocationId))!.FairnessKey).IsEqualTo("conversation/α");

        var blocked = await StartAsync("tenant-a", 2);
        var denied = await StartAsync("tenant-a", 4);
        var otherKey = await StartAsync("tenant-a", 1);
        var otherTenant = await StartAsync("tenant-b", 6);
        await Assert.That(await fixture.CountIntentsAsync(denied.Run)).IsEqualTo(0L);
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(denied.Address))).Status).IsEqualTo(AdmissionStatus.PendingOverloaded);
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(blocked.Address))).Status).IsEqualTo(AdmissionStatus.Full);
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(otherTenant.Address))).Status).IsEqualTo(AdmissionStatus.Accepted);
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(otherKey.Address))).Status).IsEqualTo(AdmissionStatus.Accepted);

        var replay = await fixture.Coordinator.StartAsync(originalRun, Json(0), window);
        await Assert.That(replay!.InvocationId).IsEqualTo(original.InvocationId);
        var duplicate = await fixture.Dispatcher.AdmitAsync(new(original.Address));
        await Assert.That(duplicate.Status).IsEqualTo(AdmissionStatus.Duplicate);
        await Assert.That(duplicate.Receipt).IsEqualTo(first.Receipt);
        await Assert.That(Volatile.Read(ref projections)).IsEqualTo(5);

        var lease = (await fixture.ClaimAsync(originalRun.Tenant, first.Receipt!.WorkId))!;
        await fixture.Writer.CompleteAsync(original.Address, first.Receipt.WorkId, lease.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(20)));
        var wake = (await fixture.ReadVisitAsync(blocked.InvocationId))!;
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(blocked.Address, wake.WakeAt, wake.WakeToken))).Status)
            .IsEqualTo(AdmissionStatus.Accepted);

        var grants = new HashSet<string> { DurableCoordinator.RecoverPendingGrant };
        await Assert.That(await fixture.Coordinator.RecoverPendingAdmissionAsync(denied.Run, denied.Address, "operator", grants))
            .IsEqualTo(DurablePendingRecovery.Queued);
        await Assert.That((await fixture.ReadVisitAsync(denied.InvocationId))!.FairnessKey).IsEqualTo("conversation/α");
        await Assert.That(Volatile.Read(ref projections)).IsEqualTo(5);

        async Task<DispatchIntent> StartAsync(string tenant, int value) =>
            (await fixture.Coordinator.StartAsync(fixture.NewRun(tenant), Json(value), window))!;
    }

    private static string ConversationKey(int value) => value % 2 == 0 ? "conversation/α" : "conversation/β";
}

[JsonSerializable(typeof(int))]
internal sealed partial class FixtureFairnessJson : JsonSerializerContext;
