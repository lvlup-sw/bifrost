using Bifrost.Durable.Allocation;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task TimedAdmissionWakeKeepsOneReservationWhileAnotherTenantFinishes()
    {
        await using var fixture = await Fixture.StartAsync(listen: true, terminalFirst: true,
            pending: new WorkflowPendingLimits { Pool = 2, PerTenant = 1 }, allocationLimits: new AllocationLimits { Pool = 2, PerTenant = 1 });
        var window = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var tenant = $"saturated-{Guid.NewGuid():N}";
        var active = (await fixture.Coordinator.StartAsync(fixture.NewRun(tenant), Json(0), window))!;
        Guid activeWork = await fixture.WaitForAsync("initial allocation", async () =>
            (await fixture.ReadVisitAsync(active.InvocationId))?.Visit.WorkId);
        await Assert.That(await fixture.ClaimAsync(tenant, activeWork)).IsNotNull();

        var waiting = (await fixture.Coordinator.StartAsync(fixture.NewRun(tenant), Json(1), window))!;
        await fixture.WaitForAsync("first scheduled admission wake", async () =>
            (await fixture.ReadVisitAsync(waiting.InvocationId))?.WakeToken);
        var initial = (await fixture.ReadVisitAsync(waiting.InvocationId))!;
        var seen = new HashSet<Guid> { initial.WakeToken!.Value };
        for (int i = 0; i < 3; i++)
        {
            Guid next = await fixture.WaitForAsync("automatic admission wake", async () =>
            {
                var token = (await fixture.ReadVisitAsync(waiting.InvocationId))?.WakeToken;
                return token is { } id && !seen.Contains(id) ? id : null;
            });
            seen.Add(next);
            await Assert.That(await PendingAsync()).IsEqualTo(1L);
            await Assert.That(await fixture.FindReceiptAsync(waiting)).IsNull();
        }

        var blocked = (await fixture.ReadVisitAsync(waiting.InvocationId))!;
        await Assert.That(blocked.WakeAt!.Value).IsGreaterThan(initial.WakeAt!.Value);
        await Assert.That(blocked.Visit.Phase).IsEqualTo(DispatchPhase.AwaitingAdmission);
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(waiting.Address, initial.WakeAt, initial.WakeToken))).Status)
            .IsEqualTo(AdmissionStatus.Full);

        var rejected = (await fixture.Coordinator.StartAsync(fixture.NewRun(tenant), Json(2), window))!;
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(rejected.Address))).Status)
            .IsEqualTo(AdmissionStatus.PendingOverloaded);
        await Assert.That(await fixture.CountIntentsAsync(rejected.Run)).IsEqualTo(0L);

        var other = (await fixture.Coordinator.StartAsync(fixture.NewRun("independent-tenant"), Json(3), window))!;
        Guid otherWork = await fixture.WaitForAsync("independent allocation", async () =>
            (await fixture.ReadVisitAsync(other.InvocationId))?.Visit.WorkId);
        var lease = (await fixture.ClaimAsync(other.Run.Tenant, otherWork))!;
        var outcome = await fixture.Writer.CompleteAsync(other.Address, otherWork, lease.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(31)));
        await Assert.That(outcome.Status).IsEqualTo(OutcomeStatus.Applied);
        await fixture.WaitForAsync("independent terminal result", async () =>
            (await fixture.ReadRunAsync(other.Run))?.TerminalOutcome == EdgeKind.Success ? other.InvocationId : null);
        await Assert.That((await fixture.ReadRunAsync(other.Run))!.State.GetInt32()).IsEqualTo(31);
        await Assert.That(await PendingAsync()).IsEqualTo(1L);
        await Assert.That(await fixture.FindReceiptAsync(waiting)).IsNull();

        async Task<long> PendingAsync() => (long)(await fixture.ExecuteEffectFixtureSqlAsync(
            "SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE tenant = $1", tenant))!;
    }
}
