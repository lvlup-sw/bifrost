using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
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
        var active = (await fixture.StageDispatchAsync(fixture.NewRun(tenant), Json(0), window)) ?? throw new InvalidOperationException("Expected non-null value.");
        await fixture.Dispatcher.AdmitAsync(new(active.Address));
        Guid activeWork = await fixture.WaitForAsync("initial allocation", async () =>
            (await fixture.ReadVisitAsync(active.InvocationId))?.Visit.WorkId);
        await Assert.That(await fixture.ClaimAsync(tenant, activeWork)).IsNotNull();

        var waiting = (await fixture.StageDispatchAsync(fixture.NewRun(tenant), Json(1), window)) ?? throw new InvalidOperationException("Expected non-null value.");
        await fixture.Dispatcher.AdmitAsync(new(waiting.Address));
        await fixture.WaitForAsync("first scheduled admission wake", async () =>
            (await fixture.ReadVisitAsync(waiting.InvocationId))?.WakeToken);
        var initial = (await fixture.ReadVisitAsync(waiting.InvocationId)) ?? throw new InvalidOperationException("Expected non-null value.");
        var seen = new HashSet<Guid> { initial.WakeToken ?? throw new InvalidOperationException("Expected non-null value.") };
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

        var blocked = TestValue.Required(await fixture.ReadVisitAsync(waiting.InvocationId));
        await Assert.That(blocked.WakeAt ?? throw new InvalidOperationException("Expected non-null value.")).IsGreaterThan(initial.WakeAt ?? throw new InvalidOperationException("Expected non-null value."));
        await Assert.That(blocked.Visit.Phase).IsEqualTo(DispatchPhase.AwaitingAdmission);
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(waiting.Address, initial.WakeAt, initial.WakeToken))).Status)
            .IsEqualTo(AdmissionStatus.Full);

        var rejected = (await fixture.StageDispatchAsync(fixture.NewRun(tenant), Json(2), window, expectOverload: true)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That((await fixture.Dispatcher.AdmitAsync(new(rejected.Address))).Status)
            .IsEqualTo(AdmissionStatus.PendingOverloaded);
        await Assert.That(await fixture.CountIntentsAsync(rejected.Run)).IsEqualTo(0L);

        var other = (await fixture.StageDispatchAsync(fixture.NewRun("independent-tenant"), Json(3), window)) ?? throw new InvalidOperationException("Expected non-null value.");
        await fixture.Dispatcher.AdmitAsync(new(other.Address));
        Guid otherWork = await fixture.WaitForAsync("independent allocation", async () =>
            (await fixture.ReadVisitAsync(other.InvocationId))?.Visit.WorkId);
        var lease = (await fixture.ClaimAsync(other.Run.Tenant, otherWork)) ?? throw new InvalidOperationException("Expected non-null value.");
        var outcome = await fixture.Writer.CompleteAsync(other.Address, otherWork, lease.LeaseId,
            new(AllocationOutcomeKind.Succeeded), new(Schema, Json(31)));
        await Assert.That(outcome.Status).IsEqualTo(OutcomeStatus.Applied);
        var committed = (await fixture.FindOutcomeAsync(other.Run.Tenant, otherWork, 1)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(committed.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Succeeded);
        using var documents = fixture.Documents.QuerySession();
        var saved = await documents.LoadAsync<WorkflowResultDocument>(WorkflowResultDocument.Key(otherWork, 1));
        await Assert.That((saved ?? throw new InvalidOperationException("Expected non-null value.")).ReadValue().GetInt32()).IsEqualTo(31);
        await Assert.That(await PendingAsync()).IsEqualTo(1L);
        await Assert.That(await fixture.FindReceiptAsync(waiting)).IsNull();

        async Task<long> PendingAsync() => (long)((await fixture.ExecuteEffectFixtureSqlAsync(
            "SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE tenant = $1", tenant)) ?? throw new InvalidOperationException("Expected non-null value."));
    }
}
