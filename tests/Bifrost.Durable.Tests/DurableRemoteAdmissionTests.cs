using System.Text.Json;

using Bifrost.Contracts;

using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task RemoteAdmissionUsesThePersistedVisitAndItsOriginalReceipt()
    {
        await using var fixture = await Fixture.StartAsync();
        var run = fixture.NewRun();
        var intent = (await fixture.StageDispatchAsync(run, Json(27), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)))) ?? throw new InvalidOperationException("Expected non-null value.");
        var portable = ToWire(intent);
        var producer = new RemoteJobPrincipal { TenantId = run.Tenant, ActorId = "producer" };
        var denied = producer with { ActorId = "untrusted" };
        var foreign = producer with { TenantId = "other-tenant" };
        await Assert.That((await fixture.Remote.SubmitAsync(denied, portable)).Disposition).IsEqualTo(RemoteJobAdmissionDisposition.NotFound);
        await Assert.That((await fixture.Remote.SubmitAsync(foreign, portable with { TenantId = foreign.TenantId })).Disposition)
            .IsEqualTo(RemoteJobAdmissionDisposition.NotFound);
        await Assert.That((await fixture.Remote.FindReceiptAsync(producer, portable)).Receipt).IsNull();
        await Assert.That(((await fixture.ReadVisitAsync(intent.InvocationId)) ?? throw new InvalidOperationException("Expected non-null value.")).Visit.WorkId).IsNull();
        await Assert.That((await fixture.Remote.SubmitAsync(producer, portable with { Input = Json(28) })).Disposition)
            .IsEqualTo(RemoteJobAdmissionDisposition.Conflict);

        var duplicatePair = await Task.WhenAll(fixture.Remote.SubmitAsync(producer, portable).AsTask(),
            fixture.Remote.SubmitAsync(producer, portable).AsTask());
        await Assert.That(duplicatePair.Select(result => result.Disposition)).Contains(RemoteJobAdmissionDisposition.Admitted);
        await Assert.That(duplicatePair.Select(result => result.Disposition)).Contains(RemoteJobAdmissionDisposition.Existing);
        var receipt = TestValue.Required(duplicatePair[0].Receipt);
        await Assert.That(duplicatePair[1].Receipt).IsEqualTo(receipt);
        var visit = TestValue.Required(await fixture.ReadVisitAsync(intent.InvocationId));
        await Assert.That(TestValue.Required(visit.Visit.WorkId).ToString("N")).IsEqualTo(receipt.WorkId);
        await Assert.That((await fixture.Remote.FindReceiptAsync(producer, portable)).Receipt).IsEqualTo(receipt);
        await Assert.That((await fixture.Remote.FindReceiptAsync(denied, portable)).Receipt).IsNull();

        var expired = (await fixture.StageDispatchAsync(fixture.NewRun(), Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(-5)))) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That((await fixture.Remote.SubmitAsync(producer, ToWire(expired))).Disposition)
            .IsEqualTo(RemoteJobAdmissionDisposition.DeadlineElapsed);
        await Assert.That(((await fixture.ReadVisitAsync(expired.InvocationId)) ?? throw new InvalidOperationException("Expected non-null value.")).Visit.WorkId).IsNull();
    }

    private static JobRequestV1 ToWire(DispatchIntent intent)
    {
        using var payload = JsonDocument.Parse(intent.InputBytes.ToArray());
        return new(1, new("durable-proof", intent.Job.Name, intent.Job.Version), intent.Run.Tenant,
            intent.InvocationId.ToString("N"), intent.OperationKey, intent.Run.Generation, intent.InputSchema,
            payload.RootElement.Clone(), intent.AdmissionDeadline);
    }

    private sealed class RemoteVisitAccess : IRemoteWorkflowVisitAccess
    {
        public ValueTask<bool> AllowsAsync(
            RemoteJobPrincipal principal, DispatchIntent intent, bool submit, CancellationToken cancellationToken) =>
            ValueTask.FromResult(principal.ActorId == "producer" && principal.TenantId == intent.Run.Tenant);
    }
}
