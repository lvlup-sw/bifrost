using System.Text.Json;
using Bifrost.Client;
using Bifrost.Contracts;
using Bifrost.Execution;

namespace Bifrost.Transport.Tests;

public sealed partial class TransportTests
{
    [Test]
    public async Task StandaloneHttpUsesAuthenticatedScopeAndSeparateReceiptLookup()
    {
        var store = new StartProtocolFixture();
        await using var app = await StartAsync(new ReceiptStore(Now), standalone: store);
        using var http = Http(app, "tenant-a");
        var client = new JobClient(new BifrostClient(http), TransportTestJsonContext.Default.Options);
        var handle = new JobHandle<ExportInput, string>(Job, InputSchema, "exports.output.v1");
        var accepted = await client.StartJobAsync(handle, new ExportInput("batch", 1), "delivery");
        await Assert.That(accepted).IsEqualTo(new JobStartResult<string>.Accepted(handle.Ticket(store.Receipt), store.Receipt, false));
        await Assert.That(await client.RecoverAsync(handle, "delivery")).IsEqualTo(new JobStartResult<string>.Accepted(handle.Ticket(store.Receipt), store.Receipt, true));
        await Assert.That((await client.GetStatusAsync(handle.Ticket(store.Receipt)))?.Receipt).IsEqualTo(store.Receipt);
        using var foreign = Http(app, "tenant-b");
        var foreignClient = new BifrostClient(foreign);
        await Assert.That(await foreignClient.RecoverAsync(new(1, Job, "delivery")))
            .IsEqualTo(new JobStartResult.Rejected(JobStartFailure.NotFound));

        var wrongSchema = handle with { InputSchema = "wrong" };
        await Assert.That(await client.StartJobAsync(wrongSchema, new ExportInput("batch", 1), "delivery"))
            .IsEqualTo(new JobStartResult<string>.Rejected(JobStartFailure.InvalidRequest));
        using var anonymous = Http(app, null);
        await Assert.That(await new BifrostClient(anonymous).RecoverAsync(new(1, Job, "delivery")))
            .IsEqualTo(new JobStartResult.Rejected(JobStartFailure.Unauthenticated));
    }

    private sealed class StartProtocolFixture : IStandaloneJobStore
    {
        public ReceiptV1 Receipt { get; } = new(1, Job, "tenant-a", "server-issued", "delivery",
            Guid.NewGuid().ToString("N"), 1, Now, Now.AddHours(1));

        public ValueTask<JobStartResult> StartAsync(RemoteJobPrincipal principal, JobStartV1 start, CancellationToken cancellationToken) =>
            ValueTask.FromResult<JobStartResult>(principal == new RemoteJobPrincipal { TenantId = "tenant-a", ActorId = "producer" } &&
                start.Job == Job && start.DeliveryKey == this.Receipt.OperationKey && start.InputSchema == InputSchema
                ? new JobStartResult.Accepted(this.Receipt, false) : new JobStartResult.Rejected(JobStartFailure.InvalidRequest));

        public ValueTask<JobStatusV1?> GetStatusAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, CancellationToken cancellationToken) =>
            ValueTask.FromResult<JobStatusV1?>(principal.TenantId == this.Receipt.TenantId && job == Job && workId == Guid.Parse(this.Receipt.WorkId)
                ? new(1, this.Receipt, JobStateV1.Pending, 0) : null);

        public ValueTask<JobStartResult> RecoverAsync(RemoteJobPrincipal principal, JobStartKeyV1 key, CancellationToken cancellationToken) =>
            ValueTask.FromResult<JobStartResult>(principal.TenantId == this.Receipt.TenantId && key.Job == Job && key.DeliveryKey == this.Receipt.OperationKey
                ? new JobStartResult.Accepted(this.Receipt, true) : new JobStartResult.Rejected(JobStartFailure.NotFound));

        public ValueTask<JobResultV1?> GetResultAsync(RemoteJobPrincipal principal, JobKeyV1 job, Guid workId, CancellationToken cancellationToken) =>
            ValueTask.FromResult<JobResultV1?>(null);
    }
}
