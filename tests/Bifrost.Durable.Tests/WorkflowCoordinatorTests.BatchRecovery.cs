using System.Collections.Concurrent;
using System.Collections.Immutable;

using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task KeyedBatchRestartSeparatesTenantsAndKeepsReviewWhilePurgingReceipts()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(50)));
        var ct = timeout.Token;
        var prefix = "batch" + Guid.NewGuid().ToString("N");
        var limits = NewSupervisorLimits() with { CpuSlots = 2, SpendLimit = 24, HeartbeatLease = TimeSpan.FromSeconds(5) };
        var service = Service.Create("recovery-import");
        var schema = new Schema<int>(Schema);
        var job = service.Job("execute", 1, schema, schema).In(service.Pool("logical")).Handler("durable.execute");
        job.Batch = new() { KeySelector = "customer.v1", MaxItems = 3, MaxAge = TimeSpan.FromHours(1), MaxBytes = 5, MaxAttempts = 2 };
        var compiled = ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var handle = new JobHandle<int, int>(new("recovery-import", "execute", 1), Schema, Schema);
        var owner = new RemoteJobPrincipal { TenantId = "tenant-test", ActorId = "producer" };
        var other = new RemoteJobPrincipal { TenantId = "other-tenant", ActorId = "producer" };
        var binding = DurableBatchBinding.Create(handle, new BatchBinding<int>
        {
            KeySelector = "customer.v1", Select = _ => "shared",
            Input = FixtureFairnessJson.Default.Int32, Pending = 8, PendingPerKey = 3,
        });
        var sends = new ConcurrentQueue<(string Tenant, BatchRequest<int> Request)>();
        Task<Fixture> HostAsync(bool run) => Fixture.StartAsync(service: compiled, effects: true,
            providerSchema: prefix, effectPlan: new EffectFreeReentryPlan(), supervisedLimits: limits,
            allocationLimits: new() { Pool = 2, PerTenant = 2, ReceiptRetention = TimeSpan.FromHours(1) },
            polling: run ? new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(50), MaxOwned = 2, ScanBatch = 8 } : null,
            configureRoute: route => route with { Batch = binding },
            configureProducer: services =>
            {
                services.AddSingleton<IJobStartPolicy>(new ProducerPolicy());
                services.AddSingleton(RemoteJobInput.Create(handle.Key, Schema, FixtureFairnessJson.Default.Int32));
                services.AddDurableJobStarts(compiled.JobsFor(ServiceRole.Worker));
            },
            configureHost: options =>
            {
                var timer = options.Services.Single(entry => entry.ServiceType == typeof(IHostedService) &&
                    entry.ImplementationType == typeof(DurableBatchDispatcher));
                options.Services.Remove(timer);
            },
            remoteOperations: (workers, registered, _) => workers.WithCapabilities(new HashSet<string> { BatchPolicy.Capability })
                .AddBatchHandler(registered, (_, batch, attempt, _) =>
                {
                    sends.Enqueue((attempt.Tenant, batch));
                    ImmutableArray<BatchOutcome<int>> outcomes = batch.Members[0].Input == 9
                        ? [new(Guid.NewGuid(), BatchDisposition.Succeeded, 9)]
                        : [.. batch.Members.Select(member => new BatchOutcome<int>(member.Id, BatchDisposition.Succeeded, member.Input))];
                    return ValueTask.FromResult(outcomes);
                }));

        JobStartV1 Start(int value) => new(1, handle.Key, $"{prefix}-{value}", Schema, Json(value));
        var receipts = new List<(RemoteJobPrincipal Principal, Guid Id)>();
        await using (var first = await HostAsync(false))
        {
            await using var scope = first.OpenEffectScope();
            var store = scope.ServiceProvider.GetRequiredService<DurableStandaloneJobStore>();
            first.Fault.Cut(ExecutionTransaction.Request, "batch-buffered");
            await Assert.ThrowsAsync<FixtureFault>(() => store.StartAsync(owner, Start(1), ct).AsTask());
            await Assert.That(await store.StartAsync(owner, Start(100000), ct))
                .IsEqualTo(new JobStartResult.Rejected(JobStartFailure.InvalidRequest));
            foreach (var (principal, value) in new[] { (owner, 1), (owner, 2), (owner, 3), (other, 1), (other, 9) })
            {
                var accepted = (JobStartResult.Accepted)await store.StartAsync(principal, Start(value), ct);
                await Assert.That(accepted.Replayed).IsFalse();
                receipts.Add((principal, Guid.Parse(accepted.Receipt.WorkId)));
            }

            await Assert.That(await store.StartAsync(owner, Start(4), ct)).IsEqualTo(new JobStartResult.Rejected(JobStartFailure.Full));
            var cancelled = await store.CancelBatchItemAsync(owner, handle.Key, receipts[1].Id, ct);
            await Assert.That((cancelled ?? throw new InvalidOperationException("Expected non-null value.")).Status.State).IsEqualTo(JobStateV1.Cancelled);
            var expired = (await SqlSupervisorAndBatchStore.LoadBatchItemAsync(first.Documents, receipts[2].Id, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
            var now = await DatabaseNowAsync(first);
            await SqlSupervisorAndBatchStore.StoreBatchItemAsync(
                first.Documents, expired with { Receipt = expired.Receipt with { AdmissionDeadline = now } }, ct);
            var quiet = (await SqlSupervisorAndBatchStore.ListBatchGroupsAsync(first.Documents, ct)).Single(group => group.Open);
            await SqlSupervisorAndBatchStore.StoreBatchGroupAsync(first.Documents, quiet with { Due = now, CheckAt = now }, ct);
            var source = quiet.Template.Visit;
            var unroutable = source.Intent with { Job = new("unknown", 1) };
            var skipped = quiet with
            {
                Id = Guid.NewGuid(), CheckAt = now.AddDays(-1),
                Template = quiet.Template with { Visit = source with { Intent = unroutable } },
            };
            await SqlSupervisorAndBatchStore.StoreBatchGroupAsync(first.Documents, skipped, ct);
            first.Fault.Cut(ExecutionTransaction.Admit, "batch-dispatched");
            await Assert.ThrowsAsync<FixtureFault>(() => store.FlushBatchesAsync(1, ct));
        }

        await using var second = await HostAsync(true);
        await using var left = second.OpenEffectScope();
        await using var right = second.OpenEffectScope();
        var recovered = left.ServiceProvider.GetRequiredService<DurableStandaloneJobStore>();
        var peer = right.ServiceProvider.GetRequiredService<DurableStandaloneJobStore>();
        var flushes = await Task.WhenAll(recovered.FlushBatchesAsync(8, ct), peer.FlushBatchesAsync(8, ct));
        await Assert.That(flushes.Sum()).IsEqualTo(2);
        OutcomeKindV1[] expected = [OutcomeKindV1.Succeeded, OutcomeKindV1.Cancelled, OutcomeKindV1.Failed,
            OutcomeKindV1.Succeeded, OutcomeKindV1.Succeeded];
        for (int i = 0; i < receipts.Count; i++)
        {
            var (principal, id) = receipts[i];
            JobResultV1? result = null;
            await second.WaitForAsync("batch result", async () =>
                (result = await recovered.GetResultAsync(principal, handle.Key, id, ct)) is null ? null : id, ct);
            await Assert.That(result?.Outcome).IsEqualTo(expected[i]);
        }

        await Assert.That(sends.Count).IsEqualTo(2);
        await Assert.That(sends.Single(send => send.Tenant == owner.TenantId).Request.Members.Single().Id).IsEqualTo(receipts[0].Id);
        await Assert.That(sends.Single(send => send.Tenant == other.TenantId).Request.Members.Length).IsEqualTo(2);
        var invalid = (JobStartResult.Accepted)await recovered.StartAsync(owner, Start(9), ct);
        await recovered.StartAsync(owner, Start(1234), ct);
        await Assert.That(await recovered.FlushBatchesAsync(8, ct)).IsEqualTo(1);
        var invalidId = Guid.Parse(invalid.Receipt.WorkId);
        await second.WaitForAsync("review result", async () =>
            await recovered.GetResultAsync(owner, handle.Key, invalidId, ct) is null ? null : invalidId, ct);
        await Assert.That(((await recovered.GetBatchItemAsync(owner, handle.Key, invalidId, ct)) ?? throw new InvalidOperationException("Expected non-null value.")).Status.State)
            .IsEqualTo(JobStateV1.ReviewRequired);
        await recovered.CleanupBatchesAsync((await DatabaseNowAsync(second)).AddDays(1), 16, ct);
        await Assert.That(await recovered.GetStatusAsync(owner, handle.Key, receipts[0].Id, ct)).IsNull();
        await Assert.That(await recovered.StartAsync(owner, Start(1), ct)).IsEqualTo(new JobStartResult.Rejected(JobStartFailure.Expired));
        await Assert.That(TestValue.Required(await recovered.GetBatchItemAsync(owner, handle.Key, invalidId, ct)).FlushReason).IsEqualTo("Bytes");
        await Assert.That(sends.Count).IsEqualTo(3);
    }
}
