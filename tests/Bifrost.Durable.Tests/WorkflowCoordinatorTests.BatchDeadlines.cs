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
    [Property("Consumer", "143")]
    public async Task BatchHonorsLatestStart()
    {
        await CheckDeadlineBatchAsync(false);
        await CheckDeadlineBatchAsync(true);
    }

    // Delay dispatch past the urgent member's cutoff. Later members must still be sent.
    private static async Task CheckDeadlineBatchAsync(bool optimized)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(50)));
        var ct = timeout.Token;
        var prefix = "batch" + Guid.NewGuid().ToString("N");
        var limits = NewSupervisorLimits() with { CpuSlots = 2, SpendLimit = 24, HeartbeatLease = TimeSpan.FromSeconds(5) };
        var service = Service.Create("deadline-import");
        var schema = new Schema<int>(Schema);
        var job = service.Job("execute", 1, schema, schema).In(service.Pool("logical")).Handler("durable.execute");
        job.Batch = new() { KeySelector = "customer.v1", FlushBeforeDeadline = TimeSpan.FromSeconds(15), MaxItems = 8, MaxAge = TimeSpan.FromHours(1), MaxBytes = 100, MaxAttempts = 2 };
        var compiled = ServiceCompiler.Compile(service.Build()).Service!;
        var handle = new JobHandle<int, int>(new("deadline-import", "execute", 1), Schema, Schema);
        var owner = new RemoteJobPrincipal { TenantId = "tenant-test", ActorId = "producer" };
        var cutoffs = new Dictionary<int, DateTimeOffset>();
        var projection = DurableSubmissionBinding.Create(compiled.Digest, handle, FixtureFairnessJson.Default.Int32,
            value => new StandaloneSubmissionPolicy(cutoffs[value], null, WorkflowWorkClass.Batch));
        var binding = DurableBatchBinding.Create(handle, new BatchBinding<int>
        {
            KeySelector = "customer.v1", Select = _ => "shared",
            Input = FixtureFairnessJson.Default.Int32, Pending = 8, PendingPerKey = 3,
        });
        var sends = new ConcurrentQueue<(string Tenant, BatchRequest<int> Request)>();
        await using var host = await Fixture.StartAsync(service: compiled, effects: true, submission: projection, productionFastPath: optimized,
            providerSchema: prefix, effectPlan: new EffectFreeReentryPlan(), supervisedLimits: limits,
            allocationLimits: new() { Pool = 2, PerTenant = 2, ReceiptRetention = TimeSpan.FromHours(1) },
            polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(50), MaxOwned = 2, ScanBatch = 8 },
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
            remoteOperations: (workers, registered, _) => workers.WithCapabilities(new HashSet<string> { BatchPolicy.Capability, BatchPolicy.DeadlineCapability })
                .AddBatchHandler(registered, (_, batch, attempt, _) =>
                {
                    sends.Enqueue((attempt.Tenant, batch));
                    return ValueTask.FromResult<ImmutableArray<BatchOutcome<int>>>(
                        [.. batch.Members.Select(member => new BatchOutcome<int>(member.Id, BatchDisposition.Succeeded, member.Input))]);
                }));

        JobStartV1 Start(int value) => new(1, handle.Key, $"{prefix}-{value}", Schema, Json(value));
        await using var scope = host.OpenEffectScope();
        var store = scope.ServiceProvider.GetRequiredService<DurableStandaloneJobStore>();
        async Task<Guid> AddAsync(int value, int seconds)
        {
            cutoffs.Add(value, (await DatabaseNowAsync(host)).AddSeconds(seconds));
            var accepted = (JobStartResult.Accepted)await store.StartAsync(owner, Start(value), ct);
            return Guid.Parse(accepted.Receipt.WorkId);
        }

        var first = await AddAsync(1, 120);
        var second = await AddAsync(2, 30);
        var scheduled = await store.GetBatchItemAsync(owner, handle.Key, first, ct);
        await Assert.That(scheduled!.EligibleAt).IsEqualTo(cutoffs[2].AddSeconds(-15));
        await Assert.That(await store.FlushBatchesAsync(4, ct)).IsEqualTo(0);
        var urgent = await AddAsync(3, 1);
        var sealedItem = await store.GetBatchItemAsync(owner, handle.Key, urgent, ct);
        await Assert.That(sealedItem!.FlushReason).IsEqualTo("Deadline");
        await Assert.That(sealedItem.BatchId).IsEqualTo(scheduled.BatchId);
        await Assert.That(await DatabaseNowAsync(host)).IsLessThan(cutoffs[3]);
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async token => await DatabaseNowAsync(host) >= cutoffs[3],
            TimeSpan.FromMinutes(1),
            ct);
        await Assert.That(await store.FlushBatchesAsync(4, ct)).IsEqualTo(1);
        foreach (var id in new[] { first, second, urgent })
        {
            await host.WaitForAsync("deadline batch settlement", async () =>
                await store.GetResultAsync(owner, handle.Key, id, ct) is null ? null : id, ct);
            var item = await store.GetBatchItemAsync(owner, handle.Key, id, ct);
            await Assert.That(item!.Attempts).IsEqualTo(id == urgent ? 0L : 1L);
            if (id == urgent)
            {
                await Assert.That(item.Reason).IsEqualTo("expired");
            }
        }

        await Assert.That(sends.Single().Request.Members.Select(m => m.Id).SequenceEqual([first, second])).IsTrue();
    }
}
