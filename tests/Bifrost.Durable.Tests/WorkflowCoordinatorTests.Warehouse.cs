using System.Collections.Concurrent;

using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Property("Consumer", "273")]
    public async Task WarehouseLimitControlsBatchFlush(CancellationToken ct)
    {
        var actor = CommandPrincipal();
        var job = RoomCommand();
        var shared = Budget(job.Queue, 1, 2);
        var keyed = Budget(job.Queue + "/customer", 10, 100);
        SharedCommandReceipt denied;
        SharedCommand alternative;
        await using (var first = await Fixture.StartAsync(effects: true, connectionString: CommandConnection))
        {
            var authority = await first.Effects.GetProviderAuthorityAsync(ct);
            job = job with { Provider = new(authority, [shared, keyed]) };
            alternative = job with { BusinessKey = "other", Provider = new(authority, [shared]) };
            var grant = await TryProviderAsync(first.Effects, job);
            await Assert.That(grant.Owner.HasValue).IsTrue();
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                first.Effects.RejectThrottledAsync(actor, job.Queue, grant, "unrelated", TimeSpan.FromSeconds(1), ct));
            denied = await first.Effects.RejectThrottledAsync(actor, job.Queue, grant, keyed.Resource, TimeSpan.FromMinutes(2), ct);
            var queued = await TryProviderAsync(first.Effects, job with { BusinessKey = "next" });
            await Assert.That(queued.WaitReason).IsEqualTo("cooldown");
            await Assert.That(queued.Attempts).IsZero();
        }

        await using var receiver = await Fixture.StartAsync(effects: true, connectionString: CommandConnection);
        await using var peer = await Fixture.StartAsync(effects: true, connectionString: CommandConnection);
        var journal = receiver.Effects;
        var deferred = await TryProviderAsync(journal, job);
        await Assert.That(deferred).IsEqualTo(denied);
        var sameKey = await TryProviderAsync(journal, job with { BusinessKey = "new" });
        await Assert.That(sameKey.WaitReason).IsEqualTo("cooldown");
        var alternativeGrant = await TryProviderAsync(journal, alternative);
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async _ =>
            {
                if (alternativeGrant.Owner is not null) return true;
                alternativeGrant = await TryProviderAsync(journal, alternative);
                return alternativeGrant.Owner is not null;
            },
            TimeSpan.FromSeconds(30),
            ct);

        await Assert.That(((alternativeGrant.GrantedAt ?? throw new InvalidOperationException("Expected non-null value.")) - (denied.GrantedAt ?? throw new InvalidOperationException("Expected non-null value."))).TotalMilliseconds).IsGreaterThanOrEqualTo(500);
        var cooling = await journal.RejectThrottledAsync(actor, job.Queue, alternativeGrant, shared.Resource, TimeSpan.FromSeconds(2), ct);
        var next = alternative with { BusinessKey = "third" };
        var held = await TryProviderAsync(journal, next);
        await Assert.That(held.WaitReason).IsEqualTo("cooldown");
        await Assert.That(held.Owner).IsNull();
        await Assert.That(await TryProviderAsync(peer.Effects, next)).IsEqualTo(held);

        var service = Service.Create("warehouse");
        var schema = new Schema<int>(Schema);
        var declaration = service.Job("execute", 1, schema, schema).In(service.Pool("logical")).Recovery(JobRecovery.Idempotent).Handler("durable.execute");
        declaration.Batch = new() { KeySelector = "customer.v1", MaxItems = 2, MaxAge = TimeSpan.FromSeconds(5), MaxBytes = 32, MaxAttempts = 2 };
        var compiled = ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var handle = new JobHandle<int, int>(new("warehouse", "execute", 1), Schema, Schema);
        var caller = new RemoteJobPrincipal { TenantId = "tenant-test", ActorId = "producer" };
        var binding = DurableBatchBinding.Create(handle, new BatchBinding<int>
        {
            KeySelector = "customer.v1", Select = value => value > 4 ? "quiet" : "hot",
            Input = FixtureFairnessJson.Default.Int32, Pending = 32, PendingPerKey = 16,
        });
        var sends = new ConcurrentQueue<(DateTimeOffset At, int Count)>();
        await using var host = await Fixture.StartAsync(service: compiled, effects: true, effectPlan: new EffectFreeReentryPlan(),
            allocationLimits: new() { Pool = 3, PerTenant = 3 }, supervisedLimits: NewSupervisorLimits() with { CpuSlots = 3, ProviderPermits = 3, SpendLimit = 24 },
            polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(50), MaxOwned = 3, ScanBatch = 8 },
            configureRoute: route => route with { Batch = binding },
            configureProducer: services =>
            {
                services.AddSingleton<IJobStartPolicy>(new ProducerPolicy());
                services.AddSingleton(RemoteJobInput.Create(handle.Key, Schema, FixtureFairnessJson.Default.Int32));
                services.AddDurableJobStarts(compiled.JobsFor(ServiceRole.Worker));
            },
            remoteOperations: (workers, registered, _) => workers.WithCapabilities(new HashSet<string> { BatchPolicy.Capability })
                .AddBatchHandler(registered, async (_, batch, _, token) =>
                {
                    var send = await TryProviderAsync(peer.Effects, alternative with { BusinessKey = batch.Id.ToString("N") });
                    if (send.Status == SharedCommandStatus.Ready)
                        throw new JobDeferredException(send.EligibleAt, send.WaitReason ?? "warehouse");
                    if (send.Owner.HasValue)
                    {
                        sends.Enqueue((TestValue.Required(send.GrantedAt), batch.Members.Length));
                        await peer.Effects.CompleteSharedAsync(actor, job.Queue, send, "ok"u8.ToArray(), token);
                    }
                    else if (send.Status != SharedCommandStatus.Succeeded)
                    {
                        throw new InvalidOperationException("Unresolved warehouse send.");
                    }

                    return [.. batch.Members.Select(member => new BatchOutcome<int>(member.Id, BatchDisposition.Succeeded, member.Input))];
                }));
        await using var scope = host.OpenEffectScope();
        var store = scope.ServiceProvider.GetRequiredService<IStandaloneJobStore>();
        var groups = await Bifrost.Concurrency.DeadlineScope.ExecuteAsync(
            (store, caller, handle, job.Queue, host),
            TimeSpan.FromSeconds(60),
            ct,
            static async (state, token) =>
            {
                var (store, caller, handle, queue, host) = state;
                var ids = new List<Guid>();
                for (int i = 1; i <= 5; ++i)
                {
                    var accepted = (JobStartResult.Accepted)await store.StartAsync(caller, new(1, handle.Key, $"{queue}-{i}", Schema, Json(i)), token);
                    ids.Add(Guid.Parse(accepted.Receipt.WorkId));
                }

                foreach (var id in ids)
                {
                    JobResultV1? result = null;
                    await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                        async pollToken => (result = await store.GetResultAsync(caller, handle.Key, id, pollToken)) is not null,
                        TimeSpan.FromMinutes(1),
                        token);
                    await Assert.That(TestValue.Required(result).Outcome).IsEqualTo(OutcomeKindV1.Succeeded);
                }

                return await SqlSupervisorAndBatchStore.ListBatchGroupsAsync(host.Documents, token);
            });

        var times = sends.Select(x => x.At).Order().ToArray();
        await Assert.That(times.Length).IsEqualTo(3);
        await Assert.That(times[0] >= held.EligibleAt && times[0] >= TestValue.Required(cooling.GrantedAt).AddSeconds(2)).IsTrue();
        await Assert.That(Enumerable.Range(0, Math.Max(0, times.Length - 1)).All(i => times[i + 1] - times[i] >= TimeSpan.FromMilliseconds(500))).IsTrue();
        await Assert.That(sends.Sum(x => x.Count)).IsEqualTo(5);
        await Assert.That(sends.Select(x => x.Count).Order().SequenceEqual([1, 2, 2])).IsTrue();
        await Assert.That(groups.Count(g => g.Reason == BatchFlushReason.Count)).IsEqualTo(2);
        await Assert.That(groups.Count(g => g.Reason == BatchFlushReason.Age)).IsEqualTo(1);
    }
}
