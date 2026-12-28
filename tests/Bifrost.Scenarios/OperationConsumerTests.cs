using System.Text.Json.Serialization;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Routes;

namespace Bifrost.Scenarios;

[Service("sync-api")]
internal static partial class SyncApi
{
    public static Pool Work { get; } = new("work") { PerTenantConcurrency = 2 };

    public static Job<string, string> Sync { get; } = new("sync", 1)
    {
        Pool = Work,
        OperationDependencies = ["supplier"],
    };
}

[JsonSerializable(typeof(string))]
internal sealed partial class SyncApiJson : JsonSerializerContext;

public sealed class OperationConsumerTests
{
    [Test]
    public async Task AGeneratedSyncJobCanMeterThreeSendsAndReplayTheSameEffect()
    {
        var service = SyncApi.CompiledService;
        var dependency = new OperationDependency("supplier");
        var capabilities = new HashSet<string> { OperationDependency.Capability };
        var job = new TypedJob<string, string>(new(SyncApi.Sync.Key, SyncApi.Sync.Version),
            new(SyncApi.Sync.InputSchema), new(SyncApi.Sync.ResultSchema));
        int sends = 0;
        int handlers = 0;
        var firstSend = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var duplicate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var bindings = new WorkerBindings(service.Worker, service.Digest, capabilities);
        var worker = bindings.BindResumable(job, SyncApi.Sync.HandlerKey, async (context, input, token) =>
        {
            if (Interlocked.Increment(ref handlers) == 2) duplicate.SetResult();
            for (int i = 0; i < 3; i++)
            {
                input = await context.RunAsync($"page-{i}", dependency, SyncApiJson.Default.String, async ct =>
                {
                    await SynchronizeFirstSendAsync(ct);
                    return input + ".";
                }, "supplier.page.v1", token);
            }

            return input;
        }).Build();
        async Task SynchronizeFirstSendAsync(CancellationToken token)
        {
            if (Interlocked.Increment(ref sends) != 1)
            {
                return;
            }

            firstSend.SetResult();
            await duplicate.Task.WaitAsync(TimeSpan.FromSeconds(5), token);
        }

        var limits = new Dictionary<string, LocalPoolLimits>
        {
            ["work"] = new()
            {
                Pending = 4,
                PendingPerTenant = 4,
                Concurrency = 2,
                OperationQuotas = new Dictionary<string, LocalOperationQuota>
                {
                    [dependency.Name] = new() { MaximumConcurrent = 2, Burst = 3, StartsPerSecond = 1 },
                },
            },
        };
        await using var dispatcher = new LocalDispatcher(service.Dispatcher, worker, service.Digest, limits, capabilities: capabilities);
        var request = new LocalDispatchRequest<string>("tenant", Guid.NewGuid(), new("sync"), DateTimeOffset.UtcNow.AddMinutes(1), "start");
        var first = dispatcher.TryDispatch(job, request).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
        await firstSend.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var second = dispatcher.TryDispatchValue(job, request).Ticket;
        await Assert.That(await first.Completion.WaitAsync(TimeSpan.FromSeconds(5))).IsEqualTo("start...");
        await Assert.That(await second.Completion.AsTask().WaitAsync(TimeSpan.FromSeconds(5))).IsEqualTo("start...");
        await Assert.That(sends).IsEqualTo(3);
    }
}
