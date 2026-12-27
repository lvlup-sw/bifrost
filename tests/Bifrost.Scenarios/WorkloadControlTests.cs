using System.Collections.Concurrent;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Routes;

namespace Bifrost.Scenarios;

[Service("workload-controls")]
internal static partial class Controls
{
    public static Pool Work { get; } = new("work") { PerTenantConcurrency = 2 };
    public static Job<string, string> Run { get; } = new("run", 1) { Pool = Work };
}

public sealed class WorkloadControlTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);
    private static readonly TypedJob<string, string> Job = new(new(Controls.Run.Key, Controls.Run.Version),
        new(Controls.Run.InputSchema), new(Controls.Run.ResultSchema));

    [Test]
    public async Task IndependentLocalSubmissionsLeaveBulkGroupingAndRedeliveryToTheCaller()
    {
        var sends = new ConcurrentQueue<string>();
        await using var dispatcher = Host((item, _) =>
        {
            sends.Enqueue(item);
            return ValueTask.FromResult(item);
        });
        var inputs = new[] { "hot-1", "hot-2", "hot-3", "hot-4", "quiet-1", "hot-1" };
        var deliveries = inputs.Select(item => Guid.NewGuid()).ToArray();
        deliveries[^1] = deliveries[0];
        var results = await Task.WhenAll(inputs.Select((item, i) => Submit(dispatcher, item, deliveries[i]))).WaitAsync(Timeout);
        await Assert.That(results.SequenceEqual(inputs)).IsTrue();
        await Assert.That(sends.Count).IsEqualTo(6);
        await Assert.That(sends.Count(item => item == "hot-1")).IsEqualTo(2);
    }

    [Test]
    public async Task FixedTenantCapsLeaveEightSlotsIdleForOneBusyTenant()
    {
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var occupied = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int started = 0;
        await using var dispatcher = Host(async (item, ct) =>
        {
            if (Interlocked.Increment(ref started) == 2) occupied.TrySetResult();
            await release.Task.WaitAsync(ct);
            return item;
        });
        var renders = Enumerable.Range(0, 10).Select(n => Submit(dispatcher, $"render-{n}")).ToArray();
        try
        {
            await occupied.Task.WaitAsync(Timeout);
            var pool = dispatcher.ReadPoolConcurrency("work");
            await Assert.That(pool.Target - pool.Active).IsEqualTo(8);
        }
        finally
        {
            release.TrySetResult();
            await Task.WhenAll(renders).WaitAsync(Timeout);
        }
    }

    [Test]
    public async Task JoiningAllBuildsDelaysASuccessorThatOnlyDependsOnB()
    {
        var releaseA = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var started = new ConcurrentQueue<string>();
        await using var dispatcher = Host(async (item, ct) =>
        {
            started.Enqueue(item);
            if (item == "A") await releaseA.Task.WaitAsync(ct);
            return item;
        });
        var a = Submit(dispatcher, "A");
        var b = Submit(dispatcher, "B");
        var build = ContinueAfterJoinAsync();
        try
        {
            await b.WaitAsync(Timeout);
            await Assert.That(started.Contains("C")).IsFalse();
        }
        finally
        {
            releaseA.TrySetResult();
            await build.WaitAsync(Timeout);
        }

        await Assert.That(started.Count(item => item == "C")).IsEqualTo(1);

        async Task ContinueAfterJoinAsync()
        {
            var finished = await Task.WhenAll(a.WaitAsync(Timeout), b.WaitAsync(Timeout));
            if (finished[1] == "B") await Submit(dispatcher, "C");
        }
    }

    private static Task<string> Submit(LocalDispatcher host, string item, Guid? id = null) =>
        (host.TryDispatch(Job, new LocalDispatchRequest<string>("tenant", id ?? Guid.NewGuid(),
            new("run"), DateTimeOffset.UtcNow.AddMinutes(1), item)).Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion.WaitAsync(Timeout);

    private static LocalDispatcher Host(Func<string, CancellationToken, ValueTask<string>> handler)
    {
        var service = Controls.CompiledService;
        var bindings = new WorkerBindings(service.Worker, service.Digest)
            .Bind(Job, Controls.Run.HandlerKey, (_, item, ct) => handler(item, ct)).Build();
        return new LocalDispatcher(service.Dispatcher, bindings, service.Digest, new Dictionary<string, LocalPoolLimits>
        {
            ["work"] = new() { Concurrency = 10, Pending = 32, PendingPerTenant = 32 },
        });
    }
}
