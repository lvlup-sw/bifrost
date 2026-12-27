using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Time.Testing;
using Bifrost.Builders;
using Bifrost.Execution;
using Bifrost.Services.Compilation;

namespace Bifrost.Services.Tests;

public sealed partial class LocalExecutionTests
{
    [Test]
    public async Task LocalHostRegistersConfiguredDependenciesForPreflight()
    {
        var service = Service.Create("hosted-dependencies");
        var pool = service.Pool("work");
        var def = service.Job("render", 1, ValueSchema, ValueSchema).In(pool).Handler("render").RequiresDependency("renderer");
        var graph = ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var job = TypedJob<string, string>.From(def);
        var worker = new WorkerBindings(graph.Worker, graph.Digest)
            .Bind(job, "render", (_, input, _) => ValueTask.FromResult($"rendered:{input}")).Build();
        var clock = new FakeTimeProvider(Start);
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton<TimeProvider>(clock);
        builder.Services.AddBifrostHostProfile(HostProfile.Development);
        builder.Services.AddBifrostLocalExecution(graph, worker, new Dictionary<string, LocalPoolLimits>
        {
            ["work"] = new() { Pending = 4, PendingPerTenant = 4, Concurrency = 1, DependencyLimits = new Dictionary<string, int> { ["renderer"] = 1 } },
        });
        var host = builder.Build();
        await using var owner = (IAsyncDisposable)host;
        await host.StartAsync();

        var ticket = host.Services.GetRequiredService<LocalDispatcher>().TryDispatch(job, Request("tenant", "page", clock)).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(await ticket.Completion.WaitAsync(Timeout)).IsEqualTo("rendered:page");
        await host.StopAsync();
    }

    [Test]
    [Arguments(PoolOrdering.FirstInFirstOut, false)]
    [Arguments(PoolOrdering.PoolWidePriority, false)]
    [Arguments(PoolOrdering.TenantRotation, false)]
    [Arguments(PoolOrdering.TenantRotationRelaxedPriority, false)]
    [Arguments(PoolOrdering.TenantRotationRelaxedPriority, true)]
    public async Task NamedDependencySkipsBlockedWorkAndWakesTheNextPoolOnHandlerExit(PoolOrdering ordering, bool keyed)
    {
        var service = Service.Create("dependencies");
        var a = service.Pool("a").OrderBy(ordering);
        var b = service.Pool("b").OrderBy(ordering);
        static string Group(string value) => "shared";
        if (keyed)
        {
            a.FairnessKey("group", ValueSchema, Group);
            b.FairnessKey("group", ValueSchema, Group);
        }

        var first = service.Job("first", 1, ValueSchema, ValueSchema).In(a).Handler("first").RequiresDependency("renderer");
        var second = service.Job("second", 1, ValueSchema, ValueSchema).In(b).Handler("second").RequiresDependency("renderer");
        var plain = service.Job("plain", 1, ValueSchema, ValueSchema).In(b).Handler("plain");
        var graph = ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var firstJob = TypedJob<string, string>.From(first);
        var secondJob = TypedJob<string, string>.From(second);
        var plainJob = TypedJob<string, string>.From(plain);
        var otherPoolStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var clock = new FakeTimeProvider(Start);
        using var deadline = new CancellationTokenSource(Timeout);
        using var cancellation = new CancellationTokenSource();
        var worker = new WorkerBindings(graph.Worker, graph.Digest)
            .Bind(firstJob, "first", async (_, value, _) =>
            {
                if (value == "reacquire")
                {
                    if (!otherPoolStarted.Task.IsCompleted) throw new InvalidOperationException("The releasing pool stole the only permit.");
                    return value;
                }

                entered.TrySetResult();
                await release.Task.WaitAsync(deadline.Token);
                throw new InvalidOperationException(value);
            })
            .Bind(secondJob, "second", (_, value, _) =>
            {
                if (value == "blocked") otherPoolStarted.TrySetResult();
                return ValueTask.FromResult(value);
            })
            .Bind(plainJob, "plain", (_, value, _) => ValueTask.FromResult(value)).Build();
        var limits = new LocalPoolLimits
        {
            Pending = 4,
            PendingPerTenant = 4,
            Concurrency = 1,
            DependencyLimits = new Dictionary<string, int> { ["renderer"] = 1 },
            FairnessKey = keyed ? new() { Pending = 4, Concurrency = 1 } : null,
        };
        var both = new Dictionary<string, LocalPoolLimits> { ["a"] = limits, ["b"] = limits };
        LocalDispatcher Open() => new(graph.Dispatcher, worker, graph.Digest, both, clock, null, null,
            keyed ? [LocalFairnessBinding.Create("a", "group", ValueSchema, Group), LocalFairnessBinding.Create("b", "group", ValueSchema, Group)] : []);
        both["b"] = limits with { DependencyLimits = null };
        Assert.Throws<ArgumentException>(() => Open());
        both["b"] = limits with { DependencyLimits = new Dictionary<string, int> { ["renderer"] = 2 } };
        Assert.Throws<ArgumentException>(() => Open());
        both["b"] = limits;
        await using var host = Open();
        await using var isolated = Open();
        var holding = host.TryDispatch(firstJob, Request("tenant", "holding", clock)).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
        try
        {
            await entered.Task.WaitAsync(deadline.Token);
            var canceled = host.TryDispatch(secondJob, Request("tenant", "canceled", clock), cancellation.Token).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
            var blocked = host.TryDispatch(secondJob, Request("tenant", "blocked", clock)).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
            cancellation.Cancel();
            await Assert.That(canceled.Completion.IsCanceled).IsTrue();
            var free = host.TryDispatch(plainJob, Request("tenant", "plain", clock)).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(await free.Completion.WaitAsync(deadline.Token)).IsEqualTo("plain");
            var independent = isolated.TryDispatch(secondJob, Request("tenant", "isolated", clock)).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(await independent.Completion.WaitAsync(deadline.Token)).IsEqualTo("isolated");
            await Assert.That(blocked.Completion.IsCompleted).IsFalse();
            var samePool = host.TryDispatch(firstJob, Request("tenant", "reacquire", clock)).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
            release.TrySetResult();
            await Assert.That(await samePool.Completion.WaitAsync(deadline.Token)).IsEqualTo("reacquire");
            await Assert.That(await blocked.Completion.WaitAsync(deadline.Token)).IsEqualTo("blocked");
            await Assert.That(holding.Completion.IsFaulted).IsTrue();
        }
        finally
        {
            release.TrySetResult();
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task SharedDependencyHonorsCapacityUntilCanceledHandlersActuallyExit(bool keyed)
    {
        var service = Service.Create("dependency-capacity");
        var pool = service.Pool("work").PerTenantConcurrency(4);
        static string Group(string value) => "shared";
        if (keyed)
        {
            pool.OrderBy(PoolOrdering.TenantRotationRelaxedPriority).FairnessKey("group", ValueSchema, Group);
        }

        var def = service.Job("render", 1, ValueSchema, ValueSchema).In(pool).Handler("render").RequiresDependency("renderer");
        var graph = ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var job = TypedJob<string, string>.From(def);
        var twoEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int active = 0;
        var worker = new WorkerBindings(graph.Worker, graph.Digest).Bind(job, "render", async (_, input, _) =>
        {
            var count = Interlocked.Increment(ref active);
            if (count > 2) throw new InvalidOperationException("Dependency limit exceeded.");
            if (count == 2) twoEntered.TrySetResult();
            try
            {
                await release.Task.WaitAsync(Timeout);
                return input;
            }
            finally
            {
                Interlocked.Decrement(ref active);
            }
        }).Build();
        using var cancel = new CancellationTokenSource();
        var clock = new FakeTimeProvider(Start);
        var limits = new Dictionary<string, LocalPoolLimits>
        {
            ["work"] = new()
            {
                Pending = 4,
                PendingPerTenant = 4,
                Concurrency = 4,
                DependencyLimits = new Dictionary<string, int> { ["renderer"] = 2 },
                FairnessKey = keyed ? new() { Pending = 4, Concurrency = 4 } : null,
            },
        };
        await using var host = new LocalDispatcher(graph.Dispatcher, worker, graph.Digest, limits, clock, null, null,
            keyed ? [LocalFairnessBinding.Create(pool.Key, "group", ValueSchema, Group)] : []);
        var first = host.TryDispatch(job, Request("a", "first", clock), cancel.Token).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
        var second = host.TryDispatch(job, Request("b", "second", clock)).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
        try
        {
            await twoEntered.Task.WaitAsync(Timeout);
            cancel.Cancel();
            var third = host.TryDispatch(job, Request("c", "third", clock)).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
            var health = host.FindPoolHealth("work") ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(health.Pending).IsEqualTo(1);
            await Assert.That(health.Concurrency.Active).IsEqualTo(2);
            release.TrySetResult();
            await Assert.That(await third.Completion.WaitAsync(Timeout)).IsEqualTo("third");
            await Assert.That(await second.Completion.WaitAsync(Timeout)).IsEqualTo("second");
            await Assert.That(async () => await first.Completion.WaitAsync(Timeout)).Throws<OperationCanceledException>();
            await Assert.That(first.Completion.IsCanceled).IsTrue();
        }
        finally
        {
            release.TrySetResult();
        }
    }
}
