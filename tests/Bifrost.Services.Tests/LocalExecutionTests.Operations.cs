using System.Collections.Frozen;
using System.Collections.Concurrent;

using Microsoft.Extensions.Time.Testing;

using Bifrost.Builders;
using Bifrost.Execution;
using Bifrost.Services.Compilation;

namespace Bifrost.Services.Tests;

public sealed partial class LocalExecutionTests
{
    [Test]
    public async Task LaunchPermitAloneDoesNotMeterIndividualSends()
    {
        var service = Service.Create("launch-control");
        var pool = service.Pool("shared");
        var definition = service.Job("sync", 1, ValueSchema, ValueSchema).In(pool).Handler("sync").RequiresDependency("supplier");
        var graph = ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var job = TypedJob<string, string>.From(definition);
        var clock = new FakeTimeProvider(Start);
        var sends = new ConcurrentQueue<(Guid Attempt, int Step, DateTimeOffset Sent)>();
        var worker = new WorkerBindings(graph.Worker, graph.Digest).Bind(job, "sync", (context, input, _) =>
        {
            for (int i = 0; i < 3; ++i) sends.Enqueue((context.AttemptId, i, clock.GetUtcNow()));
            return ValueTask.FromResult(input);
        }).Build();
        var limits = Limits(4, 4, 2);
        limits["shared"] = limits["shared"] with { DependencyLimits = new Dictionary<string, int> { ["supplier"] = 1 } };
        await using var host = new LocalDispatcher(graph.Dispatcher, worker, graph.Digest, limits, clock);
        var a = host.TryDispatch(job, Request("a", "one", clock)).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
        var b = host.TryDispatch(job, Request("b", "two", clock)).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
        await Task.WhenAll(a.Completion, b.Completion).WaitAsync(Timeout);
        await Assert.That(sends.GroupBy(send => send.Attempt).Select(group => group.Count()).ToArray()).IsEquivalentTo(new[] { 3, 3 });
        await Assert.That(sends.Select(send => send.Sent).Distinct().Count()).IsEqualTo(1);
    }

    private static readonly OperationDependency Supplier = new("supplier");
    private static readonly HashSet<string> OperationCapabilities = [OperationDependency.Capability];

    [Test]
    public async Task QuotaParkingWithAFullQueueReleasesTheWorkerAndRetainsTheBound()
    {
        var clock = new FakeTimeProvider(Start);
        var service = Service.Create("parking");
        var job = TypedJob<string, string>.From(service.Job("sync", 1, ValueSchema, ValueSchema)
            .In(service.Pool("shared").PerTenantConcurrency(1)).Handler("sync").MeterOperations("supplier"));
        var graph = ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var proceed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = new WorkerBindings(graph.Worker, graph.Digest, OperationCapabilities)
            .BindResumable(job, "sync", async (context, input, token) =>
            {
                if (input == "queued") return input;
                for (int i = 0; i < 2; ++i)
                {
                    await context.RunAsync($"send-{i}", Supplier, LocalCommandJson.Default.String,
                        _ => ValueTask.FromResult(input), "v1", token);
                    entered.TrySetResult();
                    await proceed.Task.WaitAsync(token);
                }

                return input;
            }).Build();
        var limits = Limits(1, 1, 1);
        limits["shared"] = limits["shared"] with
        {
            OperationQuotas = new Dictionary<string, LocalOperationQuota>
            {
                ["supplier"] = new() { MaximumConcurrent = 1, Burst = 1, StartsPerSecond = 1 },
            },
        };
        await using var host = new LocalDispatcher(graph.Dispatcher, worker, graph.Digest, limits, clock, OperationCapabilities);
        using var timeout = new CancellationTokenSource(Timeout);
        var active = host.TryDispatch(job, Request("a", "active", clock), timeout.Token).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
        await entered.Task.WaitAsync(timeout.Token);
        var queued = host.TryDispatch(job, Request("a", "queued", clock), timeout.Token).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
        proceed.SetResult();
        await queued.Completion.WaitAsync(timeout.Token);
        await Assert.That(host.FindPoolHealth("shared")?.Pending).IsEqualTo(0);
        await Assert.That(host.WaitForIdleAsync(timeout.Token).IsCompleted).IsFalse();
        clock.Advance(TimeSpan.FromSeconds(1));
        await Assert.That(await active.Completion.WaitAsync(timeout.Token)).IsEqualTo("active");
    }

    [Test]
    public async Task MeteredWaitYieldsTheOnlyLocalWorkerAndReplaysWithoutSpendingAnotherStart()
    {
        var clock = new FakeTimeProvider(Start);
        var service = Service.Create("local-yield");
        var pool = service.Pool("shared").PerTenantConcurrency(1);
        var job = TypedJob<string, string>.From(service.Job("sync", 1, ValueSchema, ValueSchema)
            .In(pool).Handler("sync").MeterOperations("supplier", "other"));
        var graph = ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var first = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var sends = new ConcurrentQueue<string>();
        async ValueTask<string> Sync(JobAttemptContext context, string input, CancellationToken token)
        {
            ValueTask<string> Send(string key, string name) =>
                context.RunAsync(key, new(name), LocalCommandJson.Default.String, _ =>
                {
                    sends.Enqueue(key);
                    return ValueTask.FromResult(key);
                }, "v1", token);

            if (input == "other") return await Send("independent", "other");
            await Send("first", "supplier");
            first.TrySetResult();
            return await Send("second", "supplier");
        }

        Assert.Throws<InvalidOperationException>(() =>
            new WorkerBindings(graph.Worker, graph.Digest, OperationCapabilities).Bind(job, "sync", Sync));
        var worker = new WorkerBindings(graph.Worker, graph.Digest, OperationCapabilities).BindResumable(job, "sync", Sync).Build();
        var limits = Limits(4, 3, 1);
        var quota = new LocalOperationQuota { MaximumConcurrent = 1, Burst = 1, StartsPerSecond = 1 };
        limits["shared"] = limits["shared"] with
        {
            OperationQuotas = new Dictionary<string, LocalOperationQuota> { ["supplier"] = quota, ["other"] = quota },
        };
        await using var host = new LocalDispatcher(graph.Dispatcher, worker, graph.Digest, limits, clock, OperationCapabilities);
        using var lifetime = new CancellationTokenSource(Timeout);
        var pending = host.TryDispatch(job, Request("a", "wait", clock), lifetime.Token).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
        try
        {
            await first.Task.WaitAsync(lifetime.Token);
            var independent = host.TryDispatchValue(job, Request("a", "other", clock), lifetime.Token).Ticket;
            await Assert.That(await independent.Completion.AsTask().WaitAsync(lifetime.Token)).IsEqualTo("independent");
            await Assert.That(pending.Completion.IsCompleted).IsFalse();
            await Assert.That(host.WaitForIdleAsync(lifetime.Token).IsCompleted).IsFalse();
            clock.Advance(TimeSpan.FromSeconds(1));
            await Assert.That(await pending.Completion.WaitAsync(lifetime.Token)).IsEqualTo("second");
            await host.WaitForIdleAsync(lifetime.Token);
            await Assert.That(sends.ToArray()).IsEquivalentTo(["first", "independent", "second"]);
        }
        finally
        {
            await lifetime.CancelAsync();
        }
    }

    private static async Task WaitForParkAsync(LocalDispatcher host, string pool, CancellationToken token)
    {
        while (host.FindPoolHealth(pool) is not { Pending: 1, Concurrency.Active: 0 })
        {
            token.ThrowIfCancellationRequested();
            await Task.Yield();
        }
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task MeteredWaitDrainsSiblingsAndCancellationRemovesTheParkedAttempt(bool abort)
    {
        var clock = new FakeTimeProvider(Start);
        var service = Service.Create("cancel-wait");
        var job = TypedJob<string, string>.From(service.Job("sync", 1, ValueSchema, ValueSchema)
            .In(service.Pool("shared")).Handler("sync").MeterOperations("supplier"));
        var graph = ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var denied = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var sends = 0;
        async ValueTask<string> Sync(JobAttemptContext context, string input, CancellationToken token)
        {
            var sibling = context.RunAsync("first", Supplier, LocalCommandJson.Default.String, async ct =>
            {
                Interlocked.Increment(ref sends);
                await release.Task.WaitAsync(Timeout, ct);
                return input;
            }, "v1", token);
            try
            {
                return await context.RunAsync("second", Supplier, LocalCommandJson.Default.String, _ =>
                {
                    Interlocked.Increment(ref sends);
                    return ValueTask.FromResult(input);
                }, "v1", token);
            }
            finally
            {
                denied.TrySetResult();
                await sibling;
            }
        }

        var worker = new WorkerBindings(graph.Worker, graph.Digest, OperationCapabilities).BindResumable(job, "sync", Sync).Build();
        var limits = Limits(4, 3, 1);
        limits["shared"] = limits["shared"] with
        {
            OperationQuotas = new Dictionary<string, LocalOperationQuota>
            {
                ["supplier"] = new() { MaximumConcurrent = 1, Burst = 1, StartsPerSecond = 1 },
            },
        };
        await using var host = new LocalDispatcher(graph.Dispatcher, worker, graph.Digest, limits, clock, OperationCapabilities);
        using var lifetime = new CancellationTokenSource(Timeout);
        var ticket = host.TryDispatch(job, Request("a", "wait", clock), lifetime.Token).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
        await denied.Task.WaitAsync(lifetime.Token);
        await Assert.That(host.ReadPoolConcurrency("shared").Active).IsEqualTo(1);
        release.SetResult();
        await WaitForParkAsync(host, "shared", lifetime.Token);
        if (abort) await host.AbortAsync().WaitAsync(Timeout);
        else await lifetime.CancelAsync();
        await Assert.That(async () => await ticket.Completion.WaitAsync(Timeout)).Throws<OperationCanceledException>();
        await host.WaitForIdleAsync(default).WaitAsync(Timeout);
        clock.Advance(TimeSpan.FromSeconds(1));
        await Assert.That(sends).IsEqualTo(1);
        await Assert.That((host.FindPoolHealth("shared") ?? throw new InvalidOperationException("Expected non-null value.")).Pending).IsEqualTo(0);
    }

    /// <summary>Both jobs share the supplier's rate limit and replay without sending again.</summary>
    /// <remarks>
    /// A send is visible before the dispatcher arms its refill timer. Wait for both jobs to park or finish
    /// before advancing the clock so the next refill observes exactly one interval.
    /// </remarks>
    [Test]
    public async Task MeteredOperationsShareCreditAcrossTwoJobsAndReplayWithoutSending()
    {
        var clock = new FakeTimeProvider(Start);
        var service = Service.Create("metered");
        var pool = service.Pool("shared");
        var first = TypedJob<string, string>.From(service.Job("one", 1, ValueSchema, ValueSchema)
            .In(pool).Handler("one").MeterOperations("supplier"));
        var second = TypedJob<string, string>.From(service.Job("two", 1, ValueSchema, ValueSchema)
            .In(pool).Handler("two").MeterOperations("supplier"));
        var graph = ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var sends = System.Threading.Channels.Channel.CreateUnbounded<(Guid Effect, int Step, DateTimeOffset Sent)>();
        async ValueTask<string> Sync(JobAttemptContext context, string input, CancellationToken token)
        {
            for (int i = 0; i < 3; ++i)
            {
                int step = i;
                var value = await context.RunAsync($"send-{step}", Supplier, LocalCommandJson.Default.String, _ =>
                {
                    sends.Writer.TryWrite((context.EffectId, step, clock.GetUtcNow()));
                    return ValueTask.FromResult(input);
                }, "value.v1", token);
                if (value != input) throw new InvalidOperationException("Incorrect replay.");
            }

            return input;
        }

        Assert.Throws<NotSupportedException>(() => new WorkerBindings(graph.Worker, graph.Digest));
        var worker = new WorkerBindings(graph.Worker, graph.Digest, OperationCapabilities)
            .BindResumable(first, "one", Sync).BindResumable(second, "two", Sync).Build();
        var limits = Limits(8, 4, 2);
        LocalDispatcher Open() => new(graph.Dispatcher, worker, graph.Digest, limits, clock, OperationCapabilities);
        Assert.Throws<ArgumentException>(() => Open());
        var quotas = new Dictionary<string, LocalOperationQuota>
        {
            ["supplier"] = new() { Burst = 1, StartsPerSecond = 2, MaximumConcurrent = 2 },
        };
        limits["shared"] = limits["shared"] with { OperationQuotas = quotas };
        using var deadline = new CancellationTokenSource(Timeout);
        await using var host = Open();
        var one = Request("a", "one", clock);
        var two = Request("b", "two", clock);
        var a = host.TryDispatch(first, one, deadline.Token).Ticket!;
        var b = host.TryDispatch(second, two, deadline.Token).Ticket!;
        var seen = new HashSet<(Guid, int)>();
        for (int i = 0; i < 6; ++i)
        {
            var send = await sends.Reader.ReadAsync(deadline.Token);
            await Assert.That(send.Sent).IsEqualTo(Start.AddMilliseconds(i * 500));
            await Assert.That(seen.Add((send.Effect, send.Step))).IsTrue();
            while (host.ReadPoolConcurrency("shared").Active != 0)
            {
                deadline.Token.ThrowIfCancellationRequested();
                await Task.Yield();
            }

            await Assert.That(sends.Reader.TryPeek(out _)).IsFalse();
            if (i < 5) clock.Advance(TimeSpan.FromMilliseconds(500));
        }

        await Task.WhenAll(a.Completion, b.Completion).WaitAsync(deadline.Token);
        await host.TryDispatch(first, one, deadline.Token).Ticket!.Completion.WaitAsync(deadline.Token);
        await host.TryDispatch(second, two, deadline.Token).Ticket!.Completion.WaitAsync(deadline.Token);
        await Assert.That(sends.Reader.TryPeek(out _)).IsFalse();
    }

    [Test]
    public async Task MeteredOperationHoldsConcurrencyUntilActualExitAndOtherSuppliersProgress()
    {
        var clock = new FakeTimeProvider(Start);
        var service = Service.Create("operation-fences");
        var pool = service.Pool("shared").PerTenantConcurrency(4);
        var job = TypedJob<string, string>.From(service.Job("one", 1, ValueSchema, ValueSchema)
            .In(pool).Handler("one").MeterOperations("supplier", "other"));
        var graph = ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var blocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var sends = new ConcurrentQueue<string>();
        async ValueTask<string> Sync(JobAttemptContext context, string input, CancellationToken token)
        {
            if (input == "blocked") blocked.TrySetResult();
            return await context.RunAsync("send", new(input == "other" ? "other" : "supplier"), LocalCommandJson.Default.String, async _ =>
            {
                sends.Enqueue(input);
                if (input == "holding")
                {
                    entered.SetResult();
                    await release.Task.WaitAsync(Timeout);
                }

                return input;
            }, "value.v1", token);
        }

        var worker = new WorkerBindings(graph.Worker, graph.Digest, OperationCapabilities).BindResumable(job, "one", Sync).Build();
        var limits = Limits(8, 4, 4);
        var quota = new LocalOperationQuota { MaximumConcurrent = 1, StartsPerSecond = 1, Burst = 4 };
        limits["shared"] = limits["shared"] with
        {
            OperationQuotas = new Dictionary<string, LocalOperationQuota> { ["supplier"] = quota, ["other"] = quota },
        };
        await using var host = new LocalDispatcher(graph.Dispatcher, worker, graph.Digest, limits, clock, OperationCapabilities);
        using var cancellation = new CancellationTokenSource();
        var holding = host.TryDispatch(job, Request("a", "holding", clock), cancellation.Token).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
        await entered.Task.WaitAsync(Timeout);
        cancellation.Cancel();
        using var followers = new CancellationTokenSource(Timeout);
        var next = host.TryDispatch(job, Request("b", "blocked", clock), followers.Token).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
        try
        {
            await blocked.Task.WaitAsync(Timeout);
            await (host.TryDispatch(job, Request("b", "other", clock), followers.Token).Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion.WaitAsync(Timeout);
            await Assert.That(sends.ToArray()).IsEquivalentTo(["holding", "other"]);
        }
        finally
        {
            release.TrySetResult();
        }

        await next.Completion.WaitAsync(Timeout);
        await Assert.That(async () => await holding.Completion.WaitAsync(Timeout)).Throws<OperationCanceledException>();
        await Assert.That(holding.Completion.IsCanceled).IsTrue();
        await Assert.That(sends.Last()).IsEqualTo("blocked");
    }

    [Test]
    public async Task MeteredOperationsRejectStaleForeignRecursiveAndIncompatibleStepsBeforeSending()
    {
        var clock = new FakeTimeProvider(Start);
        var service = Service.Create("authority");
        var pool = service.Pool("shared");
        var job = TypedJob<string, string>.From(service.Job("sync", 1, ValueSchema, ValueSchema)
            .In(pool).Handler("sync").MeterOperations("supplier", "other"));
        var graph = ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        int sends = 0;
        JobAttemptContext? captured = null;
        ValueTask<string> Send(CancellationToken token)
        {
            Interlocked.Increment(ref sends);
            return ValueTask.FromResult("page");
        }

        Task<string> Call(JobAttemptContext context, string step = "page", string supplier = "supplier", string schema = "v1")
            => context.RunAsync(step, new(supplier), LocalCommandJson.Default.String, Send, schema).AsTask();

        async ValueTask<string> Sync(JobAttemptContext context, string input, CancellationToken token)
        {
            captured = context;
            await Assert.ThrowsAsync<InvalidOperationException>(() => Call(context with { Tenant = "other" }));
            await Assert.ThrowsAsync<InvalidOperationException>(() => Call(context with { AttemptId = Guid.NewGuid() }));
            await Assert.ThrowsAsync<InvalidOperationException>(() => Call(context, supplier: "denied"));
            await Assert.ThrowsAsync<InvalidOperationException>(() => Call(context with { StepMemoizer = null }));
            await context.RunAsync("ordinary", LocalCommandJson.Default.String, _ => ValueTask.FromResult(input), cancellationToken: token);
            await Assert.ThrowsAsync<InvalidOperationException>(() => Call(context, "ordinary"));
            await context.RunAsync("page", Supplier, LocalCommandJson.Default.String, async ct =>
            {
                await Assert.ThrowsAsync<InvalidOperationException>(() => Call(context, "nested"));
                return await Send(ct);
            }, "v1", token);
            await Assert.ThrowsAsync<InvalidOperationException>(() => Call(context, supplier: "other"));
            await Assert.ThrowsAsync<InvalidOperationException>(() => Call(context, schema: "v2"));
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                context.RunAsync("page", LocalCommandJson.Default.String, Send, cancellationToken: token).AsTask());
            return input;
        }

        var worker = new WorkerBindings(graph.Worker, graph.Digest, OperationCapabilities).BindResumable(job, "sync", Sync).Build();
        var limits = Limits(4, 4, 2);
        var quota = new LocalOperationQuota { MaximumConcurrent = 1, Burst = 1, StartsPerSecond = 1 };
        limits["shared"] = limits["shared"] with
        {
            OperationQuotas = new Dictionary<string, LocalOperationQuota> { ["supplier"] = quota, ["other"] = quota },
        };
        await using var host = new LocalDispatcher(graph.Dispatcher, worker, graph.Digest, limits, clock, OperationCapabilities);
        using var timeout = new CancellationTokenSource(Timeout);
        await (host.TryDispatch(job, Request("a", "work", clock), timeout.Token).Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion.WaitAsync(timeout.Token);
        await Assert.ThrowsAsync<ObjectDisposedException>(() => Call(TestValue.Required(captured), "stale"));
        await Assert.That(sends).IsEqualTo(1);
    }

    [Test]
    public async Task MeteredAndLaunchConsumersShareOneBucketAcrossPools()
    {
        var clock = new FakeTimeProvider(Start);
        var service = Service.Create("shared-credit");
        var first = TypedJob<string, string>.From(service.Job("a", 1, ValueSchema, ValueSchema)
            .In(service.Pool("launch")).Handler("a").RequiresDependency("supplier"));
        var second = TypedJob<string, string>.From(service.Job("b", 1, ValueSchema, ValueSchema)
            .In(service.Pool("inline")).Handler("b").MeterOperations("supplier"));
        var graph = ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = new WorkerBindings(graph.Worker, graph.Digest, OperationCapabilities)
            .Bind(first, "a", (_, input, _) => ValueTask.FromResult(input))
            .BindResumable(second, "b", (context, input, token) =>
            {
                var pending = context.RunAsync("send", Supplier, LocalCommandJson.Default.String, _ => ValueTask.FromResult(input), "v1", token);
                entered.TrySetResult();
                return pending;
            }).Build();
        var quota = new LocalOperationQuota { MaximumConcurrent = 2, Burst = 1, StartsPerSecond = 2 };
        var basic = Limits(4, 4, 2)["shared"];
        var limits = new Dictionary<string, LocalPoolLimits>
        {
            ["launch"] = basic with { DependencyLimits = new Dictionary<string, int> { ["supplier"] = 1 } },
            ["inline"] = basic with { OperationQuotas = new Dictionary<string, LocalOperationQuota> { ["supplier"] = quota } },
        };
        LocalDispatcher Open() => new(graph.Dispatcher, worker, graph.Digest, limits, clock, OperationCapabilities);
        Assert.Throws<ArgumentException>(() => Open());
        limits["launch"] = basic with { DependencyLimits = new Dictionary<string, int> { ["supplier"] = 2 } };
        await using var host = Open();
        using var timeout = new CancellationTokenSource(Timeout);
        await (host.TryDispatch(first, Request("a", "first", clock), timeout.Token).Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion.WaitAsync(timeout.Token);
        var inline = host.TryDispatch(second, Request("a", "second", clock), timeout.Token).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
        await entered.Task.WaitAsync(timeout.Token);
        await WaitForParkAsync(host, "inline", timeout.Token);
        await Assert.That(inline.Completion.IsCompleted).IsFalse();
        var launch = host.TryDispatch(first, Request("a", "third", clock), timeout.Token).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
        clock.Advance(TimeSpan.FromMilliseconds(500));
        await inline.Completion.WaitAsync(timeout.Token);
        await Assert.That(launch.Completion.IsCompleted).IsFalse();
        var parked = host.TryDispatch(second, Request("a", "fourth", clock), timeout.Token).Ticket ?? throw new InvalidOperationException("Expected non-null value.");
        await WaitForParkAsync(host, "inline", timeout.Token);
        clock.Advance(TimeSpan.FromMilliseconds(500));
        await launch.Completion.WaitAsync(timeout.Token);
        clock.Advance(TimeSpan.FromMilliseconds(500));
        await parked.Completion.WaitAsync(timeout.Token);
    }

    [Test]
    public async Task RejectsCircularLaunchAndInlineAcquisition()
    {
        var service = Service.Create("cycle");
        var pool = service.Pool("shared");
        service.Job("a", 1, ValueSchema, ValueSchema).In(pool).Handler("a").RequiresDependency("x").MeterOperations("y");
        service.Job("b", 1, ValueSchema, ValueSchema).In(pool).Handler("b").RequiresDependency("y").MeterOperations("x");
        var result = ServiceCompiler.Compile(service.Build());
        await Assert.That(result.Diagnostics.Any(d => d.Code == "BF127")).IsTrue();
        await Assert.That(result.Service).IsNull();
    }

    // The first call fails after the handler has returned. Its sibling must acquire the same
    // memo gate and hit the empty bucket before the attempt can publish a successful result.
    [Test]
    public async Task MeteredAttemptObservesAQuotaWaitDiscoveredWhileDraining()
    {
        var memoizer = new InMemoryAttemptStepMemoizer(1);
        var operations = new LocalOperations(memoizer);
        var quota = new LocalOperationQuota { MaximumConcurrent = 1, Burst = 1, StartsPerSecond = 1 };
        var permits = new Dictionary<string, LocalDependency> { ["supplier"] = new(1, new Lock(), new FakeTimeProvider(Start), quota) };
        var release = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = new List<Task<string>>();
        var handler = operations.Bind<string, string>(permits.ToFrozenDictionary(), (context, input, token) =>
        {
            calls.Add(context.RunAsync("page", Supplier, LocalCommandJson.Default.String,
                _ => new ValueTask<string>(release.Task), "page.v1", token).AsTask());
            calls.Add(context.RunAsync("page", Supplier, LocalCommandJson.Default.String,
                _ => ValueTask.FromResult("unexpected"), "page.v1", token).AsTask());
            return ValueTask.FromResult(input);
        });
        var issued = new JobAttemptContext("tenant", Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(), new("sync"))
        {
            StepMemoizer = memoizer,
        };
        using var deadline = new CancellationTokenSource(Timeout);
        var attempt = handler(issued, "premature", deadline.Token).AsTask();
        await Assert.That(attempt.IsCompleted).IsFalse();
        release.SetException(new InvalidOperationException("first send failed"));
        var failure = await Assert.That(async () => await attempt.WaitAsync(deadline.Token)).Throws<InvalidOperationException>();
        await Assert.That(failure?.Message).IsEqualTo("A quota wait requires local dispatch.");
        var sent = await Assert.That(async () => await calls[0].WaitAsync(deadline.Token)).Throws<InvalidOperationException>();
        await Assert.That(sent?.Message).IsEqualTo("first send failed");
        var waited = await Assert.That(async () => await calls[1].WaitAsync(deadline.Token)).Throws<Exception>();
        await Assert.That(waited?.Message).IsEqualTo("Waiting for a supplier quota.");
    }

    [Test]
    public async Task LiveOperationKeepsOneGateUnderMemoEvictionPressure()
    {
        var memoizer = new InMemoryAttemptStepMemoizer(1);
        var operations = new LocalOperations(memoizer);
        var quota = new LocalOperationQuota { MaximumConcurrent = 2, Burst = 2, StartsPerSecond = 1 };
        var permits = new Dictionary<string, LocalDependency> { ["supplier"] = new(2, new Lock(), TimeProvider.System, quota) };
        var invoked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int sends = 0;
        var handler = operations.Bind<string, string>(permits.ToFrozenDictionary(), (context, input, token) =>
            context.RunAsync("page", Supplier, LocalCommandJson.Default.String, async ct =>
            {
                Interlocked.Increment(ref sends);
                invoked.TrySetResult();
                await release.Task.WaitAsync(Timeout, ct);
                return input;
            }, "page.v1", token));
        var issued = new JobAttemptContext("tenant", Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(), new("sync"))
        {
            StepMemoizer = memoizer,
        };
        using var deadline = new CancellationTokenSource(Timeout);
        var first = handler(issued, "first", deadline.Token);
        await invoked.Task.WaitAsync(Timeout);
        try
        {
            await ProcessItemAsync(release, handler, issued, deadline, first);
        }
        finally
        {
            release.TrySetResult();
        }

        await Assert.That(sends).IsEqualTo(1);

        static async ValueTask ProcessItemAsync(
            TaskCompletionSource release,
            Func<JobAttemptContext, string, CancellationToken, ValueTask<string>> handler,
            JobAttemptContext issued,
            CancellationTokenSource deadline,
            ValueTask<string> first)
        {
            for (int i = 0; i < 3; ++i)
                await issued.RunAsync($"other-{i}", LocalCommandJson.Default.String, _ => ValueTask.FromResult("ok"));
            for (int i = 0; i < 3; ++i)
                await (issued with { EffectId = Guid.NewGuid() }).RunAsync("step", LocalCommandJson.Default.String, _ => ValueTask.FromResult("ok"));

            var duplicate = handler(issued with { AttemptId = Guid.NewGuid() }, "duplicate", deadline.Token);
            release.TrySetResult();
            await Assert.That(await first.AsTask().WaitAsync(deadline.Token)).IsEqualTo("first");
            await Assert.That(await duplicate.AsTask().WaitAsync(deadline.Token)).IsEqualTo("first");
        }
    }
}
