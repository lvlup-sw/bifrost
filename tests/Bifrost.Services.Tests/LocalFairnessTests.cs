using System.Collections.Concurrent;
using System.Diagnostics.Metrics;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Time.Testing;

using Bifrost.Builders;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Services.Tests;

public sealed partial class LocalFairnessTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    [Test]
    [Arguments(PoolOrdering.TenantRotation, 0)]
    [Arguments(PoolOrdering.TenantRotationRelaxedPriority, 1)]
    [Arguments(PoolOrdering.TenantRotationRelaxedPriority, 8)]
    [Arguments(PoolOrdering.TenantRotationRelaxedPriority, 1024)]
    [Arguments(PoolOrdering.TenantRotationRelaxedPriority, 16)]
    [NotInParallel]
    public async Task AFullKeyLeavesTheOtherWorkerFreeAndRanksOnlyEligibleWork(PoolOrdering ordering, int stripes)
    {
        var (compiled, job, fairness) = Compile(ordering);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var firstStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var sameKey = new ConcurrentQueue<int>();
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(job, "keyed.worker", async (context, item, ct) =>
            {
                if (context.Tenant == "first-tenant" && item.Key == "A")
                {
                    sameKey.Enqueue(item.Number);
                }

                if (item.Holds)
                {
                    (item.Key == "A" ? firstStarted : secondStarted).TrySetResult();
                    await release.Task.WaitAsync(ct);
                }

                return item.Number;
            }).Build();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddBifrostHostProfile(HostProfile.Development);
        builder.Services.AddBifrostKeyedLocalExecution(compiled, worker, Limits(stripes == 0 ? null : stripes), fairness: [fairness]);
        var host = builder.Build();
        await using var owner = (IAsyncDisposable)host;
        await host.StartAsync();
        var dispatcher = host.Services.GetRequiredService<LocalDispatcher>();
        await Assert.That(dispatcher.GetRelaxedTopology("documents")?.StripeCount).IsEqualTo(stripes == 0 ? (int?)null : stripes);
        long? blocked = null;
        using var listener = new MeterListener
        {
            InstrumentPublished = static (instrument, owner) =>
            {
                if (instrument.Meter.Name == "Bifrost.Execution" && instrument.Name == "bifrost.orchestrator.queue.blocked")
                {
                    owner.EnableMeasurementEvents(instrument);
                }
            },
        };
        listener.SetMeasurementEventCallback<long>((_, value, _, _) => blocked = value);
        listener.Start();

        var completed = new List<LocalAdmission<int>>();
        try
        {
            completed.Add(Submit("A", 1, holds: true));
            await firstStarted.Task.WaitAsync(Timeout);
            for (int number = 2; number <= 4; number++)
            {
                completed.Add(Submit("A", number, workClass: number == 4 ? PoolWorkClass.Interactive : PoolWorkClass.Batch));
            }

            await Assert.That(Submit("A", 5).Outcome).IsEqualTo(LocalAdmissionOutcome.FairnessKeyFull);
            listener.RecordObservableInstruments();
            await Assert.That(blocked).IsEqualTo(3L);
            await Assert.That(await (Submit("B", 1).Ticket ?? throw new InvalidOperationException("Expected non-null value.")).Completion.WaitAsync(Timeout)).IsEqualTo(1);
            await Assert.That(await TestValue.Required(Submit("A", 9, tenant: "second-tenant").Ticket).Completion.WaitAsync(Timeout)).IsEqualTo(9);
            await Assert.That(TestValue.Required(completed[0].Ticket).Completion.IsCompleted).IsFalse();
            completed.Add(Submit("B", 2, holds: true));
            await secondStarted.Task.WaitAsync(Timeout);
            for (int number = 0; number < 13; number++)
            {
                completed.Add(Submit($"C{number}", number));
            }

            await Assert.That(Submit("A", 6).Outcome).IsEqualTo(LocalAdmissionOutcome.PoolFull);
            await Assert.That(Submit("D", 0).Outcome).IsEqualTo(LocalAdmissionOutcome.PoolFull);
            await Assert.That(completed.All(item => item.Outcome == LocalAdmissionOutcome.Accepted)).IsTrue();
            release.SetResult();
            foreach (var item in completed)
            {
                await item.Ticket!.Completion.WaitAsync(Timeout);
            }

            if (stripes <= 1)
            {
                await Assert.That(sameKey.ToArray().SequenceEqual([1, 4, 2, 3])).IsTrue();
            }
            else
            {
                await Assert.That(sameKey.ToArray()).IsEquivalentTo([1, 2, 3, 4]);
            }

            listener.RecordObservableInstruments();
            await Assert.That(blocked).IsEqualTo(0L);
        }
        finally
        {
            release.TrySetResult();
            await host.StopAsync();
        }

        LocalAdmission<int> Submit(string key, int number, bool holds = false, string tenant = "first-tenant",
            PoolWorkClass workClass = PoolWorkClass.Default) =>
            dispatcher.TryDispatch(job, new(tenant, Guid.NewGuid(), new($"{key}-{number}"), DateTimeOffset.UtcNow.AddMinutes(1),
                new Turn(key, number, holds)) { Class = workClass });
    }

    [Test]
    public async Task HostedAutoscalingUsesReadyAndTotalBacklogsWithStrictWatermarksAndCooldown()
    {
        const string pool = "documents";
        var (compiled, job, fairness) = Compile();
        var clock = new AutoscalingClock();
        var tick = TimeSpan.FromSeconds(1);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(job, "keyed.worker", async (_, item, ct) =>
            {
                if (item.Holds)
                {
                    entered.TrySetResult();
                    await release.Task.WaitAsync(ct);
                }

                return item.Number;
            }).Build();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton<TimeProvider>(clock);
        builder.Services.AddBifrostHostProfile(HostProfile.Development);
        builder.Services.AddBifrostKeyedLocalExecution(compiled, worker, new Dictionary<string, LocalPoolLimits>
        {
            [pool] = new()
            {
                Pending = 10,
                PendingPerTenant = 10,
                Concurrency = 2,
                FairnessKey = new() { Pending = 5, Concurrency = 1 },
                Autoscaling = new()
                {
                    MinimumConcurrency = 1,
                    LowWatermark = 0.3,
                    HighWatermark = 0.4,
                    ScaleUpStep = int.MaxValue,
                    CheckInterval = tick,
                    Cooldown = 5 * tick,
                },
            },
        }, fairness: [fairness]);
        var host = builder.Build();
        await using var owner = (IAsyncDisposable)host;
        using var deadline = new CancellationTokenSource(Timeout);
        var ct = deadline.Token;
        await host.StartAsync(ct);
        var local = host.Services.GetRequiredService<LocalDispatcher>();

        try
        {
            await Assert.That(local.ReadPoolConcurrency(pool)).IsEqualTo(new LocalPoolConcurrency(1, 0, 2));
            var first = Submit("A", 1, holds: true);
            await entered.Task.WaitAsync(ct);
            var hot = Enumerable.Range(2, 5).Select(number => Submit("A", number)).ToArray();
            clock.Advance(tick);
            await Assert.That(local.ReadPoolConcurrency(pool).Target).IsEqualTo(1);

            var other = Enumerable.Range(1, 4).Select(number => Submit($"B{number}", number)).ToList();
            clock.Advance(tick);
            await Assert.That(local.ReadPoolConcurrency(pool).Target).IsEqualTo(1);
            other.Add(Submit("B5", 5));
            clock.FailNextTimestamp();
            clock.Advance(tick);
            await Assert.That(local.ReadPoolConcurrency(pool).Target).IsEqualTo(1);
            clock.Advance(tick);
            await Assert.That(local.ReadPoolConcurrency(pool).Target).IsEqualTo(2);
            await Assert.That(await Task.WhenAll(other).WaitAsync(ct)).IsEquivalentTo([1, 2, 3, 4, 5]);

            clock.Advance(5 * tick);
            await Assert.That(local.ReadPoolConcurrency(pool).Target).IsEqualTo(2);
            release.TrySetResult();
            await Assert.That(await first.WaitAsync(ct)).IsEqualTo(1);
            await Assert.That(await Task.WhenAll(hot).WaitAsync(ct)).IsEquivalentTo([2, 3, 4, 5, 6]);
            clock.Advance(tick);
            await Assert.That(local.ReadPoolConcurrency(pool).Target).IsEqualTo(1);

            local.SetPoolConcurrencyTarget(pool, 2);
            clock.Advance(4 * tick);
            await Assert.That(local.ReadPoolConcurrency(pool).Target).IsEqualTo(2);
            clock.Advance(tick);
            await Assert.That(local.ReadPoolConcurrency(pool).Target).IsEqualTo(1);
            local.SetPoolConcurrencyTarget(pool, 0);
            var paused = Enumerable.Range(1, 5).Select(number => Submit($"C{number}", number)).ToArray();
            clock.Advance(10 * tick);
            await Assert.That(local.ReadPoolConcurrency(pool)).IsEqualTo(new LocalPoolConcurrency(0, 0, 2));
            await Assert.That(paused.All(task => !task.IsCompleted)).IsTrue();
            local.SetPoolConcurrencyTarget(pool, 2);
            await Assert.That(await Task.WhenAll(paused).WaitAsync(ct)).IsEquivalentTo([1, 2, 3, 4, 5]);
            await host.StopAsync(ct);
            clock.Advance(10 * tick);
            await Assert.That(local.ReadPoolConcurrency(pool).Target).IsEqualTo(2);
        }
        finally
        {
            release.TrySetResult();
        }

        Task<int> Submit(string key, int number, bool holds = false) =>
            local.TryDispatch(job, new("tenant", Guid.NewGuid(), new($"{key}-{number}"), clock.GetUtcNow().AddMinutes(1),
                new Turn(key, number, holds)), ct).Ticket?.Completion
            ?? throw new InvalidOperationException("Expected a local admission ticket.");
    }

    [Test]
    public async Task KeyedPoolRejectsAMismatchedProjectionAtSetup()
    {
        var (compiled, job, _) = Compile();
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(job, "keyed.worker", (_, turn, _) => ValueTask.FromResult(turn.Number)).Build();
        var other = LocalFairnessBinding.Create("documents", "wrong.key", new Schema<Turn>("turn.input"), KeyOf);
        var failure = Assert.Throws<ArgumentException>(() => new LocalDispatcher(compiled.Dispatcher, worker, compiled.Digest,
            Limits(), clock: null, capabilities: null, schedules: null, fairness: [other]));
        await Assert.That(failure!.Message).Contains("matching fairness projection");
    }

    private static (CompiledService Service, TypedJob<Turn, int> Job, LocalFairnessBinding Fairness) Compile(PoolOrdering ordering = PoolOrdering.TenantRotation, int capacity = 64, int tenantLimit = 2)
    {
        var definition = Service.Create("arbitrary-key");
        var input = new Schema<Turn>("turn.input");
        var pool = definition.Pool("documents").OrderBy(ordering).PendingCapacity(capacity, 1, capacity).PerTenantConcurrency(tenantLimit).FairnessKey("document.key", input, KeyOf);
        var job = definition.Job("turn", 1, input, new Schema<int>("turn.output")).In(pool).Handler("keyed.worker");
        return (ServiceCompiler.Compile(definition.Build()).Service ?? throw new InvalidOperationException("Expected non-null value."), TypedJob<Turn, int>.From(job),
            LocalFairnessBinding.Create(pool.Key, "document.key", input, KeyOf));
    }

    private static IReadOnlyDictionary<string, LocalPoolLimits> Limits(int? stripes = null) => new Dictionary<string, LocalPoolLimits>
    {
        ["documents"] = new() { Pending = 16, PendingPerTenant = 16, Concurrency = 2, InteractiveBoost = TimeSpan.FromMinutes(1), FairnessKey = new() { Pending = 3, Concurrency = 1 }, RelaxedStripeCount = stripes },
    };

    private static string KeyOf(Turn item) => item.Key;

    private sealed record Turn(string Key, int Number, bool Holds);

    private sealed class AutoscalingClock : FakeTimeProvider
    {
        private int failNext;

        internal void FailNextTimestamp() => Interlocked.Exchange(ref this.failNext, 1);

        public override long GetTimestamp() => Interlocked.Exchange(ref this.failNext, 0) == 1
            ? throw new InvalidOperationException("Clock unavailable for this evaluation.")
            : base.GetTimestamp();
    }
}
