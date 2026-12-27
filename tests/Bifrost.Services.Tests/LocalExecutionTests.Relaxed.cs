using System.Collections.Concurrent;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Time.Testing;

using Bifrost.Builders;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

namespace Bifrost.Services.Tests;

public sealed partial class LocalExecutionTests
{
    [Test]
    [Arguments(1, 4)]
    [Arguments(2, 8)]
    [Arguments(6, 32)]
    [Arguments(256, 1024)]
    [Arguments(int.MaxValue, 1024)]
    public async Task AutomaticRelaxedStripeSizingMatchesTheLegacyVectors(int input, int expected)
    {
        var topology = new RelaxedDispatchTopology(input);

        await Assert.That(topology.StripeCount).IsEqualTo(expected);
        await Assert.That(topology.SizingInput).IsEqualTo(input);
        await Assert.That(topology.ExplicitSizing).IsFalse();
        await Assert.That(RelaxedDispatchTopology.AlgorithmVersion).IsEqualTo(1);
    }

    [Test]
    [Arguments(1)]
    [Arguments(16)]
    [Arguments(1024)]
    public async Task ExplicitRelaxedStripeSizingIsIndependentOfHostSize(int count)
    {
        var small = new RelaxedDispatchTopology(1, count);
        var large = new RelaxedDispatchTopology(6, count);

        await Assert.That(small.ExplicitSizing).IsTrue();
        await Assert.That(small.StripeCount).IsEqualTo(count);
        await Assert.That(small.GetStripe(101)).IsEqualTo(large.GetStripe(101));
    }

    [Test]
    [Arguments(-1)]
    [Arguments(0)]
    [Arguments(3)]
    [Arguments(1025)]
    [Arguments(2048)]
    public async Task InvalidRelaxedStripeCountsAreRejected(int count)
    {
        var rejected = Assert.Throws<ArgumentOutOfRangeException>(() => new RelaxedDispatchTopology(1, count));
        await Assert.That(rejected!.ParamName).IsEqualTo("stripeCount");
    }

    [Test]
    public async Task RelaxedSelectionSamplesWithReplacementAndFindsTheFirstEligibleStripeOnAMiss()
    {
        var topology = new RelaxedDispatchTopology(1, 16);
        await Assert.That(topology.GetStripe(1)).IsEqualTo(5);
        await Assert.That(topology.GetStripe(2)).IsEqualTo(10);
        await Assert.That(topology.GetStripe(3)).IsEqualTo(0);

        var first = new StripeEntry("global best", new(1, 1));
        var second = new StripeEntry("sample", new(2, 2));
        var heads = new Dictionary<int, StripeEntry> { [5] = first, [10] = second };
        var probed = new List<int>();

        await Assert.That(topology.SelectEligible(Head, Rank, new ScriptedRandom(10, 10))).IsEqualTo(second);
        await Assert.That(probed.SequenceEqual([10])).IsTrue();
        await Assert.That(topology.SelectEligible(Head, Rank, new ScriptedRandom(10, 5))).IsEqualTo(first);
        heads.Remove(10);
        await Assert.That(topology.SelectEligible(Head, Rank, new ScriptedRandom(10, 10, 10))).IsEqualTo(first);

        var fallback = new StripeEntry("first observed", new(9, 3));
        heads[1] = fallback;
        probed.Clear();
        await Assert.That(topology.SelectEligible(Head, Rank, new ScriptedRandom(10, 11, 15))).IsEqualTo(fallback);
        await Assert.That(probed.SequenceEqual([10, 11, 15, 0, 1])).IsTrue();

        StripeEntry? Head(int stripe)
        {
            probed.Add(stripe);
            return heads.GetValueOrDefault(stripe);
        }

        static DispatchRank Rank(StripeEntry entry) => entry.Rank;
    }

    [Test]
    public async Task NormalRelaxedHostPreservesTenantEligibilityAndReturnsTheBoundTopology()
    {
        var fixture = Compile(PoolOrdering.TenantRotationRelaxedPriority);
        var portable = ServiceCompiler.CompileJson(fixture.Service.PortableJson).Service ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(portable.Digest).IsEqualTo(fixture.Service.Digest);
        var clock = new FakeTimeProvider(Start);
        var observed = new ConcurrentQueue<string>();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = Bind(fixture, async (context, input, cancellationToken) =>
        {
            observed.Enqueue($"{context.Tenant}:{input}");
            if (input == "running")
            {
                started.TrySetResult();
                await release.Task.WaitAsync(Timeout, cancellationToken);
            }

            return input;
        });

        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddBifrostHostProfile(HostProfile.Development);
        builder.Services.AddSingleton<TimeProvider>(clock);
        builder.Services.AddBifrostLocalExecution(portable, worker, new Dictionary<string, LocalPoolLimits>
        {
            ["shared"] = new() { Pending = 4, PendingPerTenant = 2, Concurrency = 2, InteractiveBoost = TimeSpan.FromSeconds(10), RelaxedStripeCount = 16 },
        });
        var host = builder.Build();
        await using var owner = (IAsyncDisposable)host;
        await host.StartAsync();
        var local = host.Services.GetRequiredService<LocalDispatcher>();
        var topology = local.GetRelaxedTopology("shared") ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(topology.StripeCount).IsEqualTo(16);
        await Assert.That(topology.SizingInput).IsEqualTo(Environment.ProcessorCount);
        await Assert.That(topology.ExplicitSizing).IsTrue();

        using var cancellation = new CancellationTokenSource();
        var running = local.TryDispatch(fixture.First, Request("a", "running", clock));
        try
        {
            await started.Task.WaitAsync(Timeout);
            var cancel = local.TryDispatch(fixture.First, Request("a", "cancel", clock), cancellation.Token);
            var queued = local.TryDispatch(fixture.First, Request("a", "queued", clock));
            await Assert.That(local.TryDispatch(fixture.First, Request("a", "overflow", clock)).Outcome)
                .IsEqualTo(LocalAdmissionOutcome.TenantFull);
            await Assert.That(await Completion(local.TryDispatch(fixture.First, Request("b", "independent", clock))))
                .IsEqualTo("independent");
            await cancellation.CancelAsync();
            await AssertCancelledAsync(cancel);
            await Assert.That(observed.SequenceEqual(["a:running", "b:independent"])).IsTrue();

            release.TrySetResult();
            await Assert.That(await Completion(running)).IsEqualTo("running");
            await Assert.That(await Completion(queued)).IsEqualTo("queued");
        }
        finally
        {
            release.TrySetResult();
            await host.StopAsync();
        }
    }

    [Test]
    public async Task StripeSizingCannotOverrideAnExactPool()
    {
        var fixture = Compile();
        var limits = new Dictionary<string, LocalPoolLimits> { ["shared"] = new() { Pending = 4, PendingPerTenant = 2, Concurrency = 1, RelaxedStripeCount = 16 } };
        var error = Assert.Throws<ArgumentException>(() =>
            new LocalDispatcher(fixture.Service.Dispatcher, Bind(fixture, Echo), fixture.Service.Digest, limits));
        await Assert.That(error!.Message).Contains("requires a compiled relaxed priority pool");
    }

    [Test]
    [Arguments(268_435_457)]
    [Arguments(536_870_912)]
    [Arguments(int.MaxValue)]
    public async Task KeyedRelaxedPromotionClampsLargeConcurrencyLimitsWithoutStripeOverflow(int concurrencyLimit)
    {
        var clock = new FakeTimeProvider(Start);
        var service = Service.Create("relaxed-large-limits");
        static string SelectKey(string input) => input.Split(':')[0];
        var pool = service.Pool("shared")
            .OrderBy(PoolOrdering.TenantRotationRelaxedPriority)
            .PerTenantConcurrency(concurrencyLimit)
            .FairnessKey("relaxed.key", ValueSchema, SelectKey);
        var declaration = service.Job("first", 1, ValueSchema, ValueSchema).In(pool).Handler("relaxed.first");
        var job = TypedJob<string, string>.From(declaration);
        var graph = ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var worker = new WorkerBindings(graph.Worker, graph.Digest).Bind(job, "relaxed.first", Echo).Build();
        var limits = new Dictionary<string, LocalPoolLimits>
        {
            ["shared"] = new()
            {
                Pending = 64,
                PendingPerTenant = 64,
                Concurrency = concurrencyLimit,
                RelaxedStripeCount = 16,
                FairnessKey = new() { Pending = 64, Concurrency = concurrencyLimit },
            },
        };

        await using var local = new LocalDispatcher(
            graph.Dispatcher,
            worker,
            graph.Digest,
            limits,
            clock,
            null,
            null,
            [LocalFairnessBinding.Create("shared", "relaxed.key", ValueSchema, SelectKey)]);
        local.SetPoolConcurrencyTarget("shared", 0);

        var admissions = Enumerable.Range(0, 32)
            .Select(i => local.TryDispatch(job, Request("t", $"hot:{i}", clock)))
            .ToArray();
        await Assert.That(admissions.All(a => a.Outcome == LocalAdmissionOutcome.Accepted)).IsTrue();

        local.SetPoolConcurrencyTarget("shared", 4);
        var results = await Task.WhenAll(admissions.Select(Completion)).WaitAsync(Timeout);
        await Assert.That(results.Length).IsEqualTo(32);
    }

    private sealed record StripeEntry(string Value, DispatchRank Rank);

    private sealed class ScriptedRandom(params int[] choices) : Random
    {
        private int offset;

        public override int Next(int maxValue)
        {
            if (this.offset >= choices.Length || choices[this.offset] < 0 || choices[this.offset] >= maxValue)
            {
                throw new InvalidOperationException("The relaxed selector used an unexpected sample.");
            }

            return choices[this.offset++];
        }
    }
}
