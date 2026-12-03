using System.Collections.Concurrent;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Time.Testing;

using Strategos.Builders;
using Strategos.Execution;
using Strategos.Services;
using Strategos.Services.Compilation;

namespace Strategos.Services.Tests;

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
        var portable = ServiceCompiler.CompileJson(fixture.Service.PortableJson).Service!;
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
        builder.Services.AddStrategosHostProfile(HostProfile.Development);
        builder.Services.AddSingleton<TimeProvider>(clock);
        builder.Services.AddStrategosLocalExecution(portable, worker, new Dictionary<string, LocalPoolLimits>
        {
            ["shared"] = new(4, 2, 2, TimeSpan.FromSeconds(10)) { RelaxedStripeCount = 16 },
        });
        var host = builder.Build();
        await using var owner = (IAsyncDisposable)host;
        await host.StartAsync();
        var local = host.Services.GetRequiredService<LocalDispatcher>();
        var topology = local.GetRelaxedTopology("shared")!;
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
    public async Task RelaxedPriorityCannotOverrideAnOrdinaryOrExplicitlyKeyedPool()
    {
        var fixture = Compile();
        var limits = new Dictionary<string, LocalPoolLimits> { ["shared"] = new(4, 2, 1, TimeSpan.Zero) { RelaxedStripeCount = 16 } };
        var error = Assert.Throws<ArgumentException>(() =>
            new LocalDispatcher(fixture.Service.Dispatcher, Bind(fixture, Echo), fixture.Service.Digest, limits));
        await Assert.That(error!.Message).Contains("requires a compiled relaxed priority pool");

        var service = Service.Create("contradictory-policy");
        service.Pool("shared").OrderBy(PoolOrdering.TenantRotationRelaxedPriority)
            .FairnessKey("work.key", ValueSchema, ReadRelaxedTestKey);
        var invalid = ServiceCompiler.Compile(service.Build());
        await Assert.That(invalid.Diagnostics.Any(item => item.Code == "BF103" && item.Message.Contains("separate pool policies"))).IsTrue();
    }

    private static string ReadRelaxedTestKey(string input) => input;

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
