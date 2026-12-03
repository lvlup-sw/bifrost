using System.Collections.Concurrent;
using System.Diagnostics.Metrics;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

using Strategos.Builders;
using Strategos.Execution;
using Strategos.Services;
using Strategos.Services.Compilation;

namespace Strategos.Services.Tests;

public sealed class LocalFairnessTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    [Test]
    [NotInParallel]
    public async Task AFullKeyLeavesTheOtherWorkerFreeAndPreservesPerKeyOrder()
    {
        var (compiled, job, fairness) = Compile();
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
        builder.Services.AddStrategosHostProfile(HostProfile.Development);
        builder.Services.AddStrategosKeyedLocalExecution(compiled, worker, Limits(), fairness: [fairness]);
        var host = builder.Build();
        await using var owner = (IAsyncDisposable)host;
        await host.StartAsync();
        var dispatcher = host.Services.GetRequiredService<LocalDispatcher>();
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
                completed.Add(Submit("A", number));
            }

            await Assert.That(Submit("A", 5).Outcome).IsEqualTo(LocalAdmissionOutcome.FairnessKeyFull);
            listener.RecordObservableInstruments();
            await Assert.That(blocked).IsEqualTo(3L);
            await Assert.That(await Submit("B", 1).Ticket!.Completion.WaitAsync(Timeout)).IsEqualTo(1);
            await Assert.That(await Submit("A", 9, tenant: "second-tenant").Ticket!.Completion.WaitAsync(Timeout)).IsEqualTo(9);
            await Assert.That(completed[0].Ticket!.Completion.IsCompleted).IsFalse();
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

            await Assert.That(sameKey.SequenceEqual(new[] { 1, 2, 3, 4 })).IsTrue();
            listener.RecordObservableInstruments();
            await Assert.That(blocked).IsEqualTo(0L);
        }
        finally
        {
            release.TrySetResult();
            await host.StopAsync();
        }

        LocalAdmission<int> Submit(string key, int number, bool holds = false, string tenant = "first-tenant") =>
            dispatcher.TryDispatch(job, new(tenant, Guid.NewGuid(), new($"{key}-{number}"), DateTimeOffset.UtcNow.AddMinutes(1),
                new Turn(key, number, holds)));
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

    private static (CompiledService Service, TypedJob<Turn, int> Job, LocalFairnessBinding Fairness) Compile()
    {
        var definition = Service.Create("arbitrary-key");
        var input = new Schema<Turn>("turn.input");
        var pool = definition.Pool("documents").PerTenantConcurrency(2).FairnessKey("document.key", input, KeyOf);
        var job = definition.Job("turn", 1, input, new Schema<int>("turn.output")).In(pool).Handler("keyed.worker");
        return (ServiceCompiler.Compile(definition.Build()).Service!, TypedJob<Turn, int>.From(job),
            LocalFairnessBinding.Create(pool.Key, "document.key", input, KeyOf));
    }

    private static IReadOnlyDictionary<string, LocalPoolLimits> Limits() => new Dictionary<string, LocalPoolLimits>
    {
        ["documents"] = new(16, 16, 2, TimeSpan.Zero) { FairnessKey = new(3, 1) },
    };

    private static string KeyOf(Turn item) => item.Key;

    private sealed record Turn(string Key, int Number, bool Holds);
}
