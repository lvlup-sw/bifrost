using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;

using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Property("Consumer", "232")]
    [NotInParallel]
    public Task LogContextStaysScoped() => VerifyLogsAsync(true);

    [Test]
    [Property("Consumer", "241")]
    [NotInParallel]
    public Task ProductionLogsExcludeDebugNoise() => VerifyLogsAsync(false);

    [Bifrost.Conventions.LockWaitTimingControl]
    private static async Task VerifyLogsAsync(bool enrich)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var token = timeout.Token;
        var sink = new LifecycleLog();
        var protectedEvents = new ConcurrentQueue<(Guid Launch, string Tenant, string Actor, bool Failed)>();
        var tags = new ConcurrentQueue<string>();
        using var spans = new ActivityListener
        {
            ShouldListenTo = source => source.Name == BifrostDurableTelemetry.ActivitySourceName,
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity =>
            {
                foreach (var item in activity.TagObjects) tags.Enqueue(item.Value?.ToString() ?? string.Empty);
            },
        };
        ActivitySource.AddActivityListener(spans);
        using var metrics = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Meter.Name == BifrostDurableTelemetry.DispatchMeterName) listener.EnableMeasurementEvents(instrument);
            },
        };
        metrics.SetMeasurementEventCallback<long>((_, _, dimensions, _) =>
        {
            foreach (var item in dimensions) tags.Enqueue(item.Value?.ToString() ?? string.Empty);
        });
        metrics.Start();
        var policy = enrich ? new WorkerLogPolicy((tenant, actor) => actor == "user-" + tenant,
            (id, tenant, actor, failed) => protectedEvents.Enqueue((id, tenant, actor, failed))) : new WorkerLogPolicy();
        var limits = NewSupervisorLimits() with { CpuSlots = 4, ProviderPermits = 4, SpendLimit = 50 };
        await using var host = await Fixture.StartAsync(supervisedLimits: limits, effects: true,
            allocationLimits: new() { Pool = 4, PerTenant = 4 },
            service: Compile(supervisedRetry: true, retryDelay: TimeSpan.FromMilliseconds(100)),
            effectPlan: new FixtureRerunEffectPlan(), configureProducer: services =>
                services.AddSingleton(policy).AddSingleton<ILoggerProvider>(sink),
            inProcessWorker: async (_, _, ct) =>
            {
                await Task.Delay(15, ct);
                throw new InvalidOperationException("password=secret-marker");
            });
        await Assert.That(host.Services.GetRequiredService<IHostEnvironment>().IsProduction()).IsTrue();
        var launches = new ConcurrentDictionary<Guid, string>();
        var red = await ClaimAsync("private-red");
        var blue = await ClaimAsync("private-blue");
        await Task.WhenAll(ExecuteAsync(red), ExecuteAsync(blue));
        await Assert.That(launches.Count).IsEqualTo(4);
        await Assert.That(sink.Messages.Count(x => x.Id == 1211)).IsEqualTo(4);
        await Assert.That(sink.Messages.Count(x => x.Id == 1212)).IsEqualTo(4);
        await Assert.That(sink.Messages.All(x => x.Level >= LogLevel.Information && !x.Message.Contains("private-", StringComparison.Ordinal)
            && !x.Message.Contains("secret-marker", StringComparison.Ordinal))).IsTrue();
        await Assert.That(tags.Any(x => x.Contains("private-", StringComparison.Ordinal) || x.Contains("secret-marker", StringComparison.Ordinal))).IsFalse();
        await Assert.That(protectedEvents.Count).IsEqualTo(enrich ? 8 : 0);
        foreach (var entry in protectedEvents)
        {
            await Assert.That(entry.Tenant).IsEqualTo(launches[entry.Launch]);
            await Assert.That(entry.Actor).IsEqualTo("user-" + entry.Tenant);
        }

        async Task<SupervisedClaim> ClaimAsync(string tenant)
        {
            var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = "user-" + tenant };
            var intent = await host.StageDispatchAsync(host.NewRun(tenant), Json(2),
                Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), token, actor: principal.ActorId);
            var admission = await host.Dispatcher.AdmitAsync(new(intent.Address), cancellationToken: token);
            await Assert.That(admission.Status).IsEqualTo(AdmissionStatus.Accepted);
            return (await host.Supervisor.ClaimAsync(intent.Address, (admission.Receipt ?? throw new InvalidOperationException("Expected non-null value.")).WorkId, token)) ?? throw new InvalidOperationException("Expected non-null value.");
        }

        async Task ExecuteAsync(SupervisedClaim claim)
        {
            string tenant = claim.Address.Tenant;
            for (int i = 0; i < 2; i++)
            {
                var launch = (await host.Supervisor.AdvanceAsync(claim, token)).LaunchId ?? throw new InvalidOperationException("Expected non-null value.");
                launches.TryAdd(launch, tenant);
                await ReadLaunchWhenClosedAsync(host, claim, launch, token);
                await Task.Delay(180, token);
            }
        }
    }

    private sealed class LifecycleLog : ILoggerProvider, ILogger
    {
        internal ConcurrentQueue<(int Id, LogLevel Level, string Message)> Messages { get; } = new();

        public ILogger CreateLogger(string categoryName) => categoryName == typeof(InProcessWorkerLauncher).FullName
            ? this : Microsoft.Extensions.Logging.Abstractions.NullLogger.Instance;

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            this.Messages.Enqueue((eventId.Id, logLevel, formatter(state, exception) + exception));

        public void Dispose() { }
    }
}
