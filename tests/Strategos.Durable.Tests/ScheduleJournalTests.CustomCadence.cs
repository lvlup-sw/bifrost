using System.Text.Json;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

using Strategos.Builders;
using Strategos.Durable.Workflow;
using Strategos.Durable.Workflow.Scheduling;
using Strategos.Execution;
using Strategos.Execution.Scheduling;
using Strategos.Services;
using Strategos.Services.Compilation;
using Strategos.Services.Scheduling;

using Wolverine;

namespace Strategos.Durable.Tests;

public sealed partial class ScheduleJournalTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task CompiledCustomCadenceUsesTheSameVersionAndSpacingAfterReopening(bool postgres)
    {
        await using var source = DataSource();
        var anchor = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow.AddMinutes(10));
        var scope = new ScheduleScope($"cadence-{Guid.NewGuid():N}", "tenant", "report");
        var service = Service.Create(scope.Service);
        var schema = new Schema<string>("schedule.input");
        var pool = service.Pool("reports");
        var job = service.Job("report", 1, schema, schema).In(pool).Handler("report.worker");
        service.Schedule(scope.Key, 1, job,
            CadenceDefinition.Custom("minute", 2, """{"minutes":1}""", TimeSpan.FromSeconds(30)))
            .Input("report.request", ProjectHistory);
        var compiled = ServiceCompiler.Compile(service.Build()).Service!;
        var spec = new WorkflowSchedule(scope, compiled.Dispatcher.Schedules.Single(), compiled.Digest,
            anchor, TimeSpan.Zero, TimeSpan.FromMinutes(5));

        var host = CreateHost(2);
        await using var owner = (IAsyncDisposable)host;
        if (postgres)
        {
            await host.Services.MigrateStrategosWorkflowStorageAsync();
            await host.Services.GetRequiredService<PostgresWorkflowScheduleJournal>().InitializeAsync();
        }

        await host.StartAsync();
        var journal = host.Services.GetRequiredService<IWorkflowScheduleJournal>();
        var history = host.Services.GetRequiredService<IWorkflowScheduleHistory>();
        await Assert.That(await journal.RegisterAsync(spec)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
        await Assert.That(await journal.RegisterAsync(spec)).IsEqualTo(ScheduleRegistrationOutcome.Duplicate);
        var first = anchor.AddMinutes(1);
        var next = anchor.AddMinutes(2);
        var wake = (await journal.ReadDueAsync(scope.Service, first, 1)).Single();
        await Assert.That(wake.DueAt).IsEqualTo(first);

        var incompatibleHost = CreateHost(1);
        await using var incompatibleOwner = (IAsyncDisposable)incompatibleHost;
        if (postgres)
        {
            var incompatible = incompatibleHost.Services.GetRequiredService<IWorkflowScheduleJournal>();
            await Assert.ThrowsAsync<InvalidOperationException>(() => incompatible.ReconcileAsync(wake, first).AsTask());
            await Assert.That((await history.ReadHistoryAsync(scope)).Occurrences).IsEmpty();
            await Assert.That((await journal.ReadDueAsync(scope.Service, first, 1)).Single()).IsEqualTo(wake);
        }
        else
        {
            await Assert.ThrowsAsync<InvalidOperationException>(() => incompatibleHost.StartAsync());
        }

        if (postgres)
        {
            var faultyHost = CreateHost(2, TimeSpan.FromMilliseconds(10));
            await using var faultyOwner = (IAsyncDisposable)faultyHost;
            var faultyJournal = faultyHost.Services.GetRequiredService<IWorkflowScheduleJournal>();
            await Assert.ThrowsAsync<ArgumentException>(() => faultyJournal.ReconcileAsync(wake, first).AsTask());
            await Assert.That((await history.ReadHistoryAsync(scope)).Occurrences).IsEmpty();
            await Assert.That((await journal.ReadDueAsync(scope.Service, first, 1)).Single()).IsEqualTo(wake);
        }

        var compatibleHost = postgres ? CreateHost(2) : host;
        await using var compatibleOwner = postgres ? (IAsyncDisposable)compatibleHost : null;
        var restarted = compatibleHost.Services.GetRequiredService<IWorkflowScheduleJournal>();
        await Assert.That(await restarted.ReconcileAsync(wake, first)).IsEqualTo(1);
        await Assert.That(await restarted.ReconcileAsync(wake, first)).IsEqualTo(0);
        var receipt = (await history.ReadHistoryAsync(scope)).Occurrences.Single();
        await Assert.That(receipt.Occurrence.Id).IsEqualTo(ScheduleOccurrenceCalculator.OccurrenceId(scope, 1, first));
        await Assert.That((await restarted.ReadDueAsync(scope.Service, next, 1)).Single().DueAt).IsEqualTo(next);
        await host.StopAsync();

        IHost CreateHost(int version, TimeSpan? faultySpacing = null)
        {
            if (postgres)
            {
                string prefix = "cadence_" + Guid.NewGuid().ToString("N");
                return Host.CreateDefaultBuilder().UseWolverine(options =>
                {
                    options.Discovery.DisableConventionalDiscovery();
                    options.UseStrategosWorkflowPostgresql(source.ConnectionString, prefix + "_doc", prefix + "_msg", prefix + "_queue");
                    options.Services.AddStrategosPostgresSchedules();
                    options.Services.AddStrategosScheduleCadence(_ => new MinuteCadence(version, faultySpacing));
                }).Build();
            }

            var local = Host.CreateApplicationBuilder();
            local.Services.AddStrategosHostProfile(HostProfile.Development);
            local.Services.AddStrategosScheduleCadence(_ => new MinuteCadence(version, faultySpacing));
            var typedJob = TypedJob<string, string>.From(job);
            var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
                .Bind(typedJob, "report.worker", static (_, input, _) => ValueTask.FromResult(input)).Build();
            local.Services.AddStrategosLocalExecution(compiled, worker,
                new Dictionary<string, LocalPoolLimits> { [pool.Key] = new(1, 1, 1, TimeSpan.Zero) },
                schedules: new LocalScheduleBindings(compiled.Dispatcher,
                    [LocalScheduleBinding.Create(scope.Key, "report.request", typedJob, ProjectHistory)]));
            return local.Build();
        }
    }

    private sealed class MinuteCadence(int version, TimeSpan? faultySpacing) : IWorkflowScheduleCadence
    {
        public VersionedKey Key { get; } = new("minute", version);

        public void Validate(JsonElement payload, TimeSpan minimumSpacing)
        {
            if (TimeSpan.FromMinutes(payload.GetProperty("minutes").GetInt32()) < minimumSpacing)
            {
                throw new ArgumentException("The selected interval is shorter than its required spacing.");
            }
        }

        public DateTimeOffset? Next(JsonElement payload, DateTimeOffset exclusiveAfter) =>
            exclusiveAfter + (faultySpacing ?? TimeSpan.FromMinutes(payload.GetProperty("minutes").GetInt32()));
    }
}
