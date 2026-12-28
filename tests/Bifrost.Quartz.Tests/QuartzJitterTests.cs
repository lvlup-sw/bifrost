using System.Text.Json.Serialization;

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

using Npgsql;

using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution;
using Bifrost.Execution.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;
using Bifrost.Testing;

namespace Bifrost.Quartz.Tests;

public sealed partial class QuartzWakeTests
{
    [Test]
    [QuartzPostgresRequired]
    public async Task JitteredOccurrenceKeepsItsNominalKeyAcrossNormalLocalAndQuartzDelivery()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        var ct = timeout.Token;
        var connectionString = Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value.");
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(connectionString);
        var journal = new PostgresWorkflowScheduleJournal(source);
        await journal.InitializeAsync(ct);

        var scope = new ScheduleScope($"jitter-{Guid.NewGuid():N}", "tenant", "report");
        var anchor = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow.AddMinutes(-2));
        var clock = new ExecutionHarness(anchor).Clock;
        var schema = new Schema<string>("report.input");
        var typedJob = new TypedJob<string, string>(new("report", 1), schema, schema);
        var pool = new PoolDefinition("reports", PoolOrdering.TenantRotation, 1, 1, 1, 1);
        var job = new JobDefinition(typedJob.Key, pool.Key, schema.Id, schema.Id, JobRecovery.Reconcile,
            null, null, new("report.run", [schema.Id], schema.Id));
        var interval = TimeSpan.FromSeconds(30);
        var scheduleDefinition = new ScheduleDefinition(scope.Key, 1, job.Key, CadenceDefinition.Every(interval, 0.2, TimeSpan.FromSeconds(15)),
            "UTC", MissedOccurrencePolicy.Coalesce, null, new("report.request", [PlatformSchemas.Occurrence], schema.Id));
        var graph = ServiceCompiler.Compile(new ServiceDefinition(scope.Service, 1, [pool], [job], [], [scheduleDefinition], [], [], [])).Service ?? throw new InvalidOperationException("Expected non-null value.");
        var spec = new WorkflowSchedule(scope, graph.Dispatcher.Schedules.Single(), graph.Digest, anchor,
            TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(5));
        await journal.RegisterAsync(spec, ct);
        var restoredJournal = new PostgresWorkflowScheduleJournal(source);
        var restored = (await restoredJournal.ReadScheduleAsync(scope, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        var nominal = anchor.Add(interval);
        var due = restored.NextAt ?? throw new InvalidOperationException("Expected non-null value.");
        string occurrenceId = ScheduleOccurrenceCalculator.OccurrenceId(scope, 1, nominal);
        await Assert.That(restored.NextNominalAt).IsEqualTo(nominal);
        await Assert.That((due - nominal).Duration()).IsLessThanOrEqualTo(TimeSpan.FromSeconds(6));

        var local = Host.CreateApplicationBuilder();
        local.Logging.ClearProviders();
        local.Services.AddSingleton<TimeProvider>(clock);
        local.Services.AddBifrostHostProfile(HostProfile.Development);
        var executed = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var localWorker = new WorkerBindings(graph.Worker, graph.Digest).Bind(typedJob, "report.run", (context, input, _) =>
        {
            executed.TrySetResult(context.Operation.Value);
            return ValueTask.FromResult(input);
        }).Build();
        local.Services.AddBifrostLocalExecution(graph, localWorker,
            new Dictionary<string, LocalPoolLimits> { [pool.Key] = new() { Pending = 1, PendingPerTenant = 1, Concurrency = 1 } },
            schedules: new LocalScheduleBindings(graph.Dispatcher,
                [LocalScheduleBinding.Create(scope.Key, "report.request", typedJob, ProjectJitteredOccurrence)]));
        var localHost = local.Build();
        await using var localOwner = (IAsyncDisposable)localHost;
        var memoryJournal = localHost.Services.GetRequiredService<IWorkflowScheduleJournal>();
        var memoryStatus = localHost.Services.GetRequiredService<IWorkflowScheduleOperations>();
        await memoryJournal.RegisterAsync(spec, ct);
        await Assert.That((await memoryStatus.ReadScheduleAsync(scope, ct))?.NextAt).IsEqualTo(due);

        var postgres = Host.CreateApplicationBuilder();
        postgres.Logging.ClearProviders();
        postgres.Logging.AddConsole();
        postgres.Logging.SetMinimumLevel(LogLevel.Warning);
        postgres.Services.AddSingleton(restoredJournal);
        postgres.Services.AddSingleton<IWorkflowScheduleJournal>(restoredJournal);
        postgres.Services.AddBifrostQuartzWake(options =>
        {
            options.Service = scope.Service;
            options.ConnectionString = connectionString;
            options.CalendarClock = clock;
            options.ProvisionQuartzSchema = true;
            options.WakeInterval = TimeSpan.FromMilliseconds(100);
            options.IdleWaitTime = TimeSpan.FromSeconds(1);
        });
        postgres.Services.AddBifrostPostgresScheduleDelivery(
            [new(graph.Dispatcher, graph.Digest,
                [ScheduleProjection.Create("report.request", schema, JitterTestJson.Default.String, ProjectJitteredOccurrence)],
                [new DurableJobRoute(graph.Digest, typedJob.Key, scope.Service, new() { Pool = 1, PerTenant = 1 })])],
            options =>
            {
                options.Service = scope.Service;
                options.PollInterval = TimeSpan.FromMilliseconds(100);
            });
        var postgresHost = postgres.Build();
        await using var postgresOwner = (IAsyncDisposable)postgresHost;

        clock.Advance(due.AddTicks(-10) - anchor);
        await localHost.StartAsync(ct);
        await postgresHost.StartAsync(ct);
        try
        {
            await Assert.That((await memoryJournal.ReadDueAsync(scope.Service, clock.GetUtcNow(), 1, ct)).Count).IsEqualTo(0);
            await Assert.That((await restoredJournal.ReadDueAsync(scope.Service, clock.GetUtcNow(), 1, ct)).Count).IsEqualTo(0);
            await Assert.That(await memoryStatus.ReadOccurrenceAsync(scope, occurrenceId, ct)).IsNull();
            await Assert.That(await restoredJournal.ReadOccurrenceAsync(scope, occurrenceId, ct)).IsNull();

            clock.Advance(TimeSpan.FromTicks(10));
            await Assert.That(await executed.Task.WaitAsync(ct)).IsEqualTo(occurrenceId);
            var receipts = await Task.WhenAll(ReadDeliveredAsync(memoryStatus), ReadDeliveredAsync(restoredJournal));
            foreach (var receipt in receipts)
            {
                await Assert.That(receipt.WorkId).IsNotNull();
                await Assert.That(receipt.Occurrence.Id).IsEqualTo(occurrenceId);
                await Assert.That(receipt.Occurrence.NominalAt).IsEqualTo(nominal);
                await Assert.That(receipt.Occurrence.JitteredDueAt ?? receipt.Occurrence.NominalAt).IsEqualTo(due);
            }
        }
        finally
        {
            await postgresHost.StopAsync(CancellationToken.None);
            await localHost.StopAsync(CancellationToken.None);
        }

        async Task<WorkflowOccurrenceReceipt> ReadDeliveredAsync(IWorkflowScheduleOperations operations)
        {
            while (true)
            {
                if (await operations.ReadOccurrenceAsync(scope, occurrenceId, ct) is { } receipt &&
                    receipt.Status != WorkflowOccurrenceStatus.Pending)
                {
                    await Assert.That(receipt.Status).IsEqualTo(WorkflowOccurrenceStatus.Delivered);
                    return receipt;
                }

                await Task.Delay(25, ct);
            }
        }
    }

    private static string ProjectJitteredOccurrence(ScheduleOccurrence occurrence) => occurrence.Schedule;
}

[JsonSerializable(typeof(string))]
internal sealed partial class JitterTestJson : JsonSerializerContext;
