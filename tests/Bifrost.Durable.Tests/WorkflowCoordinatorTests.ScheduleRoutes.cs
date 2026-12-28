using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;

using Npgsql;

using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    /// <summary>
    /// Bindings built without routes take each job's route from the host's registered <see cref="DurableDispatchRoutes"/>,
    /// so a due occurrence is admitted on that route's physical pool with no second route table.
    /// </summary>
    /// <returns>A task that completes after the delivery host admits the occurrence.</returns>
    [Test]
    public async Task RouteFreeScheduleBindingsAdmitOnTheRegisteredRoute()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        var serviceKey = "routes-" + Guid.NewGuid().ToString("N");
        var compiled = CompileRebindService(serviceKey, attempts: 2);
        var job = compiled.Worker.Jobs.Single();
        var key = new JobKeyV1(serviceKey, job.Key.Name, job.Key.Version);
        var pool = "routes-" + Guid.NewGuid().ToString("N");
        var bindings = new PostgresScheduleBindings(compiled.Dispatcher, compiled.Digest,
            [ScheduleProjection.Create("daily.input", new Schema<int>(Schema), FixtureFairnessJson.Default.Int32, ProjectInvoice)]);
        var schedule = new ScheduleScope(serviceKey, "routes-" + Guid.NewGuid().ToString("N"), "invoice");
        await using (var db = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable)!))
        {
            await new PostgresWorkflowScheduleJournal(db).InitializeAsync(ct);
        }

        await using var fixture = await Fixture.StartAsync(service: compiled, physicalPool: pool,
            allocationLimits: new AllocationLimits { Pool = 2, PerTenant = 2 }, configureProducer: services =>
            {
                services.AddBifrostPostgresSchedules();
                services.AddBifrostPostgresScheduleDelivery([bindings], options =>
                {
                    options.Service = serviceKey;
                    options.PollInterval = TimeSpan.FromMilliseconds(20);
                });
                services.AddSingleton<IJobStartPolicy>(new ProducerPolicy());
                services.AddSingleton(RemoteJobInput.Create(key, job.InputSchema, FixtureFairnessJson.Default.Int32));
                services.AddDurableJobStarts(compiled.JobsFor(ServiceRole.Worker));
            });
        await using var scope = fixture.OpenEffectScope();
        var installed = scope.ServiceProvider.GetRequiredService<IReadOnlyDictionary<string, PostgresScheduleBindings>>()[compiled.Digest];
        await Assert.That(ReferenceEquals(installed.Routes, scope.ServiceProvider.GetRequiredService<DurableDispatchRoutes>())).IsTrue();

        var journal = scope.ServiceProvider.GetRequiredService<PostgresWorkflowScheduleJournal>();
        var registration = new WorkflowSchedule(schedule, compiled.Dispatcher.Schedules.Single(), compiled.Digest, DateTimeOffset.UtcNow,
            TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(5));
        await Assert.That(await journal.RegisterAsync(registration, ct)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
        var trigger = await journal.TriggerAsync(schedule, new(1, 0), "routes", DateTimeOffset.UtcNow, ct);
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async token => (await journal.ReadOccurrenceAsync(schedule, trigger.OccurrenceId!, token))!.Status == WorkflowOccurrenceStatus.Delivered,
            TimeSpan.FromMinutes(1),
            ct);

        var visit = (await fixture.ReadVisitAsync(OccurrenceInvocation(trigger.OccurrenceId!)))!;
        await Assert.That(visit.Route.Pool).IsEqualTo(pool);
    }

    /// <summary>Route-free bindings on a host with no registered <see cref="DurableDispatchRoutes"/> fail when delivery resolves them.</summary>
    /// <returns>A task that completes after the resolution is refused.</returns>
    [Test]
    public async Task RouteFreeScheduleBindingsNeedRegisteredRoutes()
    {
        var compiled = CompileRebindService("routes-missing", attempts: 2);
        var bindings = new PostgresScheduleBindings(compiled.Dispatcher, compiled.Digest,
            [ScheduleProjection.Create("daily.input", new Schema<int>(Schema), FixtureFairnessJson.Default.Int32, ProjectInvoice)]);
        var services = new ServiceCollection();
        services.AddBifrostPostgresScheduleDelivery([bindings], options => options.Service = "routes-missing");
        await using var provider = services.BuildServiceProvider();
        var error = await Assert.That(() => provider.GetRequiredService<IReadOnlyDictionary<string, PostgresScheduleBindings>>())
            .Throws<InvalidOperationException>();
        await Assert.That(error!.Message.Contains(nameof(DurableDispatchRoutes), StringComparison.Ordinal)).IsTrue();
    }
}
