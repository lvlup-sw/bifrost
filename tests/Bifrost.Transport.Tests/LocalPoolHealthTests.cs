using System.Net;

using Bifrost.AspNetCore;

using Bifrost.Builders;
using Bifrost.Execution;
using Bifrost.Services.Compilation;
using Bifrost.Services;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging;

namespace Bifrost.Transport.Tests;

/// <summary>Verifies opt-in readiness on the normal compiled local dispatcher.</summary>
public sealed class LocalPoolHealthTests
{
    /// <summary>Reads one coherent pool observation and checks the legacy saturation boundary.</summary>
    [Test]
    public async Task ReadinessTracksExactPoolCapacityAndPauseOrStop()
    {
        const string pool = "shared";
        const string readiness = "dispatch";
        const string unknown = "unregistered";
        var (compiled, typedJob) = CompileLocalJob("health-test", pool, "echo", "local.echo", "local.echo");
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(typedJob, "local.echo", async (_, input, ct) =>
            {
                await release.Task.WaitAsync(ct);
                return input;
            }).Build();

        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options => options.Listen(IPAddress.Loopback, 0));
        builder.Services.AddBifrostHostProfile(HostProfile.Development);
        builder.Services.AddBifrostLocalExecution(compiled, worker,
            new Dictionary<string, LocalPoolLimits>(StringComparer.Ordinal) { [pool] = new() { Pending = 20, PendingPerTenant = 20, Concurrency = 1, Observation = new() { SubscriberLimit = 1, BufferPerSubscriber = 1, DeadLetterCapacity = 1000 } } });
        builder.Services.AddHealthChecks()
            .AddBifrostLocalWorkerHealth(pool, "workers")
            .AddBifrostLocalDeadLetterHealth(pool, "failures")
            .AddBifrostLocalPoolHealth(pool, readiness)
            .AddBifrostLocalPoolHealth("missing", unknown);
        await using var app = builder.Build();
        app.MapHealthChecks("/health/ready", new HealthCheckOptions { Predicate = registration => registration.Name == readiness });
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        using var http = new HttpClient { BaseAddress = new Uri(app.Urls.Single()) };
        var dispatcher = app.Services.GetRequiredService<LocalDispatcher>();
        var checks = app.Services.GetRequiredService<HealthCheckService>();
        try
        {
            await Assert.That((await ObserveAsync(unknown)).Status).IsEqualTo(HealthStatus.Unhealthy);
            await Assert.That((await ObserveAsync(readiness)).Status).IsEqualTo(HealthStatus.Healthy);
            await WorkerCountsAsync(1, 1, 0, 0);

            var accepted = new List<LocalDispatchTicket<string>>();
            for (int index = 0; index < 20; ++index)
            {
                accepted.Add(await AdmitAsync());
            }

            var onBoundary = await ObserveAsync(readiness);
            await Assert.That(onBoundary.Status).IsEqualTo(HealthStatus.Healthy);
            await Assert.That((int)onBoundary.Data["pending"]).IsEqualTo(19);
            accepted.Add(await AdmitAsync());

            await Assert.That((await ObserveAsync("workers")).Status).IsEqualTo(HealthStatus.Degraded);
            await WorkerCountsAsync(1, 0, 1, 0);
            await Assert.That((await ObserveAsync("failures")).Status).IsEqualTo(HealthStatus.Healthy);
            var saturated = await ObserveAsync(readiness);
            await Assert.That(saturated.Status).IsEqualTo(HealthStatus.Degraded);
            await Assert.That((int)saturated.Data["pending"]).IsEqualTo(20);
            await Assert.That((int)saturated.Data["active"]).IsEqualTo(1);

            dispatcher.SetPoolConcurrencyTarget(pool, 0);
            await WorkerCountsAsync(1, 0, 1, 1);
            using (var paused = await http.GetAsync("/health/ready"))
            {
                await Assert.That(paused.StatusCode).IsEqualTo(HttpStatusCode.ServiceUnavailable);
            }

            dispatcher.SetPoolConcurrencyTarget(pool, 1);
            release.TrySetResult();
            await Task.WhenAll(accepted.Select(ticket => ticket.Completion)).WaitAsync(TimeSpan.FromSeconds(10));
            using (var available = await http.GetAsync("/health/ready"))
            {
                await Assert.That(available.StatusCode).IsEqualTo(HttpStatusCode.OK);
            }

            await dispatcher.DisposeAsync();
            var stopped = await ObserveAsync(readiness);
            await Assert.That(stopped.Status).IsEqualTo(HealthStatus.Unhealthy);
            await Assert.That(stopped.Description).IsEqualTo("The local pool has stopped admitting work.");
        }
        finally
        {
            release.TrySetResult();
        }

        async Task WorkerCountsAsync(int active, int idle, int busy, int stopping)
        {
            var data = (await ObserveAsync("workers")).Data;
            await Assert.That((int)data["ActiveWorkers"]).IsEqualTo(active);
            await Assert.That((int)data["IdleWorkers"]).IsEqualTo(idle);
            await Assert.That((int)data["BusyWorkers"]).IsEqualTo(busy);
            await Assert.That((int)data["StoppingWorkers"]).IsEqualTo(stopping);
        }

        async Task<HealthReportEntry> ObserveAsync(string name) =>
            (await checks.CheckHealthAsync(registration => registration.Name == name)).Entries[name];

        async Task<LocalDispatchTicket<string>> AdmitAsync()
        {
            var invocation = Guid.NewGuid();
            var admission = dispatcher.TryDispatch(typedJob, new LocalDispatchRequest<string>(
                "tenant", invocation, new OperationKey(invocation.ToString("N")), DateTimeOffset.UtcNow.AddMinutes(2), "value"));
            await Assert.That(admission.Outcome).IsEqualTo(LocalAdmissionOutcome.Accepted);
            return admission.Ticket!;
        }
    }

    [Test]
    public async Task TaggedHealthEndpointsPreserveAutoscalerAndDeadLetterThresholds()
    {
        const string pool = "tagged";
        var (compiled, typed) = CompileLocalJob("health-thresholds", pool, "task", "health.input", "work");
        var held = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(typed, "work", async (_, input, ct) =>
        {
            if (input != "hold") throw new IOException("fixture");
            held.TrySetResult();
            await release.Task.WaitAsync(ct);
            return input;
        }).Build();
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options => options.Listen(IPAddress.Loopback, 0));
        builder.Services.AddBifrostHostProfile(HostProfile.Development);
        builder.Services.AddBifrostLocalExecution(compiled, worker, new Dictionary<string, LocalPoolLimits>
        {
            [pool] = new()
            {
                Pending = 8,
                PendingPerTenant = 8,
                Concurrency = 3,
                Observation = new() { SubscriberLimit = 1, BufferPerSubscriber = 4, DeadLetterCapacity = 1000 }, Autoscaling = new() { MinimumConcurrency = 1, CheckInterval = TimeSpan.FromHours(1) },
            },
        });
        builder.Services.AddHealthChecks().AddBifrostLocalAutoscalingHealth(pool)
            .AddBifrostLocalWorkerHealth(pool).AddBifrostLocalDeadLetterHealth(pool);
        await using var app = builder.Build();
        foreach (string tag in new[] { "autoscaling", "deadletter" })
        {
            app.MapHealthChecks("/" + tag, new HealthCheckOptions { Predicate = registration => registration.Tags.Contains(tag) });
        }

        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        using var http = new HttpClient { BaseAddress = new Uri(app.Urls.Single()) };
        var checks = app.Services.GetRequiredService<HealthCheckService>();
        var dispatcher = app.Services.GetRequiredService<LocalDispatcher>();
        try
        {
            await CheckAsync("autoscaling", HealthStatus.Healthy);
            var running = Submit("hold");
            await held.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await CheckAsync("autoscaling", HealthStatus.Degraded);
            dispatcher.SetPoolConcurrencyTarget(pool, 2);
            await CheckAsync("autoscaling", HealthStatus.Healthy);
            dispatcher.SetPoolConcurrencyTarget(pool, 3);
            await CheckAsync("autoscaling", HealthStatus.Degraded);
            dispatcher.SetPoolConcurrencyTarget(pool, 0);
            await CheckAsync("autoscaling", HealthStatus.Unhealthy);
            var snapshot = await checks.CheckHealthAsync(r => r.Name.Contains("autoscaling", StringComparison.Ordinal));
            var data = snapshot.Entries.Values.Single().Data;
            await Assert.That(data["MinWorkers"]).IsEqualTo(1);
            await Assert.That(data["MaxWorkers"]).IsEqualTo(3);
            release.TrySetResult();
            await running.Completion;
            dispatcher.SetPoolConcurrencyTarget(pool, 2);
            foreach (int count in Enumerable.Range(1, 1000))
            {
                await ProcessCountAsync(typed, http, dispatcher, count);
            }
        }
        finally
        {
            release.TrySetResult();
            await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(app);
        }

        LocalDispatchTicket<string> Submit(string value)
        {
            var id = Guid.NewGuid();
            return dispatcher.TryDispatch(typed, new LocalDispatchRequest<string>("tenant", id, new(id.ToString("N")),
                DateTimeOffset.UtcNow.AddMinutes(2), value)).Ticket!;
        }

        async Task CheckAsync(string tag, HealthStatus status)
        {
            using var response = await http.GetAsync("/" + tag);
            await Assert.That(await response.Content.ReadAsStringAsync()).IsEqualTo(status.ToString());
            await Assert.That(response.StatusCode).IsEqualTo(status == HealthStatus.Unhealthy ? HttpStatusCode.ServiceUnavailable : HttpStatusCode.OK);
        }

        async ValueTask ProcessCountAsync(
            TypedJob<string, string>? typed,
            HttpClient? http,
            LocalDispatcher? dispatcher,
            int count)
        {
            var ticket = Submit("fail");
            await Assert.ThrowsAsync<IOException>(() => ticket.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
            if (count is not (99 or 100 or 999 or 1000))
            {
                return;
            }

            await CheckAsync("deadletter", count < 100 ? HealthStatus.Healthy : count < 1000 ? HealthStatus.Degraded : HealthStatus.Unhealthy);
        }
    }

    private static (CompiledService Service, TypedJob<string, string> Job) CompileLocalJob(
        string service, string pool, string job, string schemaId, string handler)
    {
        var schema = new Schema<string>(schemaId);
        var typed = new TypedJob<string, string>(new(job, 1), schema, schema);
        var poolDefinition = new PoolDefinition(pool, PoolOrdering.TenantRotation, 64, 1, 1, 64);
        var declaration = new JobDefinition(typed.Key, pool, schemaId, schemaId, JobRecovery.Reconcile,
            null, null, new(handler, [schemaId], schemaId));
        var compiled = ServiceCompiler.Compile(new ServiceDefinition(service, 1, [poolDefinition], [declaration], [], [], [], [], [])).Service!;
        return (compiled, typed);
    }
}
