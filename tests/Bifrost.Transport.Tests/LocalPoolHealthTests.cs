using System.Net;

using Bifrost.AspNetCore;

using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging;

using Strategos.Builders;
using Strategos.Execution;
using Strategos.Services;
using Strategos.Services.Compilation;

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
        var definition = Service.Create("health-test");
        var schema = new Schema<string>("local.echo");
        var job = definition.Job("echo", 1, schema, schema).In(definition.Pool(pool)).Handler("local.echo");
        var compiled = ServiceCompiler.Compile(definition.Build()).Service!;
        var typedJob = TypedJob<string, string>.From(job);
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
        builder.Services.AddStrategosHostProfile(HostProfile.Development);
        builder.Services.AddStrategosLocalExecution(compiled, worker,
            new Dictionary<string, LocalPoolLimits>(StringComparer.Ordinal) { [pool] = new(20, 20, 1, TimeSpan.Zero) { Observation = new(1, 1, 1000) } });
        builder.Services.AddHealthChecks()
            .AddBifrostLocalWorkerHealth(pool, "workers")
            .AddBifrostLocalDeadLetterHealth(pool, "failures")
            .AddStrategosLocalPoolHealth(pool, readiness)
            .AddStrategosLocalPoolHealth("missing", unknown);
        await using var app = builder.Build();
        app.MapHealthChecks("/health/ready", new HealthCheckOptions { Predicate = registration => registration.Name == readiness });
        await app.StartAsync();
        using var http = new HttpClient { BaseAddress = new Uri(app.Urls.Single()) };
        var dispatcher = app.Services.GetRequiredService<LocalDispatcher>();
        var checks = app.Services.GetRequiredService<HealthCheckService>();
        try
        {
            await Assert.That((await ObserveAsync(unknown)).Status).IsEqualTo(HealthStatus.Unhealthy);
            await Assert.That((await ObserveAsync(readiness)).Status).IsEqualTo(HealthStatus.Healthy);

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
            await Assert.That((await ObserveAsync("failures")).Status).IsEqualTo(HealthStatus.Healthy);
            var saturated = await ObserveAsync(readiness);
            await Assert.That(saturated.Status).IsEqualTo(HealthStatus.Degraded);
            await Assert.That((int)saturated.Data["pending"]).IsEqualTo(20);
            await Assert.That((int)saturated.Data["active"]).IsEqualTo(1);

            dispatcher.SetPoolConcurrencyTarget(pool, 0);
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
}
