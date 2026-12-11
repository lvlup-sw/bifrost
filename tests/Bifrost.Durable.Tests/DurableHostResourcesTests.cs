using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

using Bifrost.Builders;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution;
using Bifrost.Execution.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;

using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Durable.Tests;

/// <summary>Verifies that durable preflight checks the resources the routes configure, not a list copied from the requirements.</summary>
public sealed class DurableHostResourcesTests
{
    [Test]
    public async Task CopiedRequirementsNoLongerPassWhenRoutesMissAPoolAndADependency()
    {
        var service = Compile();
        var report = await CheckAsync(service, [Route(service, "report")], schedules: false);

        var missing = report.ConfigurationErrors.Where(error => error.Code == "BF205").Select(error => error.Requirement).ToArray();
        await Assert.That(missing).Contains("resources/Pool/exports");
        await Assert.That(missing).Contains("resources/Dependency/warehouse");
    }

    [Test]
    public async Task ADispatcherWithoutScheduleDeliveryStillSatisfiesItsSchedules()
    {
        var service = Compile();
        var report = await CheckAsync(service,
            [Route(service, "report"), Route(service, "export") with { DependencyQuota = new() { MaximumConcurrent = 2, Burst = 2, StartsPerSecond = 1m } }], schedules: false);

        await Assert.That(report.ConfigurationErrors.Where(error => error.Code == "BF205")).IsEmpty();
    }

    [Test]
    public async Task RoutesQuotasAndScheduleDeliveryCoverEveryRequiredResource()
    {
        var service = Compile();
        var report = await CheckAsync(service,
            [Route(service, "report"), Route(service, "export") with { DependencyQuota = new() { MaximumConcurrent = 2, Burst = 2, StartsPerSecond = 1m } }], schedules: true);

        await Assert.That(report.ConfigurationErrors.Where(error => error.Code == "BF205")).IsEmpty();
    }

    [Test]
    public async Task ScheduleDeliveryRoutesCoverTheirResourcesWithoutGlobalRoutes()
    {
        var service = Compile();
        var report = await CheckAsync(service,
            [Route(service, "report"), Route(service, "export") with { DependencyQuota = new() { MaximumConcurrent = 2, Burst = 2, StartsPerSecond = 1m } }], schedules: true,
            globalRoutes: false);

        await Assert.That(report.ConfigurationErrors.Where(error => error.Code == "BF205")).IsEmpty();
    }

    [Test]
    public async Task OtherRolesAndModesKeepTheirOwnRegistration()
    {
        var service = Compile();
        var services = new ServiceCollection().AddSingleton(new DurableDispatchRoutes([service.Dispatcher], [])).BuildServiceProvider();
        var source = new DurableHostResources(services);
        var requirements = RoleArtifacts.Requirements(service.Dispatcher);
        var local = Activation(service, requirements) with
        {
            Registration = new(HostExecutionMode.Local, [], [], [], []),
        };

        await Assert.That(source.GetConfiguredResources(local)).IsNull();
        await Assert.That(source.GetConfiguredResources(local with { Role = ServiceRole.Coordinator })).IsNull();
    }

    private static async Task<HostPreflightReport> CheckAsync(CompiledService service, DurableJobRoute[] routes, bool schedules,
        bool globalRoutes = true)
    {
        var collection = new ServiceCollection().AddSingleton<IHostResourceSource, DurableHostResources>();
        if (globalRoutes)
        {
            collection.AddSingleton(new DurableDispatchRoutes([service.Dispatcher], routes));
        }

        if (schedules)
        {
            collection.AddSingleton<IReadOnlyDictionary<string, PostgresScheduleBindings>>(
                new Dictionary<string, PostgresScheduleBindings> { [service.Digest] = Scheduled(service, routes) });
        }

        await using var provider = collection.BuildServiceProvider();
        var requirements = RoleArtifacts.Requirements(service.Dispatcher);
        return await HostPreflightRegistration.CheckStartupAsync(provider, Activation(service, requirements), deployment: null);
    }

    private static HostActivationCheck Activation(CompiledService service, RoleRequirements requirements) =>
        new(requirements, new HostRegistration(HostExecutionMode.Durable, requirements.Bindings, requirements.SchemaIds,
            requirements.Header.RequiredCapabilities, requirements.Resources), ServiceRole.Dispatcher, service.Digest,
            HostConfigurationSource.CSharp("DurableHostResourcesTests.cs", 1), RequiredMode: HostExecutionMode.Durable);

    private static CompiledService Compile()
    {
        var service = Service.Create("preflight-resources");
        var payload = new Schema<string>("resources.payload");
        var reports = service.Pool("reports");
        var exports = service.Pool("exports");
        var report = service.Job("report", 1, payload, payload).In(reports).Handler("report.worker");
        service.Job("export", 1, payload, payload).In(exports).RequiresDependency("warehouse").Handler("export.worker");
        service.Schedule("daily", 1, report, CadenceDefinition.Once(DateTimeOffset.UnixEpoch)).Input("report.request", Project);
        return ServiceCompiler.Compile(service.Build()).Service!;
    }

    private static DurableJobRoute Route(CompiledService service, string job) =>
        new(service.Digest, service.Dispatcher.Jobs.Single(candidate => candidate.Key.Name == job).Key, job + "-pool", new() { Pool = 1, PerTenant = 1 });

    private static PostgresScheduleBindings Scheduled(CompiledService service, IEnumerable<DurableJobRoute> routes) =>
        new(service.Dispatcher, service.Digest,
            [ScheduleProjection.Create("report.request", new Schema<string>("resources.payload"),
                (JsonTypeInfo<string>)JsonSerializerOptions.Default.GetTypeInfo(typeof(string)), Project)],
            routes);

    private static string Project(ScheduleOccurrence occurrence) => occurrence.Schedule;
}
