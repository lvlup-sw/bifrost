using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Bifrost.Aspire;

namespace Bifrost.Inspector.Tests;

public sealed class BifrostInstallationTests
{
    private static readonly BifrostInstallationProjects Projects = new()
    {
        CoordinatorProjectPath = Project("samples/Bifrost.PrAssurance/Bifrost.PrAssurance.csproj"),
        RunnerProjectPath = Project("samples/Bifrost.ManagedWork/Bifrost.ManagedWork.csproj"),
    };

    [Test]
    public async Task AddBifrostInstallation_Default_AddsTwoHostsTwoServersAndTwoDatabases()
    {
        var builder = DistributedApplication.CreateBuilder();
        var installation = builder.AddBifrostInstallation("delivery", Projects);

        string[] names = builder.Resources.Where(Authored).Select(resource => resource.Name).Order(StringComparer.Ordinal).ToArray();
        await Assert.That(names).IsEquivalentTo(new[]
        {
            "delivery-coordinator", "delivery-postgres", "delivery-runner", "delivery-runner-ledger", "delivery-runner-postgres",
            "delivery-workload",
        });
        await Assert.That(installation.Name).IsEqualTo("delivery");
        await Assert.That(installation.WorkloadDatabase.Resource.Parent).IsSameReferenceAs(installation.WorkloadServer.Resource);
        await Assert.That(installation.RunnerDatabase.Resource.Parent).IsSameReferenceAs(installation.RunnerServer.Resource);
        await Assert.That(installation.RunnerServer.Resource).IsNotSameReferenceAs(installation.WorkloadServer.Resource);
    }

    [Test]
    public async Task AddBifrostInstallation_SharedServer_PutsBothDatabasesOnOneServer()
    {
        var builder = DistributedApplication.CreateBuilder();
        var installation = builder.AddBifrostInstallation("delivery", Projects, options => options.SharePostgresServer = true);

        await Assert.That(builder.Resources.OfType<PostgresServerResource>().Count()).IsEqualTo(1);
        await Assert.That(installation.RunnerServer.Resource).IsSameReferenceAs(installation.WorkloadServer.Resource);
    }

    [Test]
    public async Task AddBifrostInstallation_Hosts_ReceiveRolesConnectionsAndRunner()
    {
        var builder = DistributedApplication.CreateBuilder();
        var installation = builder.AddBifrostInstallation("delivery", Projects);

        var coordinator = await Environment(installation.Coordinator.Resource);
        await Assert.That(coordinator[BifrostInstallationVariables.Installation]).IsEqualTo("delivery");
        await Assert.That(coordinator[BifrostInstallationVariables.Role]).IsEqualTo(BifrostInstallationVariables.CoordinatorRole);
        await Assert.That(coordinator[BifrostInstallationVariables.WorkloadConnection]).IsEqualTo("delivery-workload");
        await Assert.That(coordinator[BifrostInstallationVariables.WorkerRunner]).IsEqualTo("delivery-runner");
        await Assert.That(coordinator.ContainsKey(BifrostInstallationVariables.RunnerConnection)).IsFalse();
        await Assert.That(coordinator.ContainsKey("ConnectionStrings__delivery-workload")).IsTrue();
        await Assert.That(coordinator.ContainsKey("ConnectionStrings__delivery-runner-ledger")).IsFalse();
        await Assert.That(coordinator[BifrostAspireExtensions.TelemetryEnabledVariable]).IsEqualTo("true");

        var runner = await Environment(installation.Runner.Resource);
        await Assert.That(runner[BifrostInstallationVariables.Role]).IsEqualTo(BifrostInstallationVariables.RunnerRole);
        await Assert.That(runner[BifrostInstallationVariables.WorkloadConnection]).IsEqualTo("delivery-workload");
        await Assert.That(runner[BifrostInstallationVariables.RunnerConnection]).IsEqualTo("delivery-runner-ledger");
        await Assert.That(runner.ContainsKey("ConnectionStrings__delivery-workload")).IsTrue();
        await Assert.That(runner.ContainsKey("ConnectionStrings__delivery-runner-ledger")).IsTrue();
        await Assert.That(runner.ContainsKey(BifrostInstallationVariables.WorkerRunner)).IsFalse();
    }

    [Test]
    public async Task AddBifrostInstallation_Coordinator_HasInspectorCommandsAndWaits()
    {
        var builder = DistributedApplication.CreateBuilder();
        var installation = builder.AddBifrostInstallation("delivery", Projects, options => options.InspectorPath = "ops");

        var coordinator = installation.Coordinator.Resource;
        await Assert.That(coordinator.Annotations.OfType<BifrostInspectorAnnotation>().Single().Path).IsEqualTo("/ops");
        string[] commands = coordinator.Annotations.OfType<ResourceCommandAnnotation>().Select(command => command.Name).ToArray();
        await Assert.That(commands).Contains(BifrostAspireExtensions.BurstProbeCommandName);
        await Assert.That(commands).Contains(BifrostAspireExtensions.RefreshHealthCommandName);
        await Assert.That(WaitsFor(coordinator).Order(StringComparer.Ordinal)).IsEquivalentTo(new[] { "delivery-postgres", "delivery-workload" });
        await Assert.That(WaitsFor(installation.Runner.Resource).Order(StringComparer.Ordinal))
            .IsEquivalentTo(new[] { "delivery-postgres", "delivery-runner-ledger", "delivery-runner-postgres", "delivery-workload" });
        await Assert.That(installation.Runner.Resource.Annotations.OfType<BifrostInspectorAnnotation>()).IsEmpty();
    }

    [Test]
    public async Task AddBifrostInstallation_HttpOnlyLaunchProfile_AddsHttpsEndpoint()
    {
        string directory = Directory.CreateTempSubdirectory("bifrost-installation-").FullName;
        try
        {
            string project = Path.Combine(directory, "Http.Only.csproj");
            await File.WriteAllTextAsync(project, "<Project Sdk=\"Microsoft.NET.Sdk.Web\" />");
            Directory.CreateDirectory(Path.Combine(directory, "Properties"));
            await File.WriteAllTextAsync(Path.Combine(directory, "Properties", "launchSettings.json"),
                """{ "profiles": { "http": { "commandName": "Project", "applicationUrl": "http://localhost:5080" } } }""");
            var builder = DistributedApplication.CreateBuilder();

            var installation = builder.AddBifrostInstallation("delivery",
                new BifrostInstallationProjects { CoordinatorProjectPath = project, RunnerProjectPath = project });

            string[] schemes = installation.Runner.Resource.Annotations.OfType<EndpointAnnotation>()
                .Select(endpoint => endpoint.UriScheme).Order(StringComparer.Ordinal).ToArray();
            await Assert.That(schemes).IsEquivalentTo(new[] { "http", "https" });
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    [Test]
    public async Task AddBifrostInstallation_InvalidArguments_ThrowsBeforeAddingResources()
    {
        var builder = DistributedApplication.CreateBuilder();
        await Assert.That(() => BifrostInstallationExtensions.AddBifrostInstallation(null!, "delivery", Projects))
            .Throws<ArgumentNullException>();
        await Assert.That(() => builder.AddBifrostInstallation(" ", Projects)).Throws<ArgumentException>();
        await Assert.That(() => builder.AddBifrostInstallation("delivery", Projects with { CoordinatorProjectPath = "" })).Throws<ArgumentException>();
        await Assert.That(() => builder.AddBifrostInstallation("delivery", Projects, options => options.InspectorPath = ""))
            .Throws<ArgumentException>();
        await Assert.That(builder.Resources).IsEmpty();
    }

    private static bool Authored(IResource resource) =>
        resource is PostgresServerResource or PostgresDatabaseResource || resource.GetType().Name == "DotnetProjectResource";

    private static string[] WaitsFor(IResource resource) =>
        resource.Annotations.OfType<WaitAnnotation>().Where(wait => Authored(wait.Resource))
            .Select(wait => wait.Resource.Name).ToArray();

    private static async Task<Dictionary<string, string>> Environment(IResource resource)
    {
        var values = new Dictionary<string, object>(StringComparer.Ordinal);
        var context = new EnvironmentCallbackContext(
            new DistributedApplicationExecutionContext(DistributedApplicationOperation.Run), resource, values);
        foreach (var callback in resource.Annotations.OfType<EnvironmentCallbackAnnotation>())
        {
            await callback.Callback(context);
        }

        return values.ToDictionary(pair => pair.Key, pair => pair.Value switch
        {
            string text => text,
            _ => pair.Value.ToString() ?? string.Empty,
        }, StringComparer.Ordinal);
    }

    private static string Project(string relative)
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null && !File.Exists(Path.Combine(directory.FullName, "bifrost.slnx")))
        {
            directory = directory.Parent;
        }

        return Path.Combine(directory?.FullName ?? throw new DirectoryNotFoundException("Could not locate bifrost.slnx."), relative);
    }
}
