using PrDelivery.Coordinator;

namespace Bifrost.Templates.Tests;

/// <summary>
/// The hosts read the names that <c>AddBifrostInstallation</c> sets. The AppHost and runner programs compile only in the
/// instantiated template, so scripts/verify-pr-delivery-template.sh builds them. These checks pin their composition.
/// </summary>
public sealed class PrDeliveryHostTests
{
    [Test]
    public async Task ReadOptions_UnderAspire_UsesTheInstallationConnectionAndRunnerEndpoint()
    {
        var environment = new Dictionary<string, string>
        {
            ["BIFROST_WORKLOAD_CONNECTION"] = "delivery-workload",
            ["ConnectionStrings__delivery-workload"] = "Host=db;Database=workload",
            ["BIFROST_WORKER_RUNNER"] = "delivery-runner",
            ["services__delivery-runner__https__0"] = "https://localhost:7100",
            ["DELIVERY_INTAKE_TOKEN"] = "intake",
            ["DELIVERY_REPOSITORY_ROOT"] = "/data/repositories",
            ["DELIVERY_ARTIFACTS"] = "/data/artifacts",
            ["DELIVERY_RUNNER_TOKEN"] = "runner",
        };

        var options = DeliveryHost.ReadOptions(environment.GetValueOrDefault);

        await Assert.That(options.WorkloadConnection).IsEqualTo("Host=db;Database=workload");
        await Assert.That(options.RunnerUrl).IsEqualTo(new Uri("https://localhost:7100/"));
        await Assert.That(options.Tenant).IsEqualTo("default");
    }

    [Test]
    public async Task ReadOptions_WithoutAspire_UsesTheDirectSettings_AndNamesAMissingOne()
    {
        var environment = new Dictionary<string, string>
        {
            ["DELIVERY_WORKLOAD_CONNECTION"] = "Host=localhost",
            ["DELIVERY_RUNNER_URL"] = "https://runner.internal",
            ["DELIVERY_INTAKE_TOKEN"] = "intake",
            ["DELIVERY_REPOSITORY_ROOT"] = "/data/repositories",
            ["DELIVERY_ARTIFACTS"] = "/data/artifacts",
        };

        var options = DeliveryHost.ReadOptions(environment.GetValueOrDefault);
        environment.Remove("DELIVERY_ARTIFACTS");

        await Assert.That(options.WorkloadConnection).IsEqualTo("Host=localhost");
        await Assert.That(options.RunnerUrl).IsEqualTo(new Uri("https://runner.internal/"));
        await Assert.That(() => DeliveryHost.ReadOptions(environment.GetValueOrDefault))
            .Throws<InvalidOperationException>().WithMessageContaining("DELIVERY_ARTIFACTS");
    }

    [Test]
    public async Task AppHost_ComposesTheInstallationFromTheTwoHosts()
    {
        var program = await File.ReadAllTextAsync(TemplatePaths.Content("PrDelivery.AppHost/Program.cs"));

        await Assert.That(program).Contains("AddBifrostInstallation(\"delivery\", new BifrostInstallationProjects(");
        await Assert.That(program).Contains("../PrDelivery.Coordinator/PrDelivery.Coordinator.csproj");
        await Assert.That(program).Contains("../PrDelivery.Runner/PrDelivery.Runner.csproj");
        await Assert.That(program).DoesNotContain("AddPostgres");
        await Assert.That(program).DoesNotContain("AddDotnetProject");
    }

    [Test]
    public async Task Runner_MapsTheTrustedRunnerBehindATokenPolicy_OnTheDockerBackendWithPinnedDeployments()
    {
        var program = await File.ReadAllTextAsync(TemplatePaths.Content("PrDelivery.Runner/Program.cs"));

        await Assert.That(program).Contains("app.MapBifrostTrustedWorkerRunner(RunnerToken.SchemeName)");
        await Assert.That(program).Contains("AddBifrostDockerWorkerIsolation(");
        await Assert.That(program).Contains("PinnedWorkerIsolationDeployments.LoadAsync(");
        await Assert.That(program).Contains("DELIVERY_DEPLOYMENTS_SHA256");
        await Assert.That(program).Contains("CryptographicOperations.FixedTimeEquals");
        await Assert.That(program).Contains("TrustedWorkerRunner.MigrateAsync(ledger)");
    }
}
