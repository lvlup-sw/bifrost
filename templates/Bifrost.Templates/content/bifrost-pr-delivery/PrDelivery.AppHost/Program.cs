using System.Security.Cryptography;
using Bifrost.Aspire;

var builder = DistributedApplication.CreateBuilder(args);

var data = Path.GetFullPath(builder.Configuration["Delivery:DataDirectory"] ?? Path.Combine(builder.AppHostDirectory, "..", ".delivery"));
var deployments = Path.Combine(data, "deployments.json");
var runnerToken = Convert.ToHexStringLower(RandomNumberGenerator.GetBytes(32));
var intakeToken = builder.AddParameter("intake-token", secret: true);

var delivery = builder.AddBifrostInstallation("delivery", new BifrostInstallationProjects
{
    CoordinatorProjectPath = "../PrDelivery.Coordinator/PrDelivery.Coordinator.csproj",
    RunnerProjectPath = "../PrDelivery.Runner/PrDelivery.Runner.csproj",
});

delivery.Runner
    .WithEnvironment("DELIVERY_RUNNER_TOKEN", runnerToken)
    .WithEnvironment("DELIVERY_RUNNER_DATA", Path.Combine(data, "runner"))
    .WithEnvironment("DELIVERY_ARTIFACTS", Path.Combine(data, "artifacts"))
    .WithEnvironment("DELIVERY_DEPLOYMENTS", deployments)
    .WithEnvironment("DELIVERY_DEPLOYMENTS_SHA256", builder.Configuration["Delivery:DeploymentsSha256"] ?? string.Empty);

delivery.Coordinator
    .WithEnvironment("DELIVERY_RUNNER_TOKEN", runnerToken)
    .WithEnvironment("DELIVERY_INTAKE_TOKEN", intakeToken)
    .WithEnvironment("DELIVERY_ARTIFACTS", Path.Combine(data, "artifacts"))
    .WithEnvironment("DELIVERY_REPOSITORY_ROOT", Path.Combine(data, "repositories"));

await builder.Build().RunAsync();
