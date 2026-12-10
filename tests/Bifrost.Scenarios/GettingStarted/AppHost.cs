// The getting-started scenario for LevelUp.Bifrost.Aspire: an Aspire AppHost that adds the inspector link, telemetry and
// operator commands to the API project, and a whole installation. src/Bifrost.Aspire/README.md quotes the snippets below.
using Aspire.Hosting;
using Bifrost.Aspire;

namespace Bifrost.Scenarios.GettingStarted;

internal static class AppHost
{
    internal static DistributedApplication Build(string[] args)
    {
        #region aspire-apphost
        var builder = DistributedApplication.CreateBuilder(args);

        builder.AddProject("api", "../Documents.Api/Documents.Api.csproj")
            .WithHttpEndpoint(name: "http")
            .WithBifrostInspector()
            .WithBifrostTelemetry()
            .WithBifrostOperatorCommands();
        #endregion
        return builder.Build();
    }

    internal static BifrostInstallation BuildInstallation(IDistributedApplicationBuilder builder)
    {
        #region aspire-installation
        var installation = builder.AddBifrostInstallation("delivery", new BifrostInstallationProjects
        {
            CoordinatorProjectPath = "../Delivery.Coordinator/Delivery.Coordinator.csproj",
            RunnerProjectPath = "../Delivery.Runner/Delivery.Runner.csproj",
        });
        #endregion
        return installation;
    }
}
