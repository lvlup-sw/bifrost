// The getting-started scenario for LevelUp.Bifrost.Aspire: an Aspire AppHost that adds the inspector link, telemetry and
// operator commands to the API project. src/Bifrost.Aspire/README.md quotes the snippet below.
using Aspire.Hosting;
using Bifrost.Aspire;

namespace Bifrost.Scenarios.GettingStarted;

internal static class AppHost
{
    internal static DistributedApplication Build(string[] args)
    {
        // begin-snippet: aspire-apphost
        var builder = DistributedApplication.CreateBuilder(args);

        builder.AddProject("api", "../Documents.Api/Documents.Api.csproj")
            .WithHttpEndpoint(name: "http")
            .WithBifrostInspector()
            .WithBifrostTelemetry()
            .WithBifrostOperatorCommands();
        // end-snippet
        return builder.Build();
    }
}
