using Microsoft.Extensions.Configuration;

var builder = DistributedApplication.CreateBuilder(args);

var viewer = builder.AddProject<Projects.Bifrost_PrAssurance>("pr-assurance-viewer")
    .WithArgs("--viewer")
    .WithHttpEndpoint(port: builder.Configuration.GetValue("BIFROST_ASSURANCE_VIEWER_PORT", 5088),
        env: "BIFROST_ASSURANCE_VIEWER_PORT")
    .WithUrl("/workflows", "Workflow history");

foreach (var setting in new[] { "POSTGRES", "TENANT", "INSTALLATION", "REPOSITORY", "VIEWER_PASSWORD" })
{
    var name = "BIFROST_ASSURANCE_" + setting;
    var parameter = builder.AddParameterFromConfiguration(setting.ToLowerInvariant().Replace('_', '-'), name,
        secret: setting is "POSTGRES" or "VIEWER_PASSWORD");
    viewer.WithEnvironment(name, parameter);
}

await builder.Build().RunAsync();
