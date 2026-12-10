using Bifrost.Aspire;

var builder = DistributedApplication.CreateBuilder(args);

var worker = builder.AddDotnetProject("order-worker", "../BifrostStarter.Worker/BifrostStarter.Worker.csproj")
    .WithBifrostTelemetry();

var api = builder.AddDotnetProject("order-api", "../BifrostStarter.Api/BifrostStarter.Api.csproj")
    .WithHttpEndpoint()
    .WithExternalHttpEndpoints()
    .WithBifrostInspector()
    .WithBifrostTelemetry()
    .WithBifrostOperatorCommands()
    .WaitFor(worker);

await builder.Build().RunAsync();
