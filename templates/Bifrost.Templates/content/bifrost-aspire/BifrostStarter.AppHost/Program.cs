using Bifrost.Aspire;

var builder = DistributedApplication.CreateBuilder(args);

var worker = builder.AddProject<Projects.BifrostStarter_Worker>("order-worker")
    .WithBifrostTelemetry();

var api = builder.AddProject<Projects.BifrostStarter_Api>("order-api")
    .WithHttpEndpoint()
    .WithExternalHttpEndpoints()
    .WithBifrostInspector()
    .WithBifrostTelemetry()
    .WithBifrostOperatorCommands()
    .WaitFor(worker);

await builder.Build().RunAsync();
