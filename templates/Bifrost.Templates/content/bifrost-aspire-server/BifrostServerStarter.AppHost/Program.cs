using Bifrost.Aspire;

var builder = DistributedApplication.CreateBuilder(args);

var postgres = builder.AddPostgres("postgres")
    .AddDatabase("bifrost-db");

var server = builder.AddBifrostServer("bifrost-server", postgres, "../BifrostServerStarter.Server/BifrostServerStarter.Server.csproj");

builder.AddDotnetProject("order-handler", "../BifrostServerStarter.Handler/BifrostServerStarter.Handler.csproj")
    .WithHttpEndpoint(name: BifrostServerResource.PrimaryEndpointName)
    .WithEndpoint(BifrostServerResource.PrimaryEndpointName, endpoint => endpoint.Transport = "http2")
    .WithBifrostServer(server, deploymentId: "orders-v1");

await builder.Build().RunAsync();
