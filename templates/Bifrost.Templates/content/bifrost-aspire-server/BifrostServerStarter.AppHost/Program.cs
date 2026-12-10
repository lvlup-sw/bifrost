using Bifrost.Aspire;

var builder = DistributedApplication.CreateBuilder(args);

var postgres = builder.AddPostgres("postgres")
    .AddDatabase("bifrost-db");

var server = builder.AddBifrostServer<Projects.BifrostServerStarter_Server>("bifrost-server", postgres);

builder.AddProject<Projects.BifrostServerStarter_Handler>("order-handler")
    .WithHttpEndpoint(name: "http")
    .WithEndpoint("http", endpoint => endpoint.Transport = "http2")
    .WithBifrostServer(server, deploymentId: "orders-v1");

await builder.Build().RunAsync();
