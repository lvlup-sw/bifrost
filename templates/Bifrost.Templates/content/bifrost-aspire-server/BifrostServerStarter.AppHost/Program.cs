using Bifrost.Aspire;

var builder = DistributedApplication.CreateBuilder(args);

var postgres = builder.AddPostgres("postgres")
    .AddDatabase("bifrost-db");

var server = builder.AddBifrostServer("bifrost-server", postgres, "../BifrostServerStarter.Server/BifrostServerStarter.Server.csproj");

var handler = builder.AddDotnetProject("order-handler", "../BifrostServerStarter.Handler/BifrostServerStarter.Handler.csproj")
    .WithHttpEndpoint(name: "http")
    .WithEndpoint("http", endpoint => endpoint.Transport = "http2")
    .WithBifrostServer(server, deploymentId: "orders-v1");

server.WithEnvironment("BIFROST_DEFAULT_HANDLER_URL", handler.GetEndpoint("http"));

await builder.Build().RunAsync();
