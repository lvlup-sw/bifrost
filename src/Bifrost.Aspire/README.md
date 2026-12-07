# LevelUp.Bifrost.Aspire

`.NET Aspire` AppHost extensions for Bifrost services.

## Usage

```csharp
using Bifrost.Aspire;

var builder = DistributedApplication.CreateBuilder(args);

var api = builder.AddProject<Projects.BifrostStarter_Api>("api")
    .WithHttpEndpoint(name: "http")
    .WithBifrostInspector()
    .WithBifrostTelemetry()
    .WithBifrostOperatorCommands();

builder.Build().Run();
```

## Capabilities

- `WithBifrostInspector` registers a one-click **Workflows & Pools** URL pill in the `.NET Aspire` Dashboard (`WithUrl` or `WithUrlForEndpoint`).
- `WithBifrostTelemetry` configures Bifrost OpenTelemetry meter, activity source, and `OTEL_DOTNET_EXPERIMENTAL_*` environment variables on the target resource.
- `WithBifrostOperatorCommands` attaches Aspire Dashboard HTTP commands (`WithHttpCommand`) for triggering a sample burst probe and refreshing pool and schedule health.
