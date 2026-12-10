# LevelUp.Bifrost.Aspire

`.NET Aspire` AppHost extensions for Bifrost services.

## Usage

<!-- snippet: aspire-apphost -->
```csharp
var builder = DistributedApplication.CreateBuilder(args);

builder.AddProject("api", "../Documents.Api/Documents.Api.csproj")
    .WithHttpEndpoint(name: "http")
    .WithBifrostInspector()
    .WithBifrostTelemetry()
    .WithBifrostOperatorCommands();
```

## Capabilities

- `WithBifrostInspector` registers a one-click **Workflows & Pools** URL pill in the `.NET Aspire` Dashboard (`WithUrl` or `WithUrlForEndpoint`).
- `WithBifrostTelemetry` sets `BIFROST_OTEL_METERS` and `BIFROST_OTEL_ACTIVITY_SOURCES` on the target resource from the same list core publishes as `Bifrost.Diagnostics.BifrostTelemetry.MeterNames` and `ActivitySourceNames`: the meters `Bifrost.Execution`, `Bifrost.Dispatch.PostgreSql`, `Bifrost.Durable`, `Bifrost.Scheduling` and `Bifrost.Steps`, and the sources `Bifrost.AspNetCore`, `Bifrost.Client`, `Bifrost.Durable`, `Bifrost.Agents.AgentFramework` and `Bifrost.Steps`. The service passes these names to its OpenTelemetry `AddMeter` and `AddSource` calls; a host without an AppHost reads `BifrostTelemetry` directly. The `OTEL_DOTNET_EXPERIMENTAL_*` exporter variables are set only when the AppHost runs (run mode), never in a published deployment.
- A resource without an environment, such as an Azure Bicep template (`WithParameter` from Aspire.Hosting.Azure), takes the same names as two template parameters. `WithBifrostTelemetry` needs `IResourceWithEnvironment`, so pass the lists yourself and let the service read them as `BIFROST_OTEL_METERS` and `BIFROST_OTEL_ACTIVITY_SOURCES`:

  ```csharp
  template
      .WithParameter("bifrostOtelMeters", string.Join(',', BifrostTelemetry.MeterNames))
      .WithParameter("bifrostOtelActivitySources", string.Join(',', BifrostTelemetry.ActivitySourceNames));
  ```

- `WithBifrostOperatorCommands` attaches Aspire Dashboard HTTP commands (`WithHttpCommand`) for triggering a sample burst probe and refreshing pool and schedule health.
