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
- `WithBifrostTelemetry` sets `BIFROST_OTEL_METERS` and `BIFROST_OTEL_ACTIVITY_SOURCES` on the target resource from the same list core publishes as `Bifrost.Diagnostics.BifrostTelemetry.MeterNames` and `ActivitySourceNames`: the meters `Bifrost.Execution`, `Bifrost.Dispatch.PostgreSql`, `Bifrost.Durable`, `Bifrost.Scheduling` and `Bifrost.Steps`, and the sources `Bifrost.AspNetCore`, `Bifrost.Client`, `Bifrost.Durable`, `Bifrost.Durable.Producer`, `Bifrost.Agents.AgentFramework`, `Bifrost.Steps`, `Bifrost.Server` and `Bifrost.Server.Sdk`. The service passes these names to its OpenTelemetry `AddMeter` and `AddSource` calls; a host without an AppHost reads `BifrostTelemetry` directly. The `OTEL_DOTNET_EXPERIMENTAL_*` exporter variables are set only when the AppHost runs (run mode), never in a published deployment.
- A resource without an environment, such as an Azure Bicep template (`WithParameter` from Aspire.Hosting.Azure), takes the same names as two template parameters. `WithBifrostTelemetry` needs `IResourceWithEnvironment`, so pass the lists yourself and let the service read them as `BIFROST_OTEL_METERS` and `BIFROST_OTEL_ACTIVITY_SOURCES`:

  ```csharp
  template
      .WithParameter("bifrostOtelMeters", string.Join(',', BifrostTelemetry.MeterNames))
      .WithParameter("bifrostOtelActivitySources", string.Join(',', BifrostTelemetry.ActivitySourceNames));
  ```

- `WithBifrostOperatorCommands` attaches Aspire Dashboard HTTP commands (`WithHttpCommand`) for triggering a sample burst probe and refreshing pool and schedule health.

## A whole installation

`AddBifrostInstallation` adds a coordinator host, a trusted worker runner host and their two PostgreSQL databases in one call:

<!-- snippet: aspire-installation -->
```csharp
var installation = builder.AddBifrostInstallation("delivery", new BifrostInstallationProjects
{
    CoordinatorProjectPath = "../Delivery.Coordinator/Delivery.Coordinator.csproj",
    RunnerProjectPath = "../Delivery.Runner/Delivery.Runner.csproj",
});
```
<!-- endSnippet -->

| Resource | Role |
| --- | --- |
| `delivery-coordinator` | Coordinator and dispatcher. References the workload database and the runner. Carries the Inspector link, telemetry and operator commands. |
| `delivery-runner` | Trusted worker runner. References both databases. |
| `delivery-workload` on `delivery-postgres` | Workflow state, timers and the supervisor. |
| `delivery-runner-ledger` on `delivery-runner-postgres` | The runner's launch ledger. |

The two databases are on separate servers by default, so the protected-mode check for a separate ledger cluster passes. Set `SharePostgresServer` to put both on one server, and `PersistData` to keep data in named volumes. A project with no HTTPS endpoint in its launch profile gets one, also when the profile has an HTTP endpoint.

Each host receives `BIFROST_INSTALLATION` and `BIFROST_ROLE` (`coordinator` or `runner`). `BIFROST_WORKLOAD_CONNECTION` and `BIFROST_RUNNER_CONNECTION` name the connection strings to read. The coordinator receives `BIFROST_WORKER_RUNNER`, the runner's service-discovery name. The names are constants on `BifrostInstallationVariables`.
