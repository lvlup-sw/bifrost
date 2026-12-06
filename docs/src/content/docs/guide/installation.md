---
title: "Installation"
---

# Installation

This guide covers installing Strategos packages and configuring your .NET application for workflow development.

## Bifrost service jobs

For a versioned job service, install `LevelUp.Bifrost` from the candidate archive feed. The root package contains the authoring generator and local execution role. Declare the input and result schemas once, bind the generated job handle using `AddBifrost(...).UseLocalExecution().Bind(...)`, then resolve `IJobClient` in the authenticated caller's scope.

| Application role | Package | Entry point |
| --- | --- | --- |
| Local host | `LevelUp.Bifrost` | Bind a scoped handler and start the .NET host. |
| PostgreSQL dispatcher or worker | `LevelUp.Bifrost.Durable` | Configure durable storage and trusted authorities. Select `UseDurableExecution` for the dispatcher or `AddBifrostDurableWorker` for a worker. |
| HTTP host | `LevelUp.Bifrost.AspNetCore` | Map the service endpoints with the host's authentication and job policy. |
| HTTP producer | `LevelUp.Bifrost.Client` | Use `BifrostClient.Jobs(jsonOptions)` with an authenticated `HttpClient`. |

Use the same delivery key to recover a receipt after losing a response. Local receipts share the host process lifetime. The configured durable store can recover a receipt after the host restarts.

## Typed Wolverine workflows

Use a .NET 10 project. Add the core package for the step interfaces, property declarations and generator. Generated worker handlers use telemetry from the Agents package. In the host, reference Wolverine and the Marten integration used by the generated saga.

```bash
dotnet add package LevelUp.Bifrost
dotnet add package LevelUp.Bifrost.Agents
dotnet add package WolverineFx
dotnet add package WolverineFx.Marten
```

Use versions compatible with your host. The [package-consumer project](https://github.com/lvlup-sw/bifrost/blob/main/tests/package-consumers/step-migration/Consumer.csproj) shows the references used in this repository. Its [workflow declarations](https://github.com/lvlup-sw/bifrost/blob/main/tests/package-consumers/step-migration/Workflow.cs) compare the property declaration of a claim approval with its pre-4.0 counterpart.

## PostgreSQL Setup

Marten automatically creates database schemas on startup. Ensure your PostgreSQL user has the necessary permissions.

### Connection String

```json
{
  "ConnectionStrings": {
    "PostgreSQL": "Host=localhost;Database=workflows;Username=app;Password=secret"
  }
}
```

### Docker Quick Start

For local development:

```bash
docker run -d \
  --name workflow-postgres \
  -e POSTGRES_USER=app \
  -e POSTGRES_PASSWORD=secret \
  -e POSTGRES_DB=workflows \
  -p 5432:5432 \
  postgres:16
```

### Schema Migrations

Marten handles schema creation automatically. For production deployments, you can generate migration scripts:

```csharp
// During development
builder.Services.AddMarten(connectionString)
    .ApplyAllDatabaseChangesOnStartup();

// For production - generate scripts instead
var store = app.Services.GetRequiredService<IDocumentStore>();
await store.Storage.ApplyAllConfiguredChangesToDatabaseAsync();
```

## Verify the declaration

Declare an order workflow using the [first workflow tutorial](../first-workflow/) and run `dotnet build`. The build generates the workflow definition, saga, handlers and commands for the steps in the plan. A durable host also needs message routing, persistence, and registered step dependencies. See the [Wolverine and Marten host fixture](https://github.com/lvlup-sw/bifrost/tree/main/tests/Bifrost.Generators.Behavioral.Tests/Infrastructure) for running examples.

For a portable service with workers, follow the [named routes guide](../workflow-routes/). For a typed Wolverine saga with branches or approvals, continue to [typed step plans](../typed-step-plans/).
