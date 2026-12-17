---
title: "Installation"
---

Choose packages by process. Use matching versions for the generator, runtime and contracts. If you are following a sample from main, build the checkout to include changes that have yet to ship.

## Bifrost service jobs

For a versioned job service, install `LevelUp.Bifrost`. The root package contains the authoring generator and local execution role. Declare the input and result schemas once, bind the generated job handle using `AddBifrost(...).UseLocalExecution().Bind(...)`, then resolve `IJobClient` in the authenticated caller's scope.

| Application role | Package | Entry point |
| --- | --- | --- |
| Local host | `LevelUp.Bifrost` | Bind a scoped handler and start the .NET host. |
| PostgreSQL dispatcher or worker | `LevelUp.Bifrost.Durable` | Configure durable storage and trusted authorities. Select `UseDurableExecution` for the dispatcher or `AddBifrostDurableWorker` for a worker. |
| HTTP/2 coordinator | `LevelUp.Bifrost.Server` | [Configure the server](../server/) with PostgreSQL and a handler endpoint. |
| Stateless handler | `LevelUp.Bifrost.Server.Sdk` | Register and map the handler SDK in the worker. |
| HTTP host | `LevelUp.Bifrost.AspNetCore` | Map the service endpoints with the host's authentication and job policy. |
| HTTP producer | `LevelUp.Bifrost.Client` | Use `BifrostClient.Jobs(jsonOptions)` with an authenticated `HttpClient`. |

Use the same delivery key to recover a receipt after losing a response. Local receipts share the host process lifetime. The configured durable store can recover a receipt after the host restarts.

## Durable hosts

A durable host adds `LevelUp.Bifrost.Durable`, which runs directly on PostgreSQL (`Npgsql` and `LevelUp.Bifrost.Schema`) with zero Marten or Wolverine dependencies. Add `LevelUp.Bifrost.Durable.Wolverine` only when the host publishes external `IWorkflowTerminalMessage` envelopes through Wolverine's PostgreSQL transactional outbox or consumes Wolverine queues.

```bash
dotnet add package LevelUp.Bifrost
dotnet add package LevelUp.Bifrost.Durable
```

## PostgreSQL Setup

The durable runtime stores its workflow kernel, allocator, supervisor, and internal transport tables in PostgreSQL. The user that applies the schema needs permission to create schemas and tables.

### Connection String

```json
{
  "ConnectionStrings": {
    "PostgreSQL": "Host=localhost;Database=workflows;Username=app;Password=secret"
  }
}
```

> **Direct session required:** Durable hosts must connect directly to PostgreSQL (typically port `5432`). Transaction poolers such as Cloudflare Hyperdrive, PgBouncer in transaction mode, or PlanetScale's pooled port `6432` are not supported because `PostgresWakeNotifier` uses `LISTEN bifrost_pool_wake` on an unpooled session (and optional `LevelUp.Bifrost.Durable.Wolverine` queues use `LISTEN wolverine_queue_wakeup` plus session advisory locks). At startup, `DurableSchemaPreflight` verifies `LISTEN`/`NOTIFY` delivery and fails fast if the connection is behind a transaction pooler. A separate edge Worker can still use Hyperdrive for its own data and call Bifrost over HTTP.

### Docker Quick Start

For local development:

```bash
docker run -d \
  --name workflow-postgres \
  -e POSTGRES_USER=app \
  -e POSTGRES_PASSWORD=secret \
  -e POSTGRES_DB=workflows \
  -p 127.0.0.1:5432:5432 \
  postgres:16
```

### Schema Migrations

Call `MigrateBifrostWorkflowStorageAsync` on the built host's services before the first host starts. It applies the `allocator`, `workflow`, and `effects` migrations (and Wolverine storage when `LevelUp.Bifrost.Durable.Wolverine` is registered). A host does not change the schema on startup. The `bifrost-schema` CLI inspects, plans, and applies individual `LevelUp.Bifrost.Schema` stores.

## Verify the declaration

Declare a catalog using the [named routes guide](../workflow-routes/) and run `dotnet build`. The build compiles the service graph and, when `BifrostServiceRole` is set, the role's manifest. An invalid catalog fails the build with `BF` diagnostics.
