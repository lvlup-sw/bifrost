# LevelUp.Bifrost.Server

Stateless ASP.NET Core server host for Bifrost durable workflows and dispatched jobs over PostgreSQL.

## Getting started

<!-- snippet: server-host -->
```csharp
builder.Services.AddBifrostServer(connectionString, options =>
{
    options.DefaultHandlerBaseUri = new Uri("https://orders-worker:8443");
    options.LeaseSigningKey = System.Security.Cryptography.RandomNumberGenerator.GetBytes(32);
});
var app = builder.Build();
app.MapBifrostServer();
```

Register each pinned deployment for its tenant with `POST /bifrost/v1/deployments`. The default address applies only to unpinned jobs.

## Capabilities

- Stateless HTTP/2 ingress and admin endpoints (`start`, durable `attach`, `signal`, `signal-with-start`, and direct PostgreSQL `query` of committed `U-7` state snapshots).
- Push HTTP/2 NDJSON `HttpStepExecutor` implementing `IStepExecutor` over the `bifrost.handler.v1` wire contract (`steps:execute`, `effects:authorize`, `effects:observe`, and batched `bindings:evaluate`) with stream-reset cancellation.
- Lease-token-fenced sub-step memo writes and external effect permits backed by `bifrost_effects` and `bifrost_allocation`.
- Tenant-scoped `IWorkflowInspectionSource` behind `DurableInspectorStateProvider` and end-to-end W3C `traceparent` spans.

## HTTP startup during a storage outage

To opt in, set `BifrostServerOptions.DeferredStartupSystemIdentifier` to the decimal string returned by `SELECT system_identifier::text FROM pg_control_system()` on the intended workload cluster. Read and store it during deployment. The runtime database role needs permission to run that query. Keep the intended database name in the connection string. The identifier distinguishes clusters, and databases on one cluster share that identifier.

With that option set, the host validates its signing configuration synchronously. The dispatcher checks the cluster identity before provisioning, applies schema checks, reloads deployments and warms the pool in the background. Failed attempts back off up to five seconds between attempts. The server's recovery sweep waits for preflight. Under the configured route prefix, `GET /health/live` reports HTTP availability and `GET /health/ready` returns 503 until preflight succeeds. During adoption, the deployment registration and discovery routes accept requests after the server loads stored deployments. Other durable routes return 503 until the server is ready. Apply the host's normal access policy to the route group. The startup probe covers initialization and dispatcher restarts. It does not probe storage on every request or replace independent recovery controls.

Leave the option unset to preserve synchronous startup. Disable it before downgrading and remove deployment references to the opt-in probes.
