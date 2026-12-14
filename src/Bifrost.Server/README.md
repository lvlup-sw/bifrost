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

## Capabilities

- Stateless HTTP/2 ingress and admin endpoints (`start`, durable `attach`, `signal`, `signal-with-start`, and direct PostgreSQL `query` of committed `U-7` state snapshots).
- Push HTTP/2 NDJSON `HttpStepExecutor` implementing `IStepExecutor` over the `bifrost.handler.v1` wire contract (`steps:execute`, `effects:authorize`, `effects:observe`, and batched `bindings:evaluate`) with stream-reset cancellation.
- Lease-token-fenced sub-step memo writes and external effect permits backed by `bifrost_effects` and `bifrost_allocation`.
- Tenant-scoped `IWorkflowInspectionSource` behind `DurableInspectorStateProvider` and end-to-end W3C `traceparent` spans.
