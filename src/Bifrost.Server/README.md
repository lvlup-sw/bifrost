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

## Private Fetch handlers

A `FetchHandlerBinding` pins the origin, tenant, deployment, capabilities and typed contracts. For a server, set `options.FetchHandler` in `AddBifrostServer`, allow that origin and configure one tenant and a transport key. Register the signed deployment before publishing jobs to it. For an embedded host, add the following after durable storage and any local jobs. Supply a contract from the same compiled service and independent lease and transport keys of at least 32 bytes each.

<!-- snippet: embedded-fetch-binding -->
```csharp
var binding = new FetchHandlerBinding
{
    Address = new Uri("http://lookup.internal"),
    Tenant = "orders",
    DeploymentName = "order-status",
    Jobs = [lookup],
};
builder.Services.AddBifrostFetchHandlers(binding, options =>
{
    options.LeaseSigningKey = leaseKey;
    options.HandlerTransportSigningKey = transportKey;
    options.HandlerTransportSigningKeyId = "status-v1";
});
```

Use HTTP only with a private, intercepted origin. Use HTTPS over a network. Use a separate direct pool for embedded, idempotent jobs. Startup checks every matching physical route, including retained versions and supervision required by siblings. A recovery session, a supervised pool or a callback binding disqualifies that route. Keep external writes in supervised .NET handlers. Signed memo and effect callbacks require Bifrost Server with `Callbacks = true` and a private binding to the same host that owns the current stream. The embedded kernel has a different lease and recovery protocol.

Standalone jobs and batches use the request and result schemas of the Fetch deployment selected at admission. An explicit Fetch deployment must serve the requested job version. An unknown deployment, a quarantined registration or a mismatched version rejects the batch before any job is stored. The grant records the signed binding digest. If a fresh server cannot recover the same registration and contract, it sends the job to review and never invokes a fallback handler.

A Fetch attempt ends at the earlier of the execution deadline and `HandlerUnaryTimeout` (30 seconds by default), including the final end of stream. Set this timeout to fit the job and platform limit. Discovery uses the same duration. Cancellation propagates to the transport. The server checks for unconfirmed effects before retry. Fetch rejects sessions, metered operations, unknown deployments and incompatible job schemas.

## Capabilities

- Stateless HTTP/2 ingress and admin endpoints (`start`, durable `attach`, `signal`, `signal-with-start`, and direct PostgreSQL `query` of committed `U-7` state snapshots).
- Push HTTP/2 NDJSON `HttpStepExecutor` implementing `IStepExecutor` over the `bifrost.handler.v1` wire contract (`steps:execute`, `effects:authorize`, `effects:observe`, and batched `bindings:evaluate`) with stream-reset cancellation.
- Lease-token-fenced sub-step memo writes and external effect permits backed by `bifrost_effects` and `bifrost_allocation`.
- Tenant-scoped `IWorkflowInspectionSource` behind `DurableInspectorStateProvider` and end-to-end W3C `traceparent` spans.

## HTTP startup during a storage outage

To opt in, set `BifrostServerOptions.DeferredStartupSystemIdentifier` to the decimal string returned by `SELECT system_identifier::text FROM pg_control_system()` on the intended workload cluster. Read and store it during deployment. The runtime database role needs permission to run that query. Keep the intended database name in the connection string. The identifier distinguishes clusters, and databases on one cluster share that identifier.

With that option set, the host validates its signing configuration synchronously. The dispatcher checks the cluster identity before provisioning, applies schema checks, reloads deployments and warms the pool in the background. Failed attempts back off up to five seconds between attempts. The server's recovery sweep waits for preflight. Under the configured route prefix, `GET /health/live` reports HTTP availability and `GET /health/ready` returns 503 until preflight succeeds. Durable HTTP routes return 503 while the gate is closed. Apply the host's normal access policy to the route group. The startup probe covers initialization and dispatcher restarts. It does not probe storage on every request or replace independent recovery controls.

Leave the option unset to preserve synchronous startup. Disable it before downgrading and remove deployment references to the opt-in probes.
