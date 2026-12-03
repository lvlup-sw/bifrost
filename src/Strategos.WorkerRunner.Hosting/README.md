# Trusted worker runner host

The host maps the private HTTPS endpoints used by `HttpIsolatedWorkerLauncher`. It accepts the same launch ID for retry, lookup, stop and retirement. Its PostgreSQL ledger records the accepted request and image binding before provider I/O. A stop request blocks new starts while the provider confirms termination and its durable tombstone.

## Role and configuration

- Configure private HTTPS and a dedicated ASP.NET Core authorization policy for the trusted dispatcher identity. Authorize this runner installation only. The dispatcher uses a control-plane HTTPS credential and never forwards it to the worker.
- Supply an `NpgsqlDataSource` for the workload and an `IDocumentStore` reading its workflow documents. Use a separate runner database for launch records. Protected operation requires a separate PostgreSQL cluster and permission to verify the system identifiers.
- Register an application-owned `IWorkerIsolationDeployments` implementation. Select the durable activation's executable digest and return a digest-pinned OCI image and restricted worker identity from trusted configuration.
- Register a provider-owned `IWorkerIsolationBackend` implementation explicitly. It must use the supplied launch ID for idempotent start and lookup, check authority at acceptance, enforce expiry, preserve stop tombstones across restarts, and report actual spend and provenance. With recovery enabled it also verifies the independently issued epoch before accepting launch, stop or application effects.
- Give the worker only its assignment and the permissions needed by its job, such as writing a private immutable artifact. Keep runner, dispatcher, database, and publisher credentials outside the worker image, environment, and mounts.

Provision the runner database with `TrustedWorkerRunner.MigrateAsync` before starting listeners. Register the runner using the application's actual provider and deployment adapters. The source host does not select a container service.

```csharp
builder.Services.AddScoped(services => new TrustedWorkerRunner(
    workloadDataSource,
    services.GetRequiredService<IDocumentStore>(),
    services.GetRequiredService<PostgresAllocator>(),
    runnerDataSource,
    services.GetRequiredService<IWorkerIsolationDeployments>(),
    services.GetRequiredService<IWorkerIsolationBackend>(),
    services.GetService<RecoveryRuntimeSession>()));

var app = builder.Build();
app.UseAuthentication();
app.UseAuthorization();
app.MapStrategosTrustedWorkerRunner("trusted-worker-dispatcher");
```
