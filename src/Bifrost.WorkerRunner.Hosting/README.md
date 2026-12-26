# Trusted worker runner host

The host maps the private HTTPS endpoints used by `HttpIsolatedWorkerLauncher`. It accepts the same launch ID for retry, lookup, stop and retirement. Its PostgreSQL ledger records the accepted request and image binding before provider I/O. A stop request blocks new starts while the provider confirms termination and its durable tombstone.

## Role and configuration

- Configure private HTTPS and a dedicated ASP.NET Core authorization policy for the trusted dispatcher identity. Authorize this runner installation only. The dispatcher uses a control-plane HTTPS credential and never forwards it to the worker.
- Supply an `NpgsqlDataSource` for the workload and a `VisitAndResultStore` reading its workflow records. Use a separate runner database for launch records. Protected operation requires a separate PostgreSQL cluster and permission to verify the system identifiers.
- Load `PinnedWorkerIsolationDeployments` with the approved manifest path and SHA-256 from trusted deployment configuration. Its bindings select a digest-pinned OCI image and restricted worker identity for an exact tenant, activation and executable.
- Register a provider-owned `IWorkerIsolationBackend` implementation explicitly. It must use the supplied launch ID for idempotent start and lookup, check authority at acceptance, enforce expiry, preserve stop tombstones across restarts, and report actual spend and provenance. With recovery enabled it also verifies the independently issued epoch before accepting launch, stop or application effects. `LevelUp.Bifrost.WorkerRunner.Docker` is a local backend. Check any backend with the `LevelUp.Bifrost.WorkerRunner.Testing` conformance kit.
- When the worker's handler throws `JobDeferredException` (which `DurableWorkerHandlers.InvokeAsync` passes through), have the backend report `IsolatedWorkerObservation.Deferred(RetryAt, Reason)` from its lookup, with the current recovery epoch and no external reference. A backend that refuses to create the container for now returns the same from its start, before it asks for acceptance. The runner passes both to the dispatcher, which closes the launch with nothing held and no attempt spent. A lookup deferral works only for a launch that never had a provider reference: the dispatcher keeps a reference from an earlier `Running` observation, and a later deferral of that launch reads as `Unknown`, so the launch is not released and the retry time is lost. A backend that uses lookup deferrals must not publish an `ExternalReference` for those launches.
- Carry the handler's outcome out of the worker. When the handler throws `NonRetryableJobException`, report `IsolatedWorkerObservation.FinalFailure(reason)`, so the dispatcher does not schedule another attempt. The local `LevelUp.Bifrost.WorkerRunner.Docker` backend does not do this yet: it reports a container's nonzero exit as an ordinary failure, so under it a deferral spends an attempt and a final failure can retry. Use it for local development only.
- Give the worker only its assignment and the permissions needed by its job, such as writing a private immutable artifact. Keep runner, dispatcher, database, and publisher credentials outside the worker image, environment, and mounts.

Provision the runner database with `TrustedWorkerRunner.MigrateAsync` before starting listeners. Register the runner using the application's actual provider and deployment adapters. The source host does not select a container service.

The manifest uses `contract` (`bifrost-worker-deployments/v1`) and a `bindings` array. Each row contains `tenant`, `activation_id`, `executable`, `image`, and `worker_identity`. The executable carries the versioned `job`, `handler`, `artifact_digest`, `handler_digest`, `input_reader_digest`, and `result_reader_digest` from the activation. The file carries identity references only. Keep credentials in the provider's configured secret store.

The independent ledger keeps the originally reserved image and identity. If a refreshed manifest removes or changes that binding, the runner can read or stop an existing external launch. It cannot create that launch when the provider reports it missing.

<!-- snippet: worker-runner-host -->
```csharp
var deployments = await PinnedWorkerIsolationDeployments.LoadAsync(manifestPath, approvedManifestSha256);
builder.Services.AddSingleton<IWorkerIsolationDeployments>(deployments);
builder.Services.AddScoped(services => new TrustedWorkerRunner(
    workloadDataSource,
    services.GetRequiredService<VisitAndResultStore>(),
    services.GetRequiredService<PostgresAllocator>(),
    runnerDataSource,
    services.GetRequiredService<IWorkerIsolationDeployments>(),
    services.GetRequiredService<IWorkerIsolationBackend>(),
    services.GetService<RecoveryRuntimeSession>()));

var app = builder.Build();
app.UseAuthentication();
app.UseAuthorization();
app.MapBifrostTrustedWorkerRunner("trusted-worker-dispatcher");
```
