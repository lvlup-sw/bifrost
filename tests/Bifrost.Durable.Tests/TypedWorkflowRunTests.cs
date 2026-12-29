using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using Wolverine;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private static WorkflowHandle<int> RunHandle(CompiledService service) =>
        new(service.Coordinator.Header.ServiceKey, "flow", 1, Schema);

    private static DurableWorkflowRuns RunClient(IServiceProvider services, string tenant,
        AuthorizeRun? authorize = null, string actor = "author", IRunObservation? observation = null)
    {
        var coordinator = services.GetRequiredService<DurableCoordinator>();
        var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = actor };
        var access = new WorkflowRunAccess(services.GetRequiredService<VisitAndResultStore>(),
            services.GetRequiredService<WorkflowTransactions>(), services.GetRequiredService<WorkflowActivationCatalog>(),
            principal, authorize ?? (static (p, _, _, _) => ValueTask.FromResult(p.ActorId == "author")));
        return new(new DurableWorkflowClient(coordinator, new ProducerPolicy(), principal, JsonSerializerOptions.Web),
            access, coordinator, JsonSerializerOptions.Web, observation);
    }

    [Test]
    public async Task TypedRunReconnectsAcrossHostReplacementAndRetainsTheOriginalActivation()
    {
        string schema = "p" + Guid.NewGuid().ToString("N");
        string tenant = Guid.NewGuid().ToString("N");
        var service = Compile(approvalFirst: true);
        var handle = RunHandle(service);
        WorkflowRunId id;
        WorkflowStartReceipt receipt;
        WorkflowActivation retained;
        try
        {
            await using (var fixture = await Fixture.StartAsync(service: service, providerSchema: schema))
            {
                await using var scope = fixture.OpenEffectScope();
                retained = scope.ServiceProvider.GetRequiredService<WorkflowActivationCatalog>().Current;
                var client = RunClient(scope.ServiceProvider, tenant);
                var result = (WorkflowStartResult<int>.Accepted)await client.StartAsync(handle, 42, "delivery");
                id = result.Run.Id;
                receipt = result.Receipt;
                await Assert.That(receipt.FirstInvocation).IsNull();
                await Assert.That(id.Value.Contains(tenant, StringComparison.Ordinal)).IsFalse();
                await Assert.That(await client.GetRunAsync(handle, new WorkflowRunId(id.Value[..^1] + "X"))).IsNull();
            }

            await using var replacement = await Fixture.StartAsync(service: service, providerSchema: schema,
                coordinatorArtifact: Digest("replacement"), retained: retained);
            await using var fresh = replacement.OpenEffectScope();
            var reconnected = RunClient(fresh.ServiceProvider, tenant);
            var run = await reconnected.GetRunAsync(handle, id);
            await Assert.That((await (run ?? throw new InvalidOperationException("Expected non-null value.")).GetSnapshotAsync()).State).IsEqualTo(42);
            var replay = (WorkflowStartResult<int>.Accepted)await reconnected.StartAsync(handle, 42, "delivery");
            await Assert.That(replay.Replayed).IsTrue();
            await Assert.That(replay.Run.Id).IsEqualTo(id);
            await Assert.That(replay.Receipt).IsEqualTo(receipt);
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    [Test]
    public async Task TypedRunAuthorizesEachCallAndRejectsMismatchedHandles()
    {
        var service = Compile();
        var handle = RunHandle(service);
        string tenant = Guid.NewGuid().ToString("N");
        await using var fixture = await Fixture.StartAsync(service: service);
        await using var scope = fixture.OpenEffectScope();
        bool allowed = false;
        var client = RunClient(scope.ServiceProvider, tenant, (_, _, _, _) => ValueTask.FromResult(allowed));
        await Assert.That(await client.StartAsync(handle, 1, "key")).IsTypeOf<WorkflowStartResult<int>.Rejected>();
        allowed = true;
        var accepted = (WorkflowStartResult<int>.Accepted)await client.StartAsync(handle, 1, "key");
        await Assert.That(accepted.Replayed).IsFalse();
        var run = accepted.Run;
        foreach (var wrong in new[] { handle with { Service = "other" }, handle with { Version = 2 }, handle with { Workflow = "other" }, handle with { StateSchema = "other" } })
        {
            await Assert.That(await client.GetRunAsync(wrong, run.Id)).IsNull();
        }

        await Assert.That(await RunClient(scope.ServiceProvider, "other").GetRunAsync(handle, run.Id)).IsNull();
        await Assert.That(await RunClient(scope.ServiceProvider, tenant, actor: "other").GetRunAsync(handle, run.Id)).IsNull();
        await Assert.That(await client.GetRunAsync(handle, new WorkflowRunId("invalid"))).IsNull();
        allowed = false;
        await Assert.That(await client.GetRunAsync(handle, run.Id)).IsNull();
        await Assert.That(await client.StartAsync(handle, 1, "key")).IsTypeOf<WorkflowStartResult<int>.Rejected>();
        await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await run.GetSnapshotAsync());
        await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await run.RequestCancellationAsync());
        allowed = true;
        using var stop = new CancellationTokenSource();
        var waiter = run.WaitForCompletionAsync(stop.Token).AsTask();
        await stop.CancelAsync();
        try
        {
            await waiter;
            throw new InvalidOperationException("Expected the observer to stop.");
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested)
        {
        }

        await Assert.That((await run.GetSnapshotAsync()).Completion).IsNull();
    }

    [Test]
    public async Task TypedKernelRunSupportsStartReplayCrossScopeConflictReconnectWatchAndCancellation()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var ct = timeout.Token;
        string prefix = "p" + Guid.NewGuid().ToString("N");
        string tenant = Guid.NewGuid().ToString("N");
        string connectionString = Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value.");
        var service = CompileThreeStepWorkflow();
        var handle = RunHandle(service);
        var routes = new DurableDispatchRoutes([service.Dispatcher],
            [.. service.Dispatcher.Jobs.Select(job => new DurableJobRoute(service.Digest, job.Key, prefix, new AllocationLimits { Pool = 1, PerTenant = 1 }))]);
        var schemas = new DurableWorkflowSchemas { Documents = prefix + "doc", Messages = prefix + "msg", Queues = prefix + "queue" };

        string? overrideScope = null;
        var step2Reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var step2Release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cancelRunStep2Reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cancelRunTokenObserved = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        IHost BuildKernelHost(WorkflowDeployment activeDeployment, CompiledService? retainedService = null, WorkflowDeployment? retainedDeployment = null) =>
            Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders()).UseWolverine(options =>
            {
                options.Services.AddSingleton<IDurableWorkflowStartPolicy>(new ScopePerDeliveryPolicy(key => overrideScope ?? $"scope-{key}"));
                options.Services.AddScoped(_ => new RemoteJobPrincipal { TenantId = tenant, ActorId = "author" });
                options.Services.AddSingleton<IDurableResultReader>((FixtureBindings)activeDeployment.Bindings);
                options.Services.AddSingleton<IWorkerEffectReconciler>(new SupervisorRunner());
                options.Services.AddWorkflowHistory();
                var pg = options.Services.AddBifrost(service, FixtureFairnessJson.Default.Options)
                    .UsePostgres(options, connectionString, schemas);
                if (retainedService is not null && retainedDeployment is not null)
                {
                    pg.AddRetainedActivation(retainedService, retainedDeployment);
                }

                pg.AddAllRoles<RunGrants>(
                        activeDeployment,
                        routes,
                        NewSupervisorLimits(),
                        new() { Interval = TimeSpan.FromMilliseconds(25), MaxOwned = 2, ScanBatch = 4 })
                    .Bind(HostJob(service), async (_, input, _, stepCt) =>
                    {
                        if (input == 15)
                        {
                            step2Reached.TrySetResult();
                            await step2Release.Task.WaitAsync(stepCt);
                        }
                        else if (input == 115)
                        {
                            cancelRunStep2Reached.TrySetResult();
                            try
                            {
                                await Bifrost.Tests.Shared.DeterministicLatch.WaitUntilCanceledAsync(stepCt);
                            }
                            catch (OperationCanceledException) when (stepCt.IsCancellationRequested)
                            {
                                cancelRunTokenObserved.TrySetResult();
                                throw;
                            }
                        }

                        return input + 10;
                    });
            }).Build();

        var initialDeployment = Deployment(service);
        WorkflowRunId firstId;
        WorkflowStartReceipt firstReceipt;
        WorkflowRunId cancelledId;

        try
        {
            using (var host = BuildKernelHost(initialDeployment))
            {
                await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
                await host.StartAsync(ct);

                await using var scope = host.Services.CreateAsyncScope();
                var client = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();

                var first = (WorkflowStartResult<int>.Accepted)await client.StartAsync(handle, 5, "run-1", ct);
                await Assert.That(first.Replayed).IsFalse();
                firstId = first.Run.Id;
                firstReceipt = first.Receipt;

                await step2Reached.Task.WaitAsync(ct);
                var midSnapshot = await first.Run.GetSnapshotAsync(ct);
                await Assert.That(midSnapshot.State).IsEqualTo(15);
                await Assert.That(midSnapshot.Completion).IsNull();

                var replay = (WorkflowStartResult<int>.Accepted)await client.StartAsync(handle, 5, "run-1", ct);
                await Assert.That(replay.Replayed).IsTrue();
                await Assert.That(replay.Run.Id).IsEqualTo(firstId);
                await Assert.That(replay.Receipt).IsEqualTo(firstReceipt);

                var inputConflict = (WorkflowStartResult<int>.Rejected)await client.StartAsync(handle, 99, "run-1", ct);
                await Assert.That(inputConflict.Reason).IsEqualTo(JobStartFailure.Conflict);

                overrideScope = "different-scope-for-run-1";
                var crossScopeConflict = (WorkflowStartResult<int>.Rejected)await client.StartAsync(handle, 5, "run-1", ct);
                await Assert.That(crossScopeConflict.Reason).IsEqualTo(JobStartFailure.Conflict);

                overrideScope = "scope-run-1";
                var sameScopeConflict = (WorkflowStartResult<int>.Rejected)await client.StartAsync(handle, 5, "different-delivery", ct);
                await Assert.That(sameScopeConflict.Reason).IsEqualTo(JobStartFailure.Conflict);
                overrideScope = null;

                await AssertNoOrphanedRunAsync(ct, tenant, connectionString);

                var step2Cursor = await ReadSecondStepCursorAsync(first.Run, ct);

                step2Release.TrySetResult();
                var tailUpdates = await first.Run.WatchAsync(step2Cursor, pageSize: 2, cancellationToken: ct).ToListAsync(ct);
                await AssertCompletionEventsAsync(tailUpdates);

                await Assert.That(await first.Run.WaitForCompletionAsync(ct)).IsEqualTo(new WorkflowCompletion<int>.Succeeded(35));
                await Assert.That(await first.Run.ReadHistoryAsync(new WorkflowCursor(firstId, 5), cancellationToken: ct).ToListAsync(ct)).IsEmpty();
                await AssertFutureCursorRejectedAsync(ct, firstId, first);

                var activeToCancel = (WorkflowStartResult<int>.Accepted)await client.StartAsync(handle, 105, "cancel-active", ct);
                cancelledId = activeToCancel.Run.Id;
                await cancelRunStep2Reached.Task.WaitAsync(ct);

                var queuedBehindActive = (WorkflowStartResult<int>.Accepted)await client.StartAsync(handle, 205, "queued-behind", ct);
                var queuedToCancel = (WorkflowStartResult<int>.Accepted)await client.StartAsync(handle, 305, "cancel-queued", ct);

                var queuedCancelRes = await queuedToCancel.Run.RequestCancellationAsync(ct);
                await Assert.That(queuedCancelRes).IsEqualTo(new WorkflowCancellationResult<int>.Completed(new WorkflowCompletion<int>.Cancelled(305)));

                var cancelResults = await Task.WhenAll(
                    activeToCancel.Run.RequestCancellationAsync(ct).AsTask(),
                    activeToCancel.Run.RequestCancellationAsync(ct).AsTask());
                await Assert.That(cancelResults[0]).IsEqualTo(cancelResults[1]);
                await Assert.That(cancelResults[0]).IsEqualTo(new WorkflowCancellationResult<int>.Completed(new WorkflowCompletion<int>.Cancelled(115)));
                await cancelRunTokenObserved.Task.WaitAsync(ct);

                var cancelledUpdates = await activeToCancel.Run.WatchAsync(cancellationToken: ct).ToListAsync(ct);
                await AssertCancelledEventsAsync(cancelledUpdates);

                await Assert.That(await queuedBehindActive.Run.WaitForCompletionAsync(ct)).IsEqualTo(new WorkflowCompletion<int>.Succeeded(235));

                await host.StopAsync(ct);
            }

            var replacementDeployment = new WorkflowDeployment
            {
                Bindings = new FixtureBindings(service.Coordinator, Digest("replacement-typed-kernel")),
                Workers = initialDeployment.Workers,
                Settings = JsonSerializer.SerializeToElement(new { replaced = true }),
                Capabilities = [],
            };
            using (var freshHost = BuildKernelHost(replacementDeployment, service, initialDeployment))
            {
                await freshHost.StartAsync(ct);
                await using var freshScope = freshHost.Services.CreateAsyncScope();
                var freshClient = freshScope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();

                var reconnected = await freshClient.GetRunAsync(handle, firstId, ct);
                await Assert.That(reconnected).IsNotNull();
                await Assert.That((await reconnected!.GetSnapshotAsync(ct)).Completion).IsEqualTo(new WorkflowCompletion<int>.Succeeded(35));

                var reconnectedCancelled = await freshClient.GetRunAsync(handle, cancelledId, ct);
                await Assert.That(reconnectedCancelled).IsNotNull();
                await Assert.That((await reconnectedCancelled!.GetSnapshotAsync(ct)).Completion).IsEqualTo(new WorkflowCompletion<int>.Cancelled(115));
                await Assert.That(await reconnectedCancelled.RequestCancellationAsync(ct))
                    .IsEqualTo(new WorkflowCancellationResult<int>.Completed(new WorkflowCompletion<int>.Cancelled(115)));

                await freshHost.StopAsync(ct);
            }
        }
        finally
        {
            step2Release.TrySetResult();
            await DropCarrierSchemasAsync(prefix);
        }

        static async Task<WorkflowCursor> ReadSecondStepCursorAsync(WorkflowRun<int> run, CancellationToken ct)
        {
            await using var liveWatch = run.WatchAsync(pageSize: 1, cancellationToken: ct).GetAsyncEnumerator(ct);
            await Assert.That(await liveWatch.MoveNextAsync()).IsTrue();
            await Assert.That((liveWatch.Current.Cursor.Sequence, liveWatch.Current.Kind, liveWatch.Current.Node)).IsEqualTo((1L, "WorkflowStarted", "flow"));
            await Assert.That(await liveWatch.MoveNextAsync()).IsTrue();
            await Assert.That((liveWatch.Current.Cursor.Sequence, liveWatch.Current.Kind, liveWatch.Current.Node)).IsEqualTo((2L, "StepDispatched", "first"));
            await Assert.That(await liveWatch.MoveNextAsync()).IsTrue();
            await Assert.That((liveWatch.Current.Cursor.Sequence, liveWatch.Current.Kind, liveWatch.Current.Node)).IsEqualTo((3L, "StepDispatched", "second"));
            return liveWatch.Current.Cursor;
        }

        static async ValueTask AssertCompletionEventsAsync(List<WorkflowUpdate> tailUpdates)
        {
            await Assert.That(tailUpdates.Select(u => (u.Cursor.Sequence, u.Kind, u.Node)).SequenceEqual([
                (4L, "StepDispatched", "third"),
                (5L, "WorkflowSucceeded", "flow"),
            ])).IsTrue();
        }

        static async ValueTask AssertCancelledEventsAsync(List<WorkflowUpdate> cancelledUpdates)
        {
            await Assert.That(cancelledUpdates.Select(u => (u.Cursor.Sequence, u.Kind, u.Node)).SequenceEqual([
                (1L, "WorkflowStarted", "flow"),
                (2L, "StepDispatched", "first"),
                (3L, "StepDispatched", "second"),
                (4L, "CancellationRequested", "flow"),
                (5L, "WorkflowCancelled", "flow"),
            ])).IsTrue();
        }

        static async ValueTask AssertFutureCursorRejectedAsync(
            CancellationToken ct,
            WorkflowRunId firstId,
            WorkflowStartResult<int>.Accepted first)
        {
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => first.Run.ReadHistoryAsync(new WorkflowCursor(firstId, 6), cancellationToken: ct).ToListAsync(ct).AsTask());
        }

        static async ValueTask AssertNoOrphanedRunAsync(CancellationToken ct, string tenant, string connectionString)
        {
            await using (var checkConnScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString, ct))
            {
                var checkConn = checkConnScope.Connection;
                await using var orphanCmd = new NpgsqlCommand(
                    "SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = 'different-scope-for-run-1'",
                    checkConn);
                PgParamBuilder.For(orphanCmd.Parameters).Text(tenant);
                await Assert.That((long)((await orphanCmd.ExecuteScalarAsync(ct)) ?? throw new InvalidOperationException("Expected non-null value."))).IsEqualTo(0L);
            }
        }
    }

    /// <remarks>
    /// Each new scope must see the current identity, and revocation must also affect existing handles.
    /// </remarks>
    [Test]
    public async Task TypedKernelRunEnforcesTenantAndActorAuthorizationWithoutExistenceLeaks()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var ct = timeout.Token;
        string prefix = "p" + Guid.NewGuid().ToString("N");
        string tenant = Guid.NewGuid().ToString("N");
        string connectionString = Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value.");
        var service = CompileThreeStepWorkflow();
        var handle = RunHandle(service);
        var deployment = Deployment(service);
        var routes = new DurableDispatchRoutes([service.Dispatcher],
            [.. service.Dispatcher.Jobs.Select(job => new DurableJobRoute(service.Digest, job.Key, prefix, new AllocationLimits { Pool = 2, PerTenant = 2 }))]);
        var schemas = new DurableWorkflowSchemas { Documents = prefix + "doc", Messages = prefix + "msg", Queues = prefix + "queue" };

        string currentTenant = tenant;
        string currentActor = "author";
        bool policyAllows = false;
        var stepHold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        try
        {
            using var host = Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders()).UseWolverine(options =>
            {
                options.Services.AddSingleton<IDurableWorkflowStartPolicy>(new ScopePerDeliveryPolicy());
                ConfigureCurrentAccess(options);
                options.Services.AddSingleton<IDurableResultReader>((FixtureBindings)deployment.Bindings);
                options.Services.AddSingleton<IWorkerEffectReconciler>(new SupervisorRunner());
                options.Services.AddWorkflowHistory();
                RegisterWorkflowRoles(connectionString, service, deployment, routes, schemas, stepHold, options);
            }).Build();

            await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await host.StartAsync(ct);

            await using (var deniedScope = host.Services.CreateAsyncScope())
            {
                var deniedClient = deniedScope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
                var deniedStart = (WorkflowStartResult<int>.Rejected)await deniedClient.StartAsync(handle, 10, "auth-key", ct);
                await Assert.That(deniedStart.Reason).IsEqualTo(JobStartFailure.NotFound);
            }

            policyAllows = true;
            WorkflowRun<int> authorRun;
            await using (var authorScope = host.Services.CreateAsyncScope())
            {
                var authorClient = authorScope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
                var accepted = (WorkflowStartResult<int>.Accepted)await authorClient.StartAsync(handle, 10, "auth-key", ct);
                await Assert.That(accepted.Replayed).IsFalse();
                authorRun = accepted.Run;

                await AssertMismatchedHandlesDeniedAsync(ct, handle, authorRun, authorClient);

                await Assert.That(await authorClient.GetRunAsync(handle, new WorkflowRunId(authorRun.Id.Value[..^1] + (authorRun.Id.Value[^1] == 'a' ? "b" : "a")), ct)).IsNull();

                currentTenant = "foreign-tenant";
                await AssertForeignTenantDeniedAsync(ct, handle, host, authorRun);

                currentTenant = tenant;
                currentActor = "intruder";
                await AssertIntruderAccessDeniedAsync(ct, handle, host, authorRun);

                currentActor = "author";
                policyAllows = false;
                await Assert.That(await authorClient.GetRunAsync(handle, authorRun.Id, ct)).IsNull();
                var revokedReplay = (WorkflowStartResult<int>.Rejected)await authorClient.StartAsync(handle, 999, "auth-key", ct);
                await Assert.That(revokedReplay.Reason).IsEqualTo(JobStartFailure.NotFound);

                await AssertRevokedOperationsAsync(authorRun, ct);
            }

            stepHold.TrySetResult();
            await host.StopAsync(ct);
        }
        finally
        {
            stepHold.TrySetResult();
            await DropCarrierSchemasAsync(prefix);
        }

        static async Task AssertRevokedOperationsAsync(WorkflowRun<int> authorRun, CancellationToken ct)
        {
            var snapEx = await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await authorRun.GetSnapshotAsync(ct));
            var histEx = await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await authorRun.ReadHistoryAsync(cancellationToken: ct).ToListAsync(ct));
            var watchEx = await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await authorRun.WatchAsync(cancellationToken: ct).ToListAsync(ct));
            var cancelEx = await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await authorRun.RequestCancellationAsync(ct));
            await Assert.That(snapEx!.Message).IsEqualTo("Workflow unavailable.");
            await Assert.That(histEx!.Message).IsEqualTo("Workflow unavailable.");
            await Assert.That(watchEx!.Message).IsEqualTo("Workflow unavailable.");
            await Assert.That(cancelEx!.Message).IsEqualTo("Workflow unavailable.");
        }

        void ConfigureCurrentAccess(WolverineOptions options)
        {
            options.Services.AddScoped(_ => new RemoteJobPrincipal { TenantId = currentTenant, ActorId = currentActor });
            options.Services.AddSingleton(new DynamicGrantToggle(() => policyAllows));
        }

        static void RegisterWorkflowRoles(
            string connectionString,
            CompiledService service,
            WorkflowDeployment deployment,
            DurableDispatchRoutes routes,
            DurableWorkflowSchemas schemas,
            TaskCompletionSource stepHold,
            WolverineOptions options)
        {
            options.Services.AddBifrost(service, FixtureFairnessJson.Default.Options)
                .UsePostgres(options, connectionString, schemas)
                .AddAllRoles<DynamicRunGrants>(
                    deployment,
                    routes,
                    NewSupervisorLimits(),
                    new() { Interval = TimeSpan.FromMilliseconds(25), MaxOwned = 2, ScanBatch = 4 })
                .Bind(HostJob(service), async (_, input, _, stepCt) =>
                {
                    await stepHold.Task.WaitAsync(stepCt);
                    return input + 10;
                });
        }

        static async ValueTask AssertForeignTenantDeniedAsync(
            CancellationToken ct,
            WorkflowHandle<int> handle,
            IHost host,
            WorkflowRun<int> authorRun)
        {
            await using (var foreignScope = host.Services.CreateAsyncScope())
            {
                var foreignClient = foreignScope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
                await Assert.That(await foreignClient.GetRunAsync(handle, authorRun.Id, ct)).IsNull();
            }
        }

        static async ValueTask AssertMismatchedHandlesDeniedAsync(
            CancellationToken ct,
            WorkflowHandle<int> handle,
            WorkflowRun<int> authorRun,
            IWorkflowRunClient authorClient)
        {
            foreach (var wrong in new[]
            {
                handle with { Service = "other" },
                handle with { Workflow = "other" },
                handle with { Version = 2 },
                handle with { StateSchema = "other" },
            })
            {
                await Assert.That(await authorClient.GetRunAsync(wrong, authorRun.Id, ct)).IsNull();
            }
        }

        static async ValueTask AssertIntruderAccessDeniedAsync(
            CancellationToken ct,
            WorkflowHandle<int> handle,
            IHost host,
            WorkflowRun<int> authorRun)
        {
            await using (var intruderScope = host.Services.CreateAsyncScope())
            {
                var intruderClient = intruderScope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
                await Assert.That(await intruderClient.GetRunAsync(handle, authorRun.Id, ct)).IsNull();

                var intruderReplayMismatch = (WorkflowStartResult<int>.Rejected)await intruderClient.StartAsync(handle, 999, "auth-key", ct);
                await Assert.That(intruderReplayMismatch.Reason).IsEqualTo(JobStartFailure.NotFound);
            }
        }
    }

    private sealed record DynamicGrantToggle(Func<bool> IsAllowed);

    private sealed class DynamicRunGrants(DynamicGrantToggle toggle) : IWorkflowRunAccess
    {
        public ValueTask<bool> AuthorizeAsync(RemoteJobPrincipal principal, WorkflowRunIdentity run,
            WorkflowRunOperation operation, CancellationToken cancellationToken) =>
            ValueTask.FromResult(toggle.IsAllowed() && principal.TenantId == run.Tenant && principal.ActorId == "author");
    }

    [Test]
    public async Task TypedKernelMode4ConcurrentStartsFenceSameDeliveryAcrossDistinctScopes()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var ct = timeout.Token;
        string prefix = "p" + Guid.NewGuid().ToString("N");
        string tenant = Guid.NewGuid().ToString("N");
        string connectionString = Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value.");
        var service = CompileThreeStepWorkflow();
        var handle = RunHandle(service);
        var deployment = Deployment(service);
        var routes = new DurableDispatchRoutes([service.Dispatcher],
            [.. service.Dispatcher.Jobs.Select(job => new DurableJobRoute(service.Digest, job.Key, prefix, new AllocationLimits { Pool = 4, PerTenant = 4 }))]);
        var schemas = new DurableWorkflowSchemas { Documents = prefix + "doc", Messages = prefix + "msg", Queues = prefix + "queue" };
        int scopeCounter = 0;

        try
        {
            using var host = Host.CreateDefaultBuilder().ConfigureLogging(logging => logging.ClearProviders()).UseWolverine(options =>
            {
                options.Services.AddSingleton<IDurableWorkflowStartPolicy>(
                    new ScopePerDeliveryPolicy(SelectNextScope));
                RegisterAuthor(tenant, options);
                options.Services.AddSingleton<IDurableResultReader>((FixtureBindings)deployment.Bindings);
                options.Services.AddSingleton<IWorkerEffectReconciler>(new SupervisorRunner());
                options.Services.AddWorkflowHistory();
                RegisterWorkflowRoles(connectionString, service, deployment, routes, schemas, options);
                AllowAllRuns(options);
            }).Build();

            await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await host.StartAsync(ct);

            var results = await Task.WhenAll(Enumerable.Range(0, 6).Select(async _ =>
            {
                await using var scope = host.Services.CreateAsyncScope();
                var client = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
                return await client.StartAsync(handle, 10, "shared-delivery-key", ct);
            }));

            int accepted = results.Count(static r => r is WorkflowStartResult<int>.Accepted);
            int conflicts = results.Count(static r => r is WorkflowStartResult<int>.Rejected { Reason: JobStartFailure.Conflict });
            await Assert.That(accepted).IsEqualTo(1);
            await Assert.That(conflicts).IsEqualTo(5);

            var winner = results.OfType<WorkflowStartResult<int>.Accepted>().Single();
            await Assert.That(await winner.Run.WaitForCompletionAsync(ct)).IsEqualTo(new WorkflowCompletion<int>.Succeeded(40));

            await host.StopAsync(ct);
        }
        finally
        {
            await DropCarrierSchemasAsync(prefix);
        }

        string SelectNextScope(string _) => $"custom-scope-{Interlocked.Increment(ref scopeCounter)}";

        static void AllowAllRuns(WolverineOptions options)
        {
            options.Services.AddSingleton(new DynamicGrantToggle(static () => true));
        }

        static void RegisterAuthor(string tenant, WolverineOptions options)
        {
            options.Services.AddScoped(_ => new RemoteJobPrincipal { TenantId = tenant, ActorId = "author" });
        }

        static void RegisterWorkflowRoles(
            string connectionString,
            CompiledService service,
            WorkflowDeployment deployment,
            DurableDispatchRoutes routes,
            DurableWorkflowSchemas schemas,
            WolverineOptions options)
        {
            options.Services.AddBifrost(service, FixtureFairnessJson.Default.Options)
                .UsePostgres(options, connectionString, schemas)
                .AddAllRoles<DynamicRunGrants>(
                    deployment,
                    routes,
                    NewSupervisorLimits(),
                    new() { Interval = TimeSpan.FromMilliseconds(25), MaxOwned = 4, ScanBatch = 4 })
                .Bind(HostJob(service), (_, input, _, _) => ValueTask.FromResult(input + 10));
        }
    }
}
