// =============================================================================
// <copyright file="WorkflowCoordinatorTests.CarrierLifecycle.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using Bifrost.Builders;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Hosting;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Durable.Tests;

/// <summary>
/// The production fast path carries a run's sequential steps on one run-scoped allocator row (the carrier) or on the
/// shared PostgreSQL workflow kernel (#533 DR-2, DR-8, DR-10) and releases that slot after the run settles. These tests
/// hold the safety properties on both adapters: a restart resumes the in-flight step once with the same effect id, a lost
/// release is recovered without re-running a step, a stale lease or a fenced generation never advances the run twice, and
/// queued starts never let the pool over-admit.
/// </summary>
public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments(15, false)]
    [Arguments(25, false)]
    [Arguments(15, true)]
    [Arguments(25, true)]
    [RecoveryCase("CarrierWork", CountHost.Embedded)]
    public async Task HostRestartDuringACarriedStepResumesThatStepOnceWithTheSameEffectId(int heldInput, bool useWorkflowKernel)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        string schema = "p" + Guid.NewGuid().ToString("N");
        var compiled = CompileThreeStepWorkflow();
        var completed = new ConcurrentDictionary<int, int>();
        var effects = new ConcurrentQueue<(int Input, Guid EffectId, string Host)>();
        var entered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var never = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        try
        {
            WorkflowRunIdentity run;
            await using (var host1 = await StartCarrierHostAsync(compiled, schema, async (input, context, token) =>
            {
                return await ProcessEffectsAsync(heldInput, completed, effects, entered, never, input, context, token);
            }, useWorkflowKernel: useWorkflowKernel))
            {
                run = host1.NewRun();
                await Assert.That(await host1.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct)).IsNotNull();
                await entered.Task.WaitAsync(ct);
            }

            await using (var host2 = await StartCarrierHostAsync(compiled, schema, (input, context, _) =>
            {
                return ProcessEffects(completed, effects, input, context);
            }, useWorkflowKernel: useWorkflowKernel))
            {
                var settled = await WaitForSettledRunAsync(host2, run, useWorkflowKernel, ct);
                await Assert.That(settled.TerminalOutcome).IsEqualTo(EdgeKind.Success);
                await Assert.That(settled.State.GetInt32()).IsEqualTo(35);
            }

            await Assert.That(completed.OrderBy(p => p.Key).Select(p => (p.Key, p.Value)).SequenceEqual([(5, 1), (15, 1), (25, 1)])).IsTrue()
                .Because("every step completes exactly once across the restart");
            var host2Inputs = effects.Where(e => e.Host == "host2").Select(e => e.Input).ToArray();
            await Assert.That(host2Inputs.SequenceEqual(new[] { 5, 15, 25 }.Where(i => i >= heldInput))).IsTrue()
                .Because("host2 resumes at the held step and never re-runs an earlier one");
            Guid before = effects.Single(e => e.Host == "host1" && e.Input == heldInput).EffectId;
            Guid after = effects.Single(e => e.Host == "host2" && e.Input == heldInput).EffectId;
            await Assert.That(after).IsEqualTo(before).Because("the resumed attempt keeps the step's effect identity");
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }

        static async ValueTask<int> ProcessEffectsAsync(
            int heldInput,
            ConcurrentDictionary<int, int> completed,
            ConcurrentQueue<(int Input, Guid EffectId, string Host)> effects,
            TaskCompletionSource<bool> entered,
            TaskCompletionSource<bool> never,
            int input,
            JobAttemptContext context,
            CancellationToken token)
        {
            effects.Enqueue((input, context.EffectId, "host1"));
            if (input == heldInput)
            {
                entered.TrySetResult(true);
                await never.Task.WaitAsync(token);
            }

            completed.AddOrUpdate(input, 1, (_, n) => n + 1);
            return input + 10;
        }

        static ValueTask<int> ProcessEffects(
            ConcurrentDictionary<int, int> completed,
            ConcurrentQueue<(int Input, Guid EffectId, string Host)> effects,
            int input,
            JobAttemptContext context)
        {
            effects.Enqueue((input, context.EffectId, "host2"));
            completed.AddOrUpdate(input, 1, (_, n) => n + 1);
            return ValueTask.FromResult(input + 10);
        }
    }

    /// <summary>The direct pool pump can still request a sweep between kernel shutdown and host stop.</summary>
    [Test]
    public async Task StoppingKernelLeavesTheInterruptedStepExpiredForItsSuccessor()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        string schema = "p" + Guid.NewGuid().ToString("N");
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            await using var host = await StartCarrierHostAsync(CompileThreeStepWorkflow(), schema, async (input, _, token) =>
            {
                return await TrySetResultAsync(entered, input, token);
            }, useWorkflowKernel: true);
            var run = host.NewRun();
            var kernel = host.Services.GetRequiredService<EmbeddedWorkflowKernelService>();
            await host.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct);
            await entered.Task.WaitAsync(ct);
            await kernel.StoppingAsync(ct);
            await kernel.SweepPoolAsync(host.PhysicalPool, reclaimExpired: true, ct);

            await using var check = host.Database.CreateCommand("""
                SELECT lease_expires_at <= clock_timestamp()
                FROM bifrost_server.workflow_run
                WHERE tenant = $1 AND scope = $2 AND status = 'Running'
                """);
            PgParamBuilder.For(check.Parameters)
                .Text(run.Tenant)
                .Text(run.Scope);
            await Assert.That(await check.ExecuteScalarAsync(ct) is true).IsTrue()
                .Because("the replacement host must be able to reclaim the interrupted step immediately");
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }

        static async ValueTask<int> TrySetResultAsync(TaskCompletionSource entered, int input, CancellationToken token)
        {
            if (input == 15)
            {
                entered.TrySetResult();
                await Bifrost.Tests.Shared.DeterministicLatch.WaitUntilCanceledAsync(token);
            }

            return input + 10;
        }
    }

    // This is the single sweep delivered by a fired wake timer. A paused
    // kernel must retain it even when no later transport message arrives.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task AOneShotPoolWakeWaitsForTheHandoffDecision(bool committed)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateMigratedAsync(ct);
        await using var host = await Fixture.StartAsync(
            service: Compile(terminalFirst: true), connectionString: db.ConnectionString,
            productionFastPath: true, useWorkflowKernel: true,
            supervisedLimits: NewSupervisorLimits(), supervisedRunner: new SupervisorRunner(),
            configureProducer: services => services.AddBifrostWorkerDrain(TimeSpan.FromSeconds(1)));
        var kernel = host.Services.GetRequiredService<EmbeddedWorkflowKernelService>();
        var drain = host.Services.GetRequiredService<DurableWorkerDrain>();
        await kernel.WaitForIdleAsync(ct);
        var version = drain.IdleVersion ?? throw new InvalidOperationException("Expected an idle kernel.");
        await Assert.That(await drain.TryPauseAsync(version, ct)).IsTrue();
        try
        {
            Task wake = kernel.SweepPoolAsync(host.PhysicalPool, reclaimExpired: true, ct, checkTimedHorizon: true);
            var quiet = kernel.Quiescent();
            await Assert.That(quiet).IsFalse();
            if (committed)
                drain.BeginDrain();
            else
                drain.Resume(version);
            await wake.WaitAsync(ct);
            await kernel.WaitForIdleAsync(ct);
            await Assert.That(kernel.IsReady).IsEqualTo(!committed);
            if (RuntimeObservations.Directory is not null)
            {
                RuntimeObservations.Save<int>(committed ? "wake_stop" : "wake_resume",
                    [[quiet ? 1 : 0, kernel.IsReady ? 1 : 0, drain.Stopping.IsCancellationRequested ? 1 : 0]]);
            }
        }
        finally
        {
            drain.Resume(version);
        }
    }

    [Test]
    [Arguments(false, "local dispatcher")]
    [Arguments(true, "supervisor polling")]
    public async Task StandaloneWakeRequiresAnAutonomousOwnerForEveryPool(bool manual, string missing)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateMigratedAsync(timeout.Token);
        string pool = "remote-" + Guid.NewGuid().ToString("N");
        var failure = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            await using var host = await Fixture.StartAsync(
                service: Compile(terminalFirst: true), physicalPool: pool, connectionString: db.ConnectionString,
                supervisedLimits: manual ? NewSupervisorLimits() : null,
                supervisedRunner: manual ? new SupervisorRunner() : null,
                productionFastPath: true, useWorkflowKernel: true,
                configureProducer: RegisterWakeBoundary);
        });
        await Assert.That(failure!.Message).Contains(missing);
        await Assert.That(failure.Message).Contains(pool);
    }

    // Isolate the kernel's startup check from the transport and any actual stop attempts.
    private static void RegisterWakeBoundary(IServiceCollection services) =>
        services.AddSingleton<IWorkflowHostController>(
            _ => throw new InvalidOperationException("Startup must not contact the controller."));

    private static Task<Fixture> StartSharedPoolAsync(
        string connection, string pool, CompiledService current, WorkflowActivation retained,
        CompiledService? routed, Action<IServiceCollection> configure) =>
        Fixture.StartAsync(
            service: current, retained: retained, retainedService: routed,
            physicalPool: pool, connectionString: connection,
            supervisedLimits: NewSupervisorLimits(), supervisedRunner: new SupervisorRunner(),
            polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromSeconds(1), MaxOwned = 1, ScanBatch = 1 },
            inProcessWorker: routed is null ? null : (input, _, _) => ValueTask.FromResult(input),
            configureRoute: route => route with { LaunchSpend = 1 },
            productionFastPath: true, useWorkflowKernel: true,
            configureProducer: RegisterWakeBoundary,
            configureHost: options => configure(options.Services));

    [Test]
    [Arguments("current", false)]
    [Arguments("retained", false)]
    [Arguments("both", true)]
    [Arguments("unpinned", true)]
    public async Task SupervisedWakeCoversEachActivationSharingThePool(string dispatch, bool complete)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateMigratedAsync(timeout.Token);
        var compiled = Compile(terminalFirst: true);
        var retained = new WorkflowActivation(WorkerActivation(compiled), compiled, new FixtureBindings(compiled.Coordinator));
        string pool = "shared-" + Guid.NewGuid().ToString("N");
        string currentId = string.Empty;
        Task<Fixture> StartAsync() => StartSharedPoolAsync(db.ConnectionString, pool, compiled, retained, null,
            services =>
            {
                var catalog = services.Select(s => s.ImplementationInstance).OfType<WorkflowActivationCatalog>().Single();
                currentId = catalog.Current.Manifest.Identity;
                var registration = services.Single(s => s.ImplementationInstance is HostActivationCheck { Role: ServiceRole.Dispatcher });
                var role = (HostActivationCheck)registration.ImplementationInstance!;
                if (dispatch == "unpinned")
                {
                    return;
                }

                services.Remove(registration);
                if (dispatch is "current" or "both")
                {
                    services.AddSingleton(role with { ActivationId = currentId });
                }

                if (dispatch is "retained" or "both")
                {
                    services.AddSingleton(role with { ActivationId = retained.Manifest.Identity });
                }
            });

        if (complete)
        {
            await using var host = await StartAsync();
            await Assert.That(host.Services.GetRequiredService<EmbeddedWorkflowKernelService>().IsSupervisedKernelPool(pool)).IsTrue();
        }
        else
        {
            var failure = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            {
                await using var host = await StartAsync();
            });
            await Assert.That(failure!.Message).Contains("No dispatcher serves activation");
            await Assert.That(failure.Message).Contains(dispatch == "current" ? retained.Manifest.Identity : currentId);
            await Assert.That(failure.Message).Contains(pool);
        }

        await Assert.That(currentId).IsNotEqualTo(retained.Manifest.Identity);
    }

    [Test]
    [Arguments(true, true)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    public async Task SupervisedWakeChecksEachGraphSharingThePool(bool routeRetained, bool dispatchCurrent)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateMigratedAsync(timeout.Token);
        var current = Compile(terminalFirst: true);
        var older = Compile();
        var retained = new WorkflowActivation(WorkerActivation(older), older, new FixtureBindings(older.Coordinator));
        string pool = "graphs-" + Guid.NewGuid().ToString("N");
        Task<Fixture> StartAsync() => StartSharedPoolAsync(db.ConnectionString, pool, current, retained, routeRetained ? older : null,
            services =>
            {
                if (!dispatchCurrent)
                {
                    services.Remove(services.Single(s =>
                        s.ImplementationInstance is HostActivationCheck { Role: ServiceRole.Dispatcher } role &&
                        role.GraphDigest == current.Digest));
                }
            });

        if (routeRetained && dispatchCurrent)
        {
            await using var host = await StartAsync();
            await Assert.That(host.Services.GetRequiredService<EmbeddedWorkflowKernelService>().IsSupervisedKernelPool(pool)).IsTrue();
            return;
        }

        var failure = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            await using var host = await StartAsync();
        });
        await Assert.That(failure!.Message).Contains(routeRetained ? "No dispatcher serves activation" : "requires a route for job");
        await Assert.That(failure.Message).Contains(routeRetained ? current.Digest : retained.Manifest.Identity);
    }

    /// <summary>
    /// A direct lease survives process exit. A supervisor can reclaim the slot only
    /// after the previous owner settles the run, even if that owner crashed before release.
    /// </summary>
    [Test]
    public async Task ChangingToSupervisionReleasesOnlyOrphanedSlotsBeforeAdmittingTheNextRun()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(90));
        var ct = timeout.Token;
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateMigratedAsync(ct);
        string connection = database.ConnectionString;
        string schema = "p" + Guid.NewGuid().ToString("N");
        string pool = Pool + schema;
        var compiled = Compile(terminalFirst: true);
        var window = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var runner = new SupervisorRunner();
        WorkflowRunIdentity first;
        WorkflowRunIdentity queued;
        Guid firstWork;
        await using (var direct = await StartCarrierHostAsync(compiled, schema, async (input, _, token) =>
        {
            entered.TrySetResult();
            await Bifrost.Tests.Shared.DeterministicLatch.WaitUntilCanceledAsync(token);
            return input;
        }, connectionString: connection, useWorkflowKernel: true))
        {
            first = direct.NewRun();
            await direct.Coordinator.StartAsync(first, Json(1), window, ct);
            await entered.Task.WaitAsync(ct);
            firstWork = (Guid)(await direct.ExecuteEffectFixtureSqlAsync(
                "SELECT work_id FROM bifrost_server.workflow_slot WHERE pool=$1 AND scope=$2", pool, first.Scope))!;
            queued = direct.NewRun();
            await direct.Coordinator.StartAsync(queued, Json(2), window, ct);
            await Assert.That((long)(await direct.ExecuteEffectFixtureSqlAsync(
                "SELECT count(*) FROM bifrost_server.workflow_queue WHERE pool=$1 AND scope=$2", pool, queued.Scope))!).IsEqualTo(1L);
        }

        var refused = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            await using var wrongOwner = await StartSupervisorAsync();
        });
        await Assert.That(refused!.Message).Contains("direct workflow leases");
        long retained = await OpenKernelSlotCountAsync(connection, first);
        await Assert.That(retained).IsEqualTo(1L);
        int changed = await ExecuteAsync(connection, """
            UPDATE bifrost_server.workflow_run
            SET status = 'Succeeded', active_work_id = NULL, lease_id = NULL, lease_expires_at = NULL
            WHERE tenant=$1 AND scope=$2 AND active_work_id=$3 AND status='Running'
            """, first.Tenant, first.Scope, firstWork);
        await Assert.That(changed).IsEqualTo(1);
        long orphaned = await OpenKernelSlotCountAsync(connection, first);
        await Assert.That(orphaned).IsEqualTo(1L);
        await using var replacement = await StartSupervisorAsync();
        var kernel = replacement.Services.GetRequiredService<EmbeddedWorkflowKernelService>();
        await Assert.That(kernel.IsSupervisedKernelPool(pool)).IsTrue();
        await kernel.WaitForIdleAsync(ct);
        long remaining = await OpenKernelSlotCountAsync(connection, first);
        await Assert.That(remaining).IsZero();
        var next = await replacement.Dispatcher.TryClaimNextAsync(pool, ct);
        await Assert.That(next).IsNotNull();
        await Assert.That(next!.Value.Claim.Address.Scope).IsEqualTo(queued.Scope);
        var second = await replacement.Dispatcher.TryClaimNextAsync(pool, ct);
        await Assert.That(second).IsNull();
        await Assert.That(runner.StartCount).IsZero();
        if (RuntimeObservations.Directory is not null)
        {
            RuntimeObservations.Save<long>("carrier_switch",
                [[refused is not null ? 1 : 0, retained, changed, orphaned],
                 [remaining, next.Value.Claim.Address.Scope == queued.Scope ? 1 : 0, second is null ? 0 : 1, runner.StartCount]]);
        }

        Task<Fixture> StartSupervisorAsync() => Fixture.StartAsync(
            service: compiled, providerSchema: schema, physicalPool: pool, connectionString: connection,
            supervisedLimits: NewSupervisorLimits(), supervisedRunner: runner,
            productionFastPath: true, useWorkflowKernel: true);
    }

    /// <summary>
    /// On the kernel (#533 DR-8, DR-10), if a host settles a run outside the slot lane and crashes before its
    /// <c>release_slot_v2</c> call commits, the next host's sweeper deletes the orphaned <c>workflow_slot</c>, lowers
    /// the pool counters, and never re-runs a step. Seed the lost release only after the original sweeper exits.
    /// </summary>
    [Test]
    public async Task KernelSlotReleaseLostInACrashIsRecoveredWithoutRerunningAStep()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(90));
        var ct = timeout.Token;
        string schema = "p" + Guid.NewGuid().ToString("N");
        var compiled = CompileThreeStepWorkflow();

        string sharedConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string database = "kernel_slot_crash_" + Guid.NewGuid().ToString("N")[..14];
        string baseConn = new NpgsqlConnectionStringBuilder(sharedConn) { Database = database }.ConnectionString;
        await ExecuteAsync(sharedConn, Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(database));
        int host2Executions = 0;

        try
        {
            WorkflowRunIdentity run;
            string pool;
            string service;
            await using (var host1 = await StartCarrierHostAsync(
                compiled,
                schema,
                (input, _, _) => ValueTask.FromResult(input + 10),
                connectionString: baseConn,
                useWorkflowKernel: true))
            {
                pool = host1.PhysicalPool;
                service = host1.Documents.Options.DatabaseSchemaName;
                run = host1.NewRun();
                await Assert.That(await host1.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct)).IsNotNull();
                var settled = await WaitForSettledRunAsync(host1, run, useWorkflowKernel: true, ct);
                await Assert.That(settled.TerminalOutcome).IsEqualTo(EdgeKind.Success);
                await Assert.That(settled.State.GetInt32()).IsEqualTo(35);
            }

            Guid orphanedWorkId = Guid.CreateVersion7();
            int seededOrphanRows = await ExecuteAsync(
                baseConn,
                """
                WITH ins AS (
                    INSERT INTO bifrost_server.workflow_slot (tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at)
                    VALUES ($1, $2, $3, $4, $5, $6, $7, clock_timestamp())
                ),
                bump_pool AS (
                    UPDATE bifrost_allocation.pool SET active_count = active_count + 1 WHERE pool = $4
                )
                INSERT INTO bifrost_allocation.pool_tenant_active (pool, tenant, active_count)
                VALUES ($4, $1, 1)
                ON CONFLICT (pool, tenant) DO UPDATE SET active_count = bifrost_allocation.pool_tenant_active.active_count + 1
                """,
                run.Tenant,
                orphanedWorkId,
                Guid.CreateVersion7(),
                pool,
                run.Workflow.Name,
                run.Workflow.Version,
                run.Scope);
            await Assert.That(seededOrphanRows).IsEqualTo(1);

            await Assert.That(await OpenKernelSlotCountAsync(baseConn, run)).IsEqualTo(1L)
                .Because("the simulated crash left an orphaned workflow_slot row for the settled run");

            await using var probe = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);
            var wake = new WorkflowWakeScope(probe, service, () => [new(pool, 1, 1)], [], () => true);
            await Assert.That(await WorkflowWakePlan.ReadAsync(wake, null, ct)).IsTypeOf<WorkflowWakePlan.Ready>();

            await using (var host2 = await StartCarrierHostAsync(
                compiled,
                schema,
                (input, _, _) =>
                {
                    Interlocked.Increment(ref host2Executions);
                    return ValueTask.FromResult(input + 10);
                },
                connectionString: baseConn,
                useWorkflowKernel: true))
            {
                await HandleWaitForAsync(baseConn, run, host2);
            }

            await Assert.That(await WorkflowWakePlan.ReadAsync(wake, null, ct)).IsTypeOf<WorkflowWakePlan.Idle>();
            await using var verifyScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(baseConn, ct);
            var verify = verifyScope.Connection;
            await using var cmd = new NpgsqlCommand(
                """
                SELECT (SELECT active_count FROM bifrost_allocation.pool WHERE pool = $1),
                       coalesce((SELECT active_count FROM bifrost_allocation.pool_tenant_active WHERE pool = $1 AND tenant = $2), 0)
                """,
                verify);
            PgParamBuilder.For(cmd.Parameters)
                .Text(pool)
                .Text(run.Tenant);
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            await Assert.That(await reader.ReadAsync(ct)).IsTrue();
            await Assert.That(reader.GetInt32(0)).IsEqualTo(0).Because("the recovered slot returns to pool.active_count");
            await Assert.That(reader.GetInt32(1)).IsEqualTo(0).Because("the recovered slot returns to pool_tenant_active");
            await Assert.That(Volatile.Read(ref host2Executions)).IsEqualTo(0).Because("recovering an orphaned slot never re-runs a step");
        }
        finally
        {
            await ExecuteAsync(sharedConn, $"DROP DATABASE IF EXISTS {PgIdentifier.Quote(database)} WITH (FORCE)");
        }

        static async ValueTask HandleWaitForAsync(string baseConn, WorkflowRunIdentity run, Fixture host2)
        {
            await host2.WaitForAsync("kernel slot cleanup after lost release", async () =>
                await OpenKernelSlotCountAsync(baseConn, run) == 0 ? Guid.NewGuid() : (Guid?)null);
        }
    }

    [Test]
    [Arguments(true)]
    public async Task ACarriedHandOffWithAnExpiredCarrierLeaseNeverRunsALaterStepTwice(bool useWorkflowKernel)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        string schema = "p" + Guid.NewGuid().ToString("N");
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        var completed = new ConcurrentDictionary<int, int>();
        var step2Effects = new ConcurrentBag<Guid>();
        var entered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        try
        {
            await using var host = await StartCarrierHostAsync(CompileThreeStepWorkflow(), schema, async (input, context, token) =>
            {
                return await CollectStep2EffectsAsync(completed, step2Effects, entered, release, input, context, token);
            }, useWorkflowKernel: useWorkflowKernel);
            var run = host.NewRun();
            await host.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct);
            await entered.Task.WaitAsync(ct);
            if (useWorkflowKernel)
            {
                int expiredKernelRows = await ExecuteAsync(
                    baseConn,
                    "UPDATE bifrost_server.workflow_run SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4",
                    run.Tenant,
                    run.Workflow.Name,
                    run.Workflow.Version,
                    run.Scope);
                await Assert.That(expiredKernelRows).IsEqualTo(1);
            }
            else
            {
                int expiredIntentRows = await ExecuteAsync(
                    baseConn,
                    "UPDATE bifrost_allocation.intent SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE tenant = $1 AND scope = $2 AND outcome_kind IS NULL",
                    run.Tenant,
                    run.Scope);
                await Assert.That(expiredIntentRows).IsEqualTo(1);
            }

            release.TrySetResult(true);

            var settled = await WaitForSettledRunAsync(host, run, useWorkflowKernel, ct);
            await Assert.That(settled.TerminalOutcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(settled.State.GetInt32()).IsEqualTo(35);
            await Assert.That(completed.GetValueOrDefault(5)).IsEqualTo(1);
            await Assert.That(completed.GetValueOrDefault(25)).IsEqualTo(1)
                .Because("a stale hand-off must not advance the run a second time");
            await Assert.That(step2Effects.Distinct().Count()).IsEqualTo(1)
                .Because("a re-run of the expired step keeps its effect identity");
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }

        static async ValueTask<int> CollectStep2EffectsAsync(
            ConcurrentDictionary<int, int> completed,
            ConcurrentBag<Guid> step2Effects,
            TaskCompletionSource<bool> entered,
            TaskCompletionSource<bool> release,
            int input,
            JobAttemptContext context,
            CancellationToken token)
        {
            if (input == 15)
            {
                step2Effects.Add(context.EffectId);
                if (entered.TrySetResult(true))
                {
                    await release.Task.WaitAsync(token);
                }
            }

            completed.AddOrUpdate(input, 1, (_, n) => n + 1);
            return input + 10;
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    [Bifrost.Conventions.LockWaitTimingControl]
    public async Task AGenerationBumpDuringACarriedStepFencesTheHandOff(bool useWorkflowKernel)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        string schema = "p" + Guid.NewGuid().ToString("N");
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        int step3Runs = 0;
        var entered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var step2Done = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        try
        {
            await using var host = await StartCarrierHostAsync(
                CompileThreeStepWorkflow(), schema, HoldSecondStepAsync, useWorkflowKernel: useWorkflowKernel);
            var run = host.NewRun();
            await host.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct);
            await entered.Task.WaitAsync(ct);
            long revisionBefore = (useWorkflowKernel
                ? await ReadKernelRunStrictAsync(host, run, ct)
                : await host.ReadRunAsync(run))!.Revision;
            int bumpedRows = await ExecuteAsync(
                baseConn,
                "UPDATE bifrost_allocation.generation SET generation = generation + 1 WHERE tenant = $1 AND scope = $2",
                run.Tenant,
                run.Scope);
            await Assert.That(bumpedRows).IsEqualTo(1);
            release.TrySetResult(true);
            await step2Done.Task.WaitAsync(ct);
            if (useWorkflowKernel)
            {
                await WaitForFencedSlotReleaseAsync(baseConn, host, run);
            }
            else
            {
                await Task.Delay(TimeSpan.FromSeconds(1), ct);
            }

            await Assert.That(Volatile.Read(ref step3Runs)).IsEqualTo(0).Because("a fenced generation must not dispatch the next step");
            var after = (useWorkflowKernel
                ? await ReadKernelRunStrictAsync(host, run, ct)
                : await host.ReadRunAsync(run))!;
            await Assert.That(after.Revision).IsEqualTo(revisionBefore).Because("a fenced hand-off must not advance the cursor");
            await Assert.That(after.TerminalOutcome).IsNull();
            if (useWorkflowKernel)
            {
                await Assert.That(await OpenKernelSlotCountAsync(baseConn, run)).IsEqualTo(0L)
                    .Because("a fenced kernel hand-off releases its workflow_slot immediately");
            }
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }

        async ValueTask<int> HoldSecondStepAsync(int input, JobAttemptContext _, CancellationToken token)
        {
            if (input == 15)
            {
                entered.TrySetResult(true);
                try
                {
                    await release.Task.WaitAsync(token);
                }
                finally
                {
                    step2Done.TrySetResult(true);
                }
            }
            else if (input == 25)
            {
                Interlocked.Increment(ref step3Runs);
            }

            return input + 10;
        }

        static async ValueTask WaitForFencedSlotReleaseAsync(string baseConn, Fixture host, WorkflowRunIdentity run)
        {
            await host.WaitForAsync(
                "fenced kernel slot release",
                async () => await OpenKernelSlotCountAsync(baseConn, run) == 0 ? Guid.NewGuid() : (Guid?)null);
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    [Bifrost.Conventions.LockWaitTimingControl]
    public async Task TwoStartLanesWithQueuedReleasesNeverExceedThePoolCapacity(bool useWorkflowKernel)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(90));
        var ct = timeout.Token;
        const int capacity = 3;
        const int runs = 30;
        string schema = "p" + Guid.NewGuid().ToString("N");
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        int inFlightRuns = 0;
        int maxInFlightRuns = 0;
        long maxLeased = 0;

        try
        {
            await using var host = await StartCarrierHostAsync(
                CompileThreeStepWorkflow(),
                schema,
                TrackInFlightAsync,
                new AllocationLimits { Pool = capacity, PerTenant = capacity },
                new WorkflowPendingLimits { Pool = runs, PerTenant = runs },
                useWorkflowKernel: useWorkflowKernel);

            await RunWithSamplingAsync(host);

            await Assert.That(Volatile.Read(ref maxInFlightRuns)).IsLessThanOrEqualTo(capacity);
            await Assert.That(Volatile.Read(ref maxInFlightRuns)).IsGreaterThanOrEqualTo(2).Because("runs must overlap for the cap to be tested");
            await Assert.That(Interlocked.Read(ref maxLeased)).IsLessThanOrEqualTo(capacity);
            await Assert.That(Interlocked.Read(ref maxLeased)).IsGreaterThan(0L).Because("the sampler must have observed leased rows");
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }

        async ValueTask<int> TrackInFlightAsync(int input, JobAttemptContext _, CancellationToken token)
        {
            if (input % 1000 == 5)
            {
                int now = Interlocked.Increment(ref inFlightRuns);
                InterlockedMax(ref maxInFlightRuns, now);
            }

            await Task.Delay(10, token);
            if (input % 1000 == 25)
            {
                Interlocked.Decrement(ref inFlightRuns);
            }

            return input + 10;
        }

        async Task RunWithSamplingAsync(Fixture host)
        {
            using var sampling = CancellationTokenSource.CreateLinkedTokenSource(ct);
            var sampler = Task.Run(() => SampleLeasesAsync(host, sampling.Token), sampling.Token);
            try
            {
                await RunAndVerifyStartsAsync(host);
            }
            finally
            {
                await sampling.CancelAsync();
                try
                {
                    await sampler;
                }
                catch (OperationCanceledException) when (sampling.IsCancellationRequested)
                {
                }
            }
        }

        async Task SampleLeasesAsync(Fixture host, CancellationToken token)
        {
            const string leasedQuery = """
                SELECT (SELECT count(*) FROM bifrost_allocation.intent WHERE pool = $1 AND outcome_kind IS NULL AND lease_id IS NOT NULL)
                     + (SELECT count(*) FROM bifrost_server.workflow_slot WHERE pool = $1)
                """;
            await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(baseConn, token);
            var connection = connectionScope.Connection;
            await using var cmd = new NpgsqlCommand(leasedQuery, connection);
            PgParamBuilder.For(cmd.Parameters).Text(host.PhysicalPool);
            while (!token.IsCancellationRequested)
            {
                long leased = (long)(await cmd.ExecuteScalarAsync(token))!;
                InterlockedMax(ref maxLeased, leased);
                await Task.Delay(2, token);
            }
        }

        async Task RunAndVerifyStartsAsync(Fixture host)
        {
            var identities = Enumerable.Range(1, runs).Select(_ => host.NewRun()).ToArray();
            var starts = await Task.WhenAll(identities.Select((run, i) =>
                host.Coordinator.StartAsync(run, Json((i + 1) * 1000 + 5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct)));
            await Assert.That(starts.All(s => s is not null)).IsTrue().Because("pending room covers every start");
            var deadline = DateTime.UtcNow.AddSeconds(60);
            int settledCount = 0;
            while (DateTime.UtcNow < deadline)
            {
                settledCount = await CountSettledAsync(host, identities);

                if (settledCount == runs)
                {
                    break;
                }

                await Task.Delay(100, ct);
            }

            long openIntents = (long)(await host.ExecuteEffectFixtureSqlAsync(
                "SELECT count(*) FROM bifrost_allocation.intent WHERE pool = $1 AND outcome_kind IS NULL", host.PhysicalPool))!;
            long pending = (long)(await host.ExecuteEffectFixtureSqlAsync(
                "SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE pool = $1", host.PhysicalPool))!;
            int activeCount = Convert.ToInt32(await host.ExecuteEffectFixtureSqlAsync(
                "SELECT coalesce((SELECT active_count FROM bifrost_allocation.pool WHERE pool = $1), -1)", host.PhysicalPool));
            await Assert.That(settledCount).IsEqualTo(runs)
                .Because($"all runs settle (open intents {openIntents}, pending {pending}, pool active_count {activeCount}, in flight {Volatile.Read(ref inFlightRuns)})");
        }

        async Task<int> CountSettledAsync(Fixture host, WorkflowRunIdentity[] identities)
        {
            int settledCount = 0;
            foreach (var run in identities)
            {
                WorkflowRunDocument? doc;
                if (useWorkflowKernel)
                {
                    var kernelRow = await EmbeddedWorkflowKernelStore.TryReadKernelRunAsync(
                        host.Database,
                        run.Tenant,
                        run.Workflow.Name,
                        run.Workflow.Version,
                        run.Scope,
                        ct);
                    doc = kernelRow is null ? null : EmbeddedWorkflowKernelStore.ToRunDocumentSnapshot(kernelRow);
                }
                else
                {
                    doc = await host.ReadRunAsync(run);
                }

                if (doc?.TerminalOutcome == EdgeKind.Success)
                {
                    settledCount++;
                }
            }

            return settledCount;
        }
    }

    private static void InterlockedMax(ref int target, int value)
    {
        int current;
        while (value > (current = Volatile.Read(ref target)) && Interlocked.CompareExchange(ref target, value, current) != current)
        {
        }
    }

    private static void InterlockedMax(ref long target, long value)
    {
        long current;
        while (value > (current = Interlocked.Read(ref target)) && Interlocked.CompareExchange(ref target, value, current) != current)
        {
        }
    }

    private static Task<Fixture> StartCarrierHostAsync(
        CompiledService compiled,
        string schema,
        Func<int, JobAttemptContext, CancellationToken, ValueTask<int>> worker,
        AllocationLimits? limits = null,
        WorkflowPendingLimits? pending = null,
        string? connectionString = null,
        bool useWorkflowKernel = false) =>
        Fixture.StartAsync(
            service: compiled,
            providerSchema: schema,
            physicalPool: Pool + schema,
            supervisedLimits: NewSupervisorLimits(),
            polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = 8, ScanBatch = 16 },
            effects: true,
            effectPlan: new FixtureRerunEffectPlan(),
            inProcessWorker: worker,
            productionFastPath: true,
            allocationLimits: limits,
            pending: pending,
            connectionString: connectionString,
            useWorkflowKernel: useWorkflowKernel);

    private static async Task<WorkflowRunDocument> WaitForSettledRunAsync(
        Fixture fixture,
        WorkflowRunIdentity run,
        bool useWorkflowKernel,
        CancellationToken ct)
    {
        _ = useWorkflowKernel;
        await fixture.WaitForAsync("settled kernel run " + run.Scope, async () =>
        {
            var kernelRow = await EmbeddedWorkflowKernelStore.TryReadKernelRunAsync(
                fixture.Database,
                run.Tenant,
                run.Workflow.Name,
                run.Workflow.Version,
                run.Scope,
                ct);
            var snapshot = kernelRow is null ? null : EmbeddedWorkflowKernelStore.ToRunDocumentSnapshot(kernelRow);
            return snapshot?.TerminalOutcome is not null ? (snapshot.LastTerminalInvocation ?? snapshot.Id) : null;
        });
        return (await ReadKernelRunStrictAsync(fixture, run, ct))!;
    }

    private static async Task<WorkflowRunDocument?> ReadKernelRunStrictAsync(
        Fixture fixture,
        WorkflowRunIdentity run,
        CancellationToken ct)
    {
        var kernelRow = await EmbeddedWorkflowKernelStore.TryReadKernelRunAsync(
            fixture.Database,
            run.Tenant,
            run.Workflow.Name,
            run.Workflow.Version,
            run.Scope,
            ct);
        return kernelRow is null ? null : EmbeddedWorkflowKernelStore.ToRunDocumentSnapshot(kernelRow);
    }

    private static async Task<long> OpenKernelSlotCountAsync(string connection, WorkflowRunIdentity run)
    {
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connection);
        var conn = connScope.Connection;
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*) FROM bifrost_server.workflow_slot WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4",
            conn);
        PgParamBuilder.For(cmd.Parameters)
            .Text(run.Tenant)
            .Text(run.Workflow.Name)
            .Int(run.Workflow.Version)
            .Text(run.Scope);
        return (long)(await cmd.ExecuteScalarAsync())!;
    }

    private static async Task<int> ExecuteAsync(string connection, string sql, params object[] parameters)
    {
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connection);
        var conn = connScope.Connection;
        await using var cmd = new NpgsqlCommand(sql, conn);
        foreach (var parameter in parameters)
        {
            PgParamBuilder.For(cmd.Parameters).Dynamic(parameter);
        }

        return await cmd.ExecuteNonQueryAsync();
    }

    private static async Task DropCarrierSchemasAsync(string schema, string? connection = null)
    {
        await ExecuteAsync(
            connection ?? Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Missing test database."),
            $"DROP SCHEMA IF EXISTS \"{schema}doc\", \"{schema}msg\", \"{schema}queue\" CASCADE");
    }
}
