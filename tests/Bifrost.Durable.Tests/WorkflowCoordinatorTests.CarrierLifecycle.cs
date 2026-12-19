// =============================================================================
// <copyright file="WorkflowCoordinatorTests.CarrierLifecycle.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using Bifrost.Builders;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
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
                effects.Enqueue((input, context.EffectId, "host1"));
                if (input == heldInput)
                {
                    entered.TrySetResult(true);
                    await never.Task.WaitAsync(token);
                }

                completed.AddOrUpdate(input, 1, (_, n) => n + 1);
                return input + 10;
            }, useWorkflowKernel: useWorkflowKernel))
            {
                run = host1.NewRun();
                await Assert.That(await host1.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct)).IsNotNull();
                await entered.Task.WaitAsync(ct);
            }

            await using (var host2 = await StartCarrierHostAsync(compiled, schema, (input, context, _) =>
            {
                effects.Enqueue((input, context.EffectId, "host2"));
                completed.AddOrUpdate(input, 1, (_, n) => n + 1);
                return ValueTask.FromResult(input + 10);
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
                if (input == 15)
                {
                    entered.TrySetResult();
                    await Task.Delay(Timeout.InfiniteTimeSpan, token);
                }

                return input + 10;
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
            check.Parameters.AddWithValue(run.Tenant);
            check.Parameters.AddWithValue(run.Scope);
            await Assert.That(await check.ExecuteScalarAsync(ct) is true).IsTrue()
                .Because("the replacement host must be able to reclaim the interrupted step immediately");
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    /// <remarks>A private database isolates the trigger that rejects release after settlement, simulating a crash.</remarks>
    [Test]
    public async Task CarrierReleaseLostInACrashIsSupersededAsRunSettledWithoutRerunningAStep()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(90));
        var ct = timeout.Token;
        string schema = "p" + Guid.NewGuid().ToString("N");
        string trigger = "crash_" + Guid.NewGuid().ToString("N");
        var compiled = CompileThreeStepWorkflow();

        string sharedConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string database = "carrier_crash_" + Guid.NewGuid().ToString("N")[..16];
        string baseConn = new NpgsqlConnectionStringBuilder(sharedConn) { Database = database }.ConnectionString;
        await ExecuteAsync(sharedConn, $"CREATE DATABASE \"{database}\"");
        int host2Executions = 0;

        try
        {
            WorkflowRunIdentity run;
            string pool;
            await using (var host1 = await StartCarrierHostAsync(compiled, schema, (input, _, _) => ValueTask.FromResult(input + 10), connectionString: baseConn))
            {
                pool = host1.PhysicalPool;
                run = host1.NewRun();

                await ExecuteAsync(baseConn, $$"""
                    CREATE FUNCTION public.{{trigger}}() RETURNS trigger LANGUAGE plpgsql AS $f$
                    BEGIN
                        RAISE EXCEPTION 'injected crash before carrier release';
                    END
                    $f$;
                    CREATE TRIGGER {{trigger}} BEFORE UPDATE ON bifrost_allocation.intent FOR EACH ROW
                    WHEN (OLD.tenant = '{{run.Tenant}}' AND OLD.scope = '{{run.Scope}}' AND OLD.outcome_kind IS NULL AND NEW.outcome_kind IS NOT NULL)
                    EXECUTE FUNCTION public.{{trigger}}();
                    """);

                await Assert.That(await host1.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct)).IsNotNull();
                var settled = await WaitForSettledRunAsync(host1, run, useWorkflowKernel: false, ct);
                await Assert.That(settled.TerminalOutcome).IsEqualTo(EdgeKind.Success);
                await Assert.That(settled.State.GetInt32()).IsEqualTo(35);
                await Task.Delay(500, ct);
            }

            await ExecuteAsync(baseConn, $"DROP TRIGGER {trigger} ON bifrost_allocation.intent; DROP FUNCTION public.{trigger}();");
            await Assert.That(await OpenCarrierCountAsync(baseConn, run)).IsEqualTo(1L)
                .Because("the crash left the settled run's carrier row leased");
            int expiredCarrierRows = await ExecuteAsync(
                baseConn,
                "UPDATE bifrost_allocation.intent SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE tenant = $1 AND scope = $2 AND outcome_kind IS NULL",
                run.Tenant,
                run.Scope);
            await Assert.That(expiredCarrierRows).IsEqualTo(1);

            await using (var host2 = await StartCarrierHostAsync(
                compiled,
                schema,
                (input, _, _) =>
                {
                    Interlocked.Increment(ref host2Executions);
                    return ValueTask.FromResult(input + 10);
                },
                connectionString: baseConn))
            {
                await host2.WaitForAsync("carrier release after the lost one", async () =>
                    await OpenCarrierCountAsync(baseConn, run) == 0 ? Guid.NewGuid() : (Guid?)null);
            }

            await using var verify = new NpgsqlConnection(baseConn);
            await verify.OpenAsync(ct);
            await using var cmd = new NpgsqlCommand(
                """
                SELECT i.outcome_kind,
                       coalesce(i.outcome_reason, (
                           SELECT o.reason FROM bifrost_allocation.outcome AS o
                           WHERE o.tenant = i.tenant AND o.work_id = i.work_id
                           ORDER BY o.revision DESC LIMIT 1)),
                       (SELECT p.active_count FROM bifrost_allocation.pool AS p WHERE p.pool = $3)
                FROM bifrost_allocation.intent AS i
                WHERE i.tenant = $1 AND i.scope = $2
                """,
                verify);
            cmd.Parameters.AddWithValue(run.Tenant);
            cmd.Parameters.AddWithValue(run.Scope);
            cmd.Parameters.AddWithValue(pool);
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            await Assert.That(await reader.ReadAsync(ct)).IsTrue();
            await Assert.That(reader.GetInt16(0)).IsEqualTo((short)AllocationOutcomeKind.Superseded);
            await Assert.That(reader.GetString(1)).IsEqualTo("RunSettled");
            await Assert.That(reader.GetInt32(2)).IsEqualTo(0).Because("the released slot returns to the pool counter");
            await Assert.That(await reader.ReadAsync(ct)).IsFalse().Because("all three steps rode one carrier row");
            await Assert.That(Volatile.Read(ref host2Executions)).IsEqualTo(0).Because("recovering a release never re-runs a step");
        }
        finally
        {
            await ExecuteAsync(sharedConn, $"DROP DATABASE IF EXISTS \"{database}\" WITH (FORCE)");
        }
    }

    /// <summary>
    /// On the kernel (#533 DR-8, DR-10), if a host settles a run outside the slot lane and crashes before its
    /// <c>release_slot_v2</c> call commits, the next host's sweeper deletes the orphaned <c>workflow_slot</c>, lowers
    /// the pool counters, and never re-runs a step.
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
        await ExecuteAsync(sharedConn, $"CREATE DATABASE \"{database}\"");
        int host2Executions = 0;

        try
        {
            WorkflowRunIdentity run;
            string pool;
            await using (var host1 = await StartCarrierHostAsync(
                compiled,
                schema,
                (input, _, _) => ValueTask.FromResult(input + 10),
                connectionString: baseConn,
                useWorkflowKernel: true))
            {
                pool = host1.PhysicalPool;
                run = host1.NewRun();
                await Assert.That(await host1.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct)).IsNotNull();
                var settled = await WaitForSettledRunAsync(host1, run, useWorkflowKernel: true, ct);
                await Assert.That(settled.TerminalOutcome).IsEqualTo(EdgeKind.Success);
                await Assert.That(settled.State.GetInt32()).IsEqualTo(35);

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
            }

            await Assert.That(await OpenKernelSlotCountAsync(baseConn, run)).IsEqualTo(1L)
                .Because("the simulated crash left an orphaned workflow_slot row for the settled run");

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
                await host2.WaitForAsync("kernel slot cleanup after lost release", async () =>
                    await OpenKernelSlotCountAsync(baseConn, run) == 0 ? Guid.NewGuid() : (Guid?)null);
            }

            await using var verify = new NpgsqlConnection(baseConn);
            await verify.OpenAsync(ct);
            await using var cmd = new NpgsqlCommand(
                """
                SELECT (SELECT active_count FROM bifrost_allocation.pool WHERE pool = $1),
                       coalesce((SELECT active_count FROM bifrost_allocation.pool_tenant_active WHERE pool = $1 AND tenant = $2), 0)
                """,
                verify);
            cmd.Parameters.AddWithValue(pool);
            cmd.Parameters.AddWithValue(run.Tenant);
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            await Assert.That(await reader.ReadAsync(ct)).IsTrue();
            await Assert.That(reader.GetInt32(0)).IsEqualTo(0).Because("the recovered slot returns to pool.active_count");
            await Assert.That(reader.GetInt32(1)).IsEqualTo(0).Because("the recovered slot returns to pool_tenant_active");
            await Assert.That(Volatile.Read(ref host2Executions)).IsEqualTo(0).Because("recovering an orphaned slot never re-runs a step");
        }
        finally
        {
            await ExecuteAsync(sharedConn, $"DROP DATABASE IF EXISTS \"{database}\" WITH (FORCE)");
        }
    }

    [Test]
    [Arguments(false)]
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
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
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
            await using var host = await StartCarrierHostAsync(CompileThreeStepWorkflow(), schema, async (input, _, token) =>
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
            }, useWorkflowKernel: useWorkflowKernel);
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
                await host.WaitForAsync(
                    "fenced kernel slot release",
                    async () => await OpenKernelSlotCountAsync(baseConn, run) == 0 ? Guid.NewGuid() : (Guid?)null);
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
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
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
                async (input, _, token) =>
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
                },
                new AllocationLimits { Pool = capacity, PerTenant = capacity },
                new WorkflowPendingLimits { Pool = runs, PerTenant = runs },
                useWorkflowKernel: useWorkflowKernel);

            using var sampling = CancellationTokenSource.CreateLinkedTokenSource(ct);
            string leasedQuery = useWorkflowKernel
                ? "SELECT (SELECT count(*) FROM bifrost_allocation.intent WHERE pool = $1 AND outcome_kind IS NULL AND lease_id IS NOT NULL) + (SELECT count(*) FROM bifrost_server.workflow_slot WHERE pool = $1)"
                : "SELECT count(*) FROM bifrost_allocation.intent WHERE pool = $1 AND outcome_kind IS NULL AND lease_id IS NOT NULL";
            var sampler = Task.Run(async () =>
            {
                await using var connection = new NpgsqlConnection(baseConn);
                await connection.OpenAsync(sampling.Token);
                await using var cmd = new NpgsqlCommand(leasedQuery, connection);
                cmd.Parameters.AddWithValue(host.PhysicalPool);
                while (!sampling.IsCancellationRequested)
                {
                    long leased = (long)(await cmd.ExecuteScalarAsync(sampling.Token))!;
                    InterlockedMax(ref maxLeased, leased);
                    await Task.Delay(2, sampling.Token);
                }
            }, sampling.Token);

            var identities = Enumerable.Range(1, runs).Select(_ => host.NewRun()).ToArray();
            var starts = await Task.WhenAll(identities.Select((run, i) =>
                host.Coordinator.StartAsync(run, Json((i + 1) * 1000 + 5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct)));
            await Assert.That(starts.All(s => s is not null)).IsTrue().Because("pending room covers every start");
            var deadline = DateTime.UtcNow.AddSeconds(60);
            int settledCount = 0;
            while (DateTime.UtcNow < deadline)
            {
                settledCount = 0;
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

                if (settledCount == runs)
                {
                    break;
                }

                await Task.Delay(100, ct);
            }

            if (useWorkflowKernel)
            {
                await using var docCheck = host.Documents.QuerySession();
                await Assert.That(await docCheck.Query<WorkflowRunDocument>().CountAsync(ct)).IsEqualTo(0)
                    .Because("kernel runs must not write Marten WorkflowRunDocument rows");
            }

            long openIntents = (long)(await host.ExecuteEffectFixtureSqlAsync(
                "SELECT count(*) FROM bifrost_allocation.intent WHERE pool = $1 AND outcome_kind IS NULL", host.PhysicalPool))!;
            long pending = (long)(await host.ExecuteEffectFixtureSqlAsync(
                "SELECT count(*) FROM bifrost_allocation.workflow_pending WHERE pool = $1", host.PhysicalPool))!;
            int activeCount = Convert.ToInt32(await host.ExecuteEffectFixtureSqlAsync(
                "SELECT coalesce((SELECT active_count FROM bifrost_allocation.pool WHERE pool = $1), -1)", host.PhysicalPool));
            await Assert.That(settledCount).IsEqualTo(runs)
                .Because($"all runs settle (open intents {openIntents}, pending {pending}, pool active_count {activeCount}, in flight {Volatile.Read(ref inFlightRuns)})");

            await sampling.CancelAsync();
            try
            {
                await sampler;
            }
            catch (OperationCanceledException)
            {
            }

            await Assert.That(Volatile.Read(ref maxInFlightRuns)).IsLessThanOrEqualTo(capacity);
            await Assert.That(Volatile.Read(ref maxInFlightRuns)).IsGreaterThanOrEqualTo(2).Because("runs must overlap for the cap to be tested");
            await Assert.That(Interlocked.Read(ref maxLeased)).IsLessThanOrEqualTo(capacity);
            await Assert.That(Interlocked.Read(ref maxLeased)).IsGreaterThan(0L).Because("the sampler must have observed leased rows");
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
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
        if (useWorkflowKernel)
        {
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

        var key = WorkflowRunDocument.Key(run);
        await fixture.WaitForAsync("settled run " + run.Scope, async () =>
        {
            await using var query = fixture.Documents.QuerySession();
            var doc = await query.LoadAsync<WorkflowRunDocument>(key, ct);
            return doc?.TerminalOutcome is not null ? (doc.LastTerminalInvocation ?? doc.Id) : null;
        });
        await using var session = fixture.Documents.QuerySession();
        return (await session.LoadAsync<WorkflowRunDocument>(key, ct))!;
    }

    private static async Task<WorkflowRunDocument?> ReadKernelRunStrictAsync(
        Fixture fixture,
        WorkflowRunIdentity run,
        CancellationToken ct)
    {
        await using (var query = fixture.Documents.QuerySession())
        {
            string scopeId = run.Scope;
            int docCount = await query.Query<WorkflowRunDocument>()
                .Where(item => item.Run.Scope == scopeId)
                .CountAsync(ct);
            await Assert.That(docCount).IsEqualTo(0)
                .Because("a kernel workflow run must not fall back to Marten WorkflowRunDocument storage");
        }

        var kernelRow = await EmbeddedWorkflowKernelStore.TryReadKernelRunAsync(
            fixture.Database,
            run.Tenant,
            run.Workflow.Name,
            run.Workflow.Version,
            run.Scope,
            ct);
        return kernelRow is null ? null : EmbeddedWorkflowKernelStore.ToRunDocumentSnapshot(kernelRow);
    }

    private static async Task<long> OpenCarrierCountAsync(string connection, WorkflowRunIdentity run)
    {
        await using var conn = new NpgsqlConnection(connection);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*) FROM bifrost_allocation.intent WHERE tenant = $1 AND scope = $2 AND outcome_kind IS NULL",
            conn);
        cmd.Parameters.AddWithValue(run.Tenant);
        cmd.Parameters.AddWithValue(run.Scope);
        return (long)(await cmd.ExecuteScalarAsync())!;
    }

    private static async Task<long> OpenKernelSlotCountAsync(string connection, WorkflowRunIdentity run)
    {
        await using var conn = new NpgsqlConnection(connection);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            "SELECT count(*) FROM bifrost_server.workflow_slot WHERE tenant = $1 AND workflow_name = $2 AND workflow_version = $3 AND scope = $4",
            conn);
        cmd.Parameters.AddWithValue(run.Tenant);
        cmd.Parameters.AddWithValue(run.Workflow.Name);
        cmd.Parameters.AddWithValue(run.Workflow.Version);
        cmd.Parameters.AddWithValue(run.Scope);
        return (long)(await cmd.ExecuteScalarAsync())!;
    }

    private static async Task<int> ExecuteAsync(string connection, string sql, params object[] parameters)
    {
        await using var conn = new NpgsqlConnection(connection);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        foreach (var parameter in parameters)
        {
            cmd.Parameters.AddWithValue(parameter);
        }

        return await cmd.ExecuteNonQueryAsync();
    }

    private static async Task DropCarrierSchemasAsync(string schema)
    {
        await ExecuteAsync(
            Environment.GetEnvironmentVariable(ConnectionVariable)!,
            $"DROP SCHEMA IF EXISTS \"{schema}doc\", \"{schema}msg\", \"{schema}queue\" CASCADE");
    }
}
