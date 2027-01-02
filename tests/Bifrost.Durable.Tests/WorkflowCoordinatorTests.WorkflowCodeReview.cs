// =============================================================================
// <copyright file="WorkflowCoordinatorTests.WorkflowCodeReview.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Text.Json;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Tests.Shared;
using Npgsql;

namespace Bifrost.Durable.Tests;

/// <summary>
/// End-to-end embedded-host tests for issue #708: page-isolated recovery on throwing workflow code
/// and the stored turns-without-progress limit for repeating non-database host faults (U-12).
/// </summary>
public sealed partial class WorkflowCoordinatorTests
{
    /// <summary>
    /// When reconstructing a claimed step's dispatch payload throws in workflow code during recovery,
    /// only the failing run moves to <c>ReviewRequired</c> with evidence; a healthy sibling run in
    /// the same claimed recovery page still dispatches and completes.
    /// </summary>
    [Test]
    public async Task RecoveryPageIsolatesThrowingStepReconstructionSoHealthySiblingCompletes()
    {
        int throwOnPoisonRequest = 0;
        var poisonEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var healthyEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirstAttempt = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var bench = await CompositionBench.StartAsync(
            this,
            bindings: (binding, args, context) =>
            {
                if (binding.Id == "kcp.id" && Volatile.Read(ref throwOnPoisonRequest) == 1 && args[0].GetInt32() == 999)
                {
                    throw new InvalidOperationException("reconstruct-boom");
                }

                return InvokeCompositionProtocolBindings(binding, args, context);
            },
            work: async (_, input, _, token) =>
            {
                if (input == 999)
                {
                    poisonEntered.TrySetResult();
                    await releaseFirstAttempt.Task.WaitAsync(token);
                    return input + 1;
                }

                if (healthyEntered.TrySetResult())
                {
                    await releaseFirstAttempt.Task.WaitAsync(token);
                }

                return input + 1;
            });

        var ct = bench.Token;
        var poison = await bench.StartAsync("leaf", 999, ct);
        var healthy = await bench.StartAsync("leaf", 7, ct);

        await Task.WhenAll(poisonEntered.Task.WaitAsync(ct), healthyEntered.Task.WaitAsync(ct));
        Volatile.Write(ref throwOnPoisonRequest, 1);

        await ExpireTenantLeasesAsync(bench.Source, bench.Tenant, ct);
        releaseFirstAttempt.SetResult();

        await bench.Kernel.SweepPoolAsync(bench.Pool, reclaimExpired: true, ct, checkTimedHorizon: true);

        await WaitForKernelRunStatusAsync(bench.Source, bench.Documents, bench.Tenant, poison.Receipt.Scope, "ReviewRequired", ct);
        int healthyResult = await bench.FinalStateAsync(healthy.Receipt.Scope, ct);
        await Assert.That(healthyResult).IsEqualTo(8);

        string? facts = await DecisionFactsAsync(
            bench,
            poison.Receipt.Scope,
            """
            SELECT (SELECT count(*) FROM bifrost_server.workflow_decision_failure f
                    WHERE f.tenant = $1 AND f.scope = $2 AND f.reason LIKE 'DecisionFailed: InvalidOperationException: reconstruct-boom')
                || ':slots=' || (SELECT count(*) FROM bifrost_server.workflow_slot s WHERE s.tenant = $1)
                || ':leases=' || (SELECT count(*) FROM bifrost_server.workflow_run wr WHERE wr.tenant = $1 AND wr.lease_id IS NOT NULL)
            """,
            ct);
        await Assert.That(facts).IsEqualTo("1:slots=0:leases=0");
    }

    /// <summary>
    /// On the embedded host, a simulated database outage during step execution never advances
    /// <c>no_progress_faults</c>, while repeated non-database host faults hit the stored limit
    /// and move the run to <c>ReviewRequired</c> with last-failure evidence.
    /// </summary>
    [Test]
    public async Task EmbeddedHostNoProgressLimitMovesFaultingStepToReviewWhileSkippingDbOutages()
    {
        int attempt = 0;
        var dbFaultSeen = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var firstHostFaultSeen = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondHostFaultSeen = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var bench = await CompositionBench.StartAsync(this);
        var ct = bench.Token;
        bench.Kernel.MaxNoProgressTurns = 2;
        bench.Kernel.BeforeStepGrantExecutionProbe = (_, _) =>
        {
            int n = Interlocked.Increment(ref attempt);
            if (n == 1)
            {
                dbFaultSeen.TrySetResult();
                throw new NpgsqlException("transient-db-outage");
            }

            if (n == 2)
            {
                firstHostFaultSeen.TrySetResult();
                throw new InvalidOperationException("host-step-fault-1");
            }

            secondHostFaultSeen.TrySetResult();
            throw new InvalidOperationException("host-step-fault-2");
        };

        var started = await bench.StartAsync("leaf", 10, ct);
        await dbFaultSeen.Task.WaitAsync(ct);
        await WaitUntilFaultRecordedAsync(bench.Source, bench.Tenant, started.Receipt.Scope, expectedFaults: 0, ct);

        await ExpireTenantLeasesAsync(bench.Source, bench.Tenant, ct);
        await bench.Kernel.SweepPoolAsync(bench.Pool, reclaimExpired: true, ct, checkTimedHorizon: true);
        await firstHostFaultSeen.Task.WaitAsync(ct);
        await WaitUntilFaultRecordedAsync(bench.Source, bench.Tenant, started.Receipt.Scope, expectedFaults: 1, ct);

        await ExpireTenantLeasesAsync(bench.Source, bench.Tenant, ct);
        await bench.Kernel.SweepPoolAsync(bench.Pool, reclaimExpired: true, ct, checkTimedHorizon: true);
        await secondHostFaultSeen.Task.WaitAsync(ct);

        await WaitForKernelRunStatusAsync(bench.Source, bench.Documents, bench.Tenant, started.Receipt.Scope, "ReviewRequired", ct);
        string? facts = await DecisionFactsAsync(
            bench,
            started.Receipt.Scope,
            """
            SELECT (SELECT count(*) FROM bifrost_server.workflow_decision_failure f
                    WHERE f.tenant = $1 AND f.scope = $2 AND f.reason LIKE 'NoProgressLimitReached (2): InvalidOperationException: host-step-fault-2')
                || ':slots=' || (SELECT count(*) FROM bifrost_server.workflow_slot s WHERE s.tenant = $1)
            """,
            ct);
        await Assert.That(facts).IsEqualTo("1:slots=0");
        Console.WriteLine($"scope={started.Receipt.Scope} review_records={facts}");
    }

    /// <summary>
    /// On the embedded host, repeated non-database host faults while serving a due sleep timer
    /// count against the stored turns-without-progress limit and move the run to <c>ReviewRequired</c>
    /// with its queue row removed.
    /// </summary>
    [Test]
    public async Task EmbeddedHostNoProgressLimitMovesFaultingDueTimerToReview()
    {
        await using var bench = await CompositionBench.StartAsync(this);
        var ct = bench.Token;
        bench.Kernel.MaxNoProgressTurns = 2;
        bench.Kernel.BeforeDueWaitItemProbe = _ => throw new InvalidOperationException("host-timer-fault");

        var started = await bench.StartAsync("df-timer", 1, ct);
        await WaitForKernelRunStatusAsync(bench.Source, bench.Documents, bench.Tenant, started.Receipt.Scope, "Waiting", ct);

        await MakeTenantTimersDueAsync(bench.Source, bench.Tenant, ct);
        await bench.Kernel.SweepPoolAsync(bench.Pool, reclaimExpired: true, ct, checkTimedHorizon: true);
        await WaitUntilFaultRecordedAsync(bench.Source, bench.Tenant, started.Receipt.Scope, expectedFaults: 1, ct);

        await MakeTenantTimersDueAsync(bench.Source, bench.Tenant, ct);
        await bench.Kernel.SweepPoolAsync(bench.Pool, reclaimExpired: true, ct, checkTimedHorizon: true);

        await WaitForKernelRunStatusAsync(bench.Source, bench.Documents, bench.Tenant, started.Receipt.Scope, "ReviewRequired", ct);
        string? facts = await DecisionFactsAsync(
            bench,
            started.Receipt.Scope,
            """
            SELECT (SELECT count(*) FROM bifrost_server.workflow_decision_failure f
                    WHERE f.tenant = $1 AND f.scope = $2 AND f.input_kind = 3 AND f.reason LIKE 'NoProgressLimitReached (2): InvalidOperationException: host-timer-fault')
                || ':queue=' || (SELECT count(*) FROM bifrost_server.workflow_queue q WHERE q.tenant = $1 AND q.scope = $2)
            """,
            ct);
        await Assert.That(facts).IsEqualTo("1:queue=0");
    }

    private static async Task ExpireTenantLeasesAsync(NpgsqlDataSource source, string tenant, CancellationToken ct)
    {
        await using var cmd = source.CreateCommand(
            "UPDATE bifrost_server.workflow_run SET lease_expires_at = clock_timestamp() - interval '1 minute' WHERE tenant = $1 AND lease_id IS NOT NULL");
        PgParamBuilder.For(cmd.Parameters).Text(tenant);
        _ = await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task MakeTenantTimersDueAsync(NpgsqlDataSource source, string tenant, CancellationToken ct)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        _ = await RunGatedFixtureWrite.MakeWaitsDueAsync(connectionScope.Connection, tenant, cancellationToken: ct);
    }

    private static async Task WaitUntilFaultRecordedAsync(
        NpgsqlDataSource source,
        string tenant,
        string scope,
        int expectedFaults,
        CancellationToken ct)
    {
        await DeterministicLatch.PollUntilAsync(
            async token =>
            {
                await using var cmd = source.CreateCommand(
                    "SELECT no_progress_faults FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2");
                PgParamBuilder.For(cmd.Parameters).Text(tenant).Text(scope);
                return await cmd.ExecuteScalarAsync(token) is int current
                    && (expectedFaults == 0 ? current == 0 : current >= expectedFaults);
            },
            TimeSpan.FromSeconds(15),
            ct);
    }
}
