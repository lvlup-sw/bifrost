// =============================================================================
// <copyright file="WorkflowKernelWaitInputTests.NoProgressLimit.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Net.Sockets;
using System.Text.Json;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Postgres;
using Bifrost.Tests.Shared;
using Npgsql;
using static Bifrost.Durable.Workflow.Kernel.WorkflowKernel;

namespace Bifrost.Durable.Tests;

/// <summary>
/// PostgreSQL and unit tests for the stored turns-without-progress fault limit (#708, U-12).
/// </summary>
public sealed partial class WorkflowKernelWaitInputTests
{
    /// <summary>
    /// Host logic and serialization faults count against the stored turns-without-progress limit,
    /// while shutdown cancellation and database/network outages never spend the budget.
    /// </summary>
    [Test]
    public async Task ClassifierCountsNonDatabaseHostFaultsAndSkipsShutdownAndDatabaseOutages()
    {
        using var activeShutdown = new CancellationTokenSource();
        using var cancelledShutdown = new CancellationTokenSource();
        cancelledShutdown.Cancel();

        await Assert.That(WorkflowHostFaultClassifier.ShouldCountAsNoProgressFault(
            new InvalidOperationException("host logic fault"), activeShutdown.Token)).IsTrue();
        await Assert.That(WorkflowHostFaultClassifier.ShouldCountAsNoProgressFault(
            new JsonException("bad envelope"), activeShutdown.Token)).IsTrue();

        await Assert.That(WorkflowHostFaultClassifier.ShouldCountAsNoProgressFault(
            new InvalidOperationException("shutting down"), cancelledShutdown.Token)).IsFalse();
        await Assert.That(WorkflowHostFaultClassifier.ShouldCountAsNoProgressFault(
            new OperationCanceledException("cancelled"), activeShutdown.Token)).IsFalse();
        await Assert.That(WorkflowHostFaultClassifier.ShouldCountAsNoProgressFault(
            new NpgsqlException("db down"), activeShutdown.Token)).IsFalse();
        await Assert.That(WorkflowHostFaultClassifier.ShouldCountAsNoProgressFault(
            new InvalidOperationException("wrapped", new NpgsqlException("db blip")), activeShutdown.Token)).IsFalse();
        await Assert.That(WorkflowHostFaultClassifier.ShouldCountAsNoProgressFault(
            new TimeoutException("query timeout"), activeShutdown.Token)).IsFalse();
        await Assert.That(WorkflowHostFaultClassifier.ShouldCountAsNoProgressFault(
            new IOException("broken pipe"), activeShutdown.Token)).IsFalse();
        await Assert.That(WorkflowHostFaultClassifier.ShouldCountAsNoProgressFault(
            new SocketException(), activeShutdown.Token)).IsFalse();
    }

    /// <summary>
    /// Consecutive non-database host faults on one run revision increment <c>no_progress_faults</c>
    /// under the active step lease fence and atomically move the run to <c>ReviewRequired</c> with
    /// decision-failure evidence while freeing its slot and pool count at the limit.
    /// </summary>
    [Test]
    public async Task StepLeaseFaultsCountPerRevisionAndMoveToReviewAtLimit()
    {
        await using var bench = await Bench.CreateAsync();
        RunIds run = await bench.StartAsync("np-step-limit");
        var kernelRun = new Run("flow", 1, run.Key.Scope, "dep", "digest", 1);

        var first = await bench.Kernel.RecordNoProgressFaultAsync(
            run.Key.Tenant,
            kernelRun,
            expectedRevision: 1,
            NoProgressClaimKind.StepLease,
            run.Claim.Work.Value,
            run.Claim.Lease.Value,
            queueKind: null,
            "InvalidOperationException: fault-1",
            "first",
            U(run.N + 1).ToString("D"),
            faultLimit: 3,
            CancellationToken.None);
        await Assert.That(first.Applied).IsTrue();
        await Assert.That(first.MovedToReview).IsFalse();
        await Assert.That(first.FaultCount).IsEqualTo(1);

        var second = await bench.Kernel.RecordNoProgressFaultAsync(
            run.Key.Tenant,
            kernelRun,
            expectedRevision: 1,
            NoProgressClaimKind.StepLease,
            run.Claim.Work.Value,
            run.Claim.Lease.Value,
            queueKind: null,
            "InvalidOperationException: fault-2",
            "first",
            U(run.N + 1).ToString("D"),
            faultLimit: 3,
            CancellationToken.None);
        await Assert.That(second.Applied).IsTrue();
        await Assert.That(second.MovedToReview).IsFalse();
        await Assert.That(second.FaultCount).IsEqualTo(2);

        string midState = await bench.TextAsync(
            "SELECT status || ':' || no_progress_faults || ':' || no_progress_revision || ':' || last_no_progress_error FROM bifrost_server.workflow_run WHERE scope = $1",
            run.Key.Scope);
        await Assert.That(midState).IsEqualTo("Running:2:1:InvalidOperationException: fault-2");

        var third = await bench.Kernel.RecordNoProgressFaultAsync(
            run.Key.Tenant,
            kernelRun,
            expectedRevision: 1,
            NoProgressClaimKind.StepLease,
            run.Claim.Work.Value,
            run.Claim.Lease.Value,
            queueKind: null,
            "InvalidOperationException: fault-3",
            "first",
            U(run.N + 1).ToString("D"),
            faultLimit: 3,
            CancellationToken.None);
        await Assert.That(third.Applied).IsTrue();
        await Assert.That(third.MovedToReview).IsTrue();
        await Assert.That(third.FaultCount).IsEqualTo(3);

        string finalFacts = await bench.TextAsync(
            """
            SELECT wr.status || ':' || wr.revision || ':' || (wr.lease_id IS NULL)::text
                || ':slots=' || (SELECT count(*) FROM bifrost_server.workflow_slot s WHERE s.scope = $1)
                || ':active=' || (SELECT active_count FROM bifrost_allocation.pool WHERE pool = 'p1')
                || ':evidence=' || (SELECT f.input_kind || '|' || f.node_key || '|' || (f.reason LIKE 'NoProgressLimitReached (3): InvalidOperationException: fault-3')::text
                                    FROM bifrost_server.workflow_decision_failure f WHERE f.scope = $1)
            FROM bifrost_server.workflow_run wr WHERE wr.scope = $1
            """,
            run.Key.Scope);
        await Assert.That(finalFacts).IsEqualTo("ReviewRequired:2:true:slots=0:active=0:evidence=0|first|true");
    }

    /// <summary>
    /// A lost lease, wrong work id, or stale revision never increments <c>no_progress_faults</c>
    /// and never moves the run to <c>ReviewRequired</c>.
    /// </summary>
    [Test]
    public async Task LostLeaseOrStaleRevisionNeverAdvancesNoProgressCounter()
    {
        await using var bench = await Bench.CreateAsync();
        RunIds run = await bench.StartAsync("np-stale-fence");
        var kernelRun = new Run("flow", 1, run.Key.Scope, "dep", "digest", 1);

        var wrongLease = await bench.Kernel.RecordNoProgressFaultAsync(
            run.Key.Tenant,
            kernelRun,
            expectedRevision: 1,
            NoProgressClaimKind.StepLease,
            run.Claim.Work.Value,
            Guid.NewGuid(),
            queueKind: null,
            "InvalidOperationException: stale-lease",
            "first",
            "inv",
            faultLimit: 1,
            CancellationToken.None);
        var staleRevision = await bench.Kernel.RecordNoProgressFaultAsync(
            run.Key.Tenant,
            kernelRun,
            expectedRevision: 0,
            NoProgressClaimKind.StepLease,
            run.Claim.Work.Value,
            run.Claim.Lease.Value,
            queueKind: null,
            "InvalidOperationException: stale-rev",
            "first",
            "inv",
            faultLimit: 1,
            CancellationToken.None);

        await Assert.That(wrongLease.Applied).IsFalse();
        await Assert.That(staleRevision.Applied).IsFalse();

        await ExpireRunLeaseAsync(bench.ConnectionString, run.Key.Tenant, run.Key.Scope);
        var expiredLease = await bench.Kernel.RecordNoProgressFaultAsync(
            run.Key.Tenant,
            kernelRun,
            expectedRevision: 1,
            NoProgressClaimKind.StepLease,
            run.Claim.Work.Value,
            run.Claim.Lease.Value,
            queueKind: null,
            "InvalidOperationException: expired-lease",
            "first",
            "inv",
            faultLimit: 1,
            CancellationToken.None);

        await Assert.That(expiredLease.Applied).IsFalse();
        string state = await bench.TextAsync(
            "SELECT status || ':' || no_progress_faults FROM bifrost_server.workflow_run WHERE scope = $1",
            run.Key.Scope);
        await Assert.That(state).IsEqualTo("Running:0");
    }

    /// <summary>
    /// A counted carrier run that reaches the turns-without-progress fault limit settles its intent
    /// and lowers both <c>pool.active_count</c> and <c>pool_tenant_active</c>, while an expired carrier
    /// lease cannot spend the no-progress budget.
    /// </summary>
    [Test]
    public async Task CountedCarrierFaultLimitReleasesPoolCountAndRejectsExpiredLease()
    {
        await using var bench = await Bench.CreateAsync();
        RunIds run = await bench.StartAsync("np-carrier-limit");
        var kernelRun = new Run("flow", 1, run.Key.Scope, "dep", "digest", 1);
        Guid carrierInvocationId = Guid.NewGuid();
        Guid carrierWorkId = Guid.NewGuid();
        Guid carrierLeaseId = Guid.NewGuid();
        await SeedCountedCarrierAsync(
            bench.ConnectionString,
            run.Key.Tenant,
            run.Key.Scope,
            run.Claim.Work.Value,
            carrierInvocationId,
            carrierWorkId,
            carrierLeaseId);

        string beforeCounts = await bench.TextAsync(
            """
            SELECT p.active_count || ':' || COALESCE((SELECT ta.active_count FROM bifrost_allocation.pool_tenant_active ta WHERE ta.pool = 'p1' AND ta.tenant = $1), 0)
            FROM bifrost_allocation.pool p WHERE p.pool = 'p1'
            """,
            run.Key.Tenant);
        await Assert.That(beforeCounts).IsEqualTo("1:1");

        var expiredCarrier = await bench.Kernel.RecordNoProgressFaultAsync(
            run.Key.Tenant,
            kernelRun,
            expectedRevision: 1,
            NoProgressClaimKind.CarrierLease,
            carrierWorkId,
            carrierLeaseId,
            queueKind: null,
            "InvalidOperationException: expired-carrier",
            "first",
            carrierInvocationId.ToString("D"),
            faultLimit: 1,
            CancellationToken.None);
        await Assert.That(expiredCarrier.Applied).IsFalse();

        await ExtendCarrierLeaseAsync(bench.ConnectionString, run.Key.Tenant, carrierWorkId);
        var settled = await bench.Kernel.RecordNoProgressFaultAsync(
            run.Key.Tenant,
            kernelRun,
            expectedRevision: 1,
            NoProgressClaimKind.CarrierLease,
            carrierWorkId,
            carrierLeaseId,
            queueKind: null,
            "InvalidOperationException: carrier-fault",
            "first",
            carrierInvocationId.ToString("D"),
            faultLimit: 1,
            CancellationToken.None);
        await Assert.That(settled.Applied).IsTrue();
        await Assert.That(settled.MovedToReview).IsTrue();

        string afterFacts = await bench.TextAsync(
            """
            SELECT wr.status || ':outcome=' || (SELECT i.outcome_kind FROM bifrost_allocation.intent i WHERE i.tenant = wr.tenant AND i.work_id = $2)
                || ':pool=' || (SELECT active_count FROM bifrost_allocation.pool WHERE pool = 'p1')
                || ':tenant=' || COALESCE((SELECT active_count FROM bifrost_allocation.pool_tenant_active WHERE pool = 'p1' AND tenant = wr.tenant), 0)
            FROM bifrost_server.workflow_run wr WHERE wr.scope = $1
            """,
            run.Key.Scope,
            carrierWorkId);
        await Assert.That(afterFacts).IsEqualTo("ReviewRequired:outcome=1:pool=0:tenant=0");
    }

    /// <summary>
    /// Due timers (queue kind 2) and parent wakes (queue kind 6) are fenced against their
    /// <c>workflow_queue</c> row, move to <c>ReviewRequired</c> at the limit, delete the queue row,
    /// and record matching <c>workflow_decision_failure</c> evidence.
    /// </summary>
    [Test]
    [Arguments((short)2, (short)1, (short)3)]
    [Arguments((short)6, (short)2, (short)6)]
    public async Task DueTimerAndParentWakeFaultsMoveToReviewAndClearQueueAtLimit(
        short queueKind,
        short claimKindCode,
        short expectedInputKind)
    {
        var claimKind = (NoProgressClaimKind)claimKindCode;
        await using var bench = await Bench.CreateAsync();
        string scope = "np-queue-" + queueKind;
        RunIds run = await bench.StartAsync(scope);
        _ = await bench.TextAsync("SELECT kt.park($1, $2, 2::smallint, 'wait-node')", scope, run.N);
        if (queueKind != 2)
        {
            await SetQueueKindAsync(bench.ConnectionString, run.Key.Tenant, scope, queueKind);
        }

        var kernelRun = new Run("flow", 1, scope, "dep", "digest", 1);

        var first = await bench.Kernel.RecordNoProgressFaultAsync(
            run.Key.Tenant,
            kernelRun,
            expectedRevision: 2,
            claimKind,
            workId: null,
            leaseId: null,
            queueKind: queueKind,
            "InvalidOperationException: wait-fault-1",
            "wait-node",
            "cursor-1",
            faultLimit: 2,
            CancellationToken.None);
        var second = await bench.Kernel.RecordNoProgressFaultAsync(
            run.Key.Tenant,
            kernelRun,
            expectedRevision: 2,
            claimKind,
            workId: null,
            leaseId: null,
            queueKind: queueKind,
            "InvalidOperationException: wait-fault-2",
            "wait-node",
            "cursor-1",
            faultLimit: 2,
            CancellationToken.None);

        await Assert.That(first.Applied).IsTrue();
        await Assert.That(first.MovedToReview).IsFalse();
        await Assert.That(second.Applied).IsTrue();
        await Assert.That(second.MovedToReview).IsTrue();

        string facts = await bench.TextAsync(
            """
            SELECT wr.status || ':queue=' || (SELECT count(*) FROM bifrost_server.workflow_queue q WHERE q.scope = $1)
                || ':kind=' || (SELECT f.input_kind FROM bifrost_server.workflow_decision_failure f WHERE f.scope = $1)
                || ':reason=' || (SELECT (f.reason LIKE 'NoProgressLimitReached (2): InvalidOperationException: wait-fault-2')::text
                                  FROM bifrost_server.workflow_decision_failure f WHERE f.scope = $1)
            FROM bifrost_server.workflow_run wr WHERE wr.scope = $1
            """,
            scope);
        await Assert.That(facts).IsEqualTo($"ReviewRequired:queue=0:kind={expectedInputKind}:reason=true");
    }

    private static async Task ExpireRunLeaseAsync(string connectionString, string tenant, string scope)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        await using var cmd = new NpgsqlCommand(
            "UPDATE bifrost_server.workflow_run SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE tenant = $1 AND scope = $2",
            connectionScope.Connection);
        PgParamBuilder.For(cmd.Parameters).Text(tenant).Text(scope);
        _ = await cmd.ExecuteNonQueryAsync();
    }

    private static async Task SeedCountedCarrierAsync(
        string connectionString,
        string tenant,
        string scope,
        Guid directWorkId,
        Guid invocationId,
        Guid carrierWorkId,
        Guid carrierLeaseId)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        await using var tx = await connectionScope.Connection.BeginTransactionAsync();
        await using (var deleteSlot = new NpgsqlCommand("DELETE FROM bifrost_server.workflow_slot WHERE tenant = $1 AND work_id = $2", connectionScope.Connection, tx))
        {
            PgParamBuilder.For(deleteSlot.Parameters).Text(tenant).Uuid(directWorkId);
            _ = await deleteSlot.ExecuteNonQueryAsync();
        }

        await using (var lower = new NpgsqlCommand("SELECT bifrost_server.lower_pool_counts_v1(ARRAY['p1'], ARRAY[$1])", connectionScope.Connection, tx))
        {
            PgParamBuilder.For(lower.Parameters).Text(tenant);
            _ = await lower.ExecuteNonQueryAsync();
        }

        await using (var clearLease = new NpgsqlCommand("UPDATE bifrost_server.workflow_run SET active_work_id = NULL, lease_id = NULL, lease_expires_at = NULL WHERE tenant = $1 AND scope = $2", connectionScope.Connection, tx))
        {
            PgParamBuilder.For(clearLease.Parameters).Text(tenant).Text(scope);
            _ = await clearLease.ExecuteNonQueryAsync();
        }

        await using (var ensureGen = new NpgsqlCommand("INSERT INTO bifrost_allocation.generation (tenant, scope, generation) VALUES ($1, $2, 1) ON CONFLICT DO NOTHING", connectionScope.Connection, tx))
        {
            PgParamBuilder.For(ensureGen.Parameters).Text(tenant).Text(scope);
            _ = await ensureGen.ExecuteNonQueryAsync();
        }

        await using (var insertCarrier = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.intent
                (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline,
                 work_id, admitted_at, lease_id, lease_expires_at, ever_leased, fast_claim, fast_lease_id)
            VALUES
                ($1, $2, $3, 1, 'p1', 'carrier-op', sha256('c'::bytea), '{}', clock_timestamp() + interval '5 minutes',
                 $4, clock_timestamp(), $5, clock_timestamp() - interval '1 second', true, true, $5)
            """,
            connectionScope.Connection,
            tx))
        {
            PgParamBuilder.For(insertCarrier.Parameters)
                .Text(tenant)
                .Uuid(invocationId)
                .Text(scope)
                .Uuid(carrierWorkId)
                .Uuid(carrierLeaseId);
            _ = await insertCarrier.ExecuteNonQueryAsync();
        }

        await FencedCommit.CommitOnceAsync(tx);
    }

    private static async Task ExtendCarrierLeaseAsync(string connectionString, string tenant, Guid carrierWorkId)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        await using var cmd = new NpgsqlCommand(
            "UPDATE bifrost_allocation.intent SET lease_expires_at = clock_timestamp() + interval '5 minutes' WHERE tenant = $1 AND work_id = $2",
            connectionScope.Connection);
        PgParamBuilder.For(cmd.Parameters).Text(tenant).Uuid(carrierWorkId);
        _ = await cmd.ExecuteNonQueryAsync();
    }

    private static async Task SetQueueKindAsync(string connectionString, string tenant, string scope, short queueKind)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        _ = await RunGatedFixtureWrite.RunAsync(
            connectionScope.Connection,
            tenant,
            scope,
            [
                new(
                    RunGatedTable.Queue,
                    $"""
                    UPDATE bifrost_server.workflow_queue AS q SET queue_kind = @kind
                    FROM {RunGatedFixtureWrite.Held}
                    WHERE (q.tenant, q.workflow_name, q.workflow_version, q.scope) = (@tenant, held.workflow_name, held.workflow_version, held.scope)
                    """,
                    bind => bind.SmallInt("kind", queueKind)),
            ]);
    }
}
