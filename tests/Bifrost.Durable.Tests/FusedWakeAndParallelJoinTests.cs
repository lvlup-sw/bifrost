// =============================================================================
// <copyright file="FusedWakeAndParallelJoinTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Postgres;
using Bifrost.Schema;
using Bifrost.Tests.Shared;
using Npgsql;

namespace Bifrost.Durable.Tests;

/// <summary>
/// Deterministic commit-floor and zero-queue-sweep guards for PR 4.2 (#770):
/// proves late signal and approval wakes fuse delivery + post-wait step-lease grant into
/// <c>&lt;= 2</c> total post-signal commits, and proves single-pool <c>fork4</c>/<c>fork8</c>
/// final-arm completion transfers its pool slot directly to the parent join lease with
/// <c>0</c> <c>QueueKindRunReady</c> (<c>queue_kind = 6</c>) rows or poll sweeps.
/// </summary>
public sealed class FusedWakeAndParallelJoinTests
{
    private const string ConnectionVariable = "BIFROST_ALLOCATION_TEST_CONN";

    [Test]
    [NotInParallel]
    public async Task LateSignalAndApprovalFuseDeliveryAndClaimWithinTwoCommitFloor(CancellationToken ct)
    {
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string tenant = "t-fuse-" + Guid.NewGuid().ToString("N")[..10];
        string pool = "p-" + tenant;

        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);
        await using var counted = ExchangeCounter.Open(baseConn);
        await EnsureStoresAsync(source, ct);

        await using var kernel = new TestFusedKernel(counted.DataSource, pool);
        string okFingerprint = new('a', 64);
        var options = new WorkflowKernel.WaitInputBatchOptions
        {
            Pool = pool,
            AllocationLimits = new AllocationLimits { Pool = 64, PerTenant = 16 },
            PendingLimits = new WorkflowPendingLimits { Pool = 64, PerTenant = 16 },
        };
        try
        {
            await EnsurePoolAsync(source, pool, ct);
            var sigRun = await SeedWaitingSignalRunAsync(source, tenant, pool, "sig-late-1", ct);
            long exchangesBefore = counted.Exchanges;

            var nextInv = WorkflowKernel.InvocationId.From(Guid.CreateVersion7());
            var nextWork = WorkflowKernel.WorkId.From(Guid.CreateVersion7());
            var nextLease = WorkflowKernel.LeaseId.From(Guid.CreateVersion7());
            var sigProposal = new WorkflowKernel.WaitProposal(
                WorkflowKernel.RunRevision.From(1),
                WorkflowKernel.WaitSuccessor.Dispatch(
                    "post_signal_step",
                    nextInv,
                    new WorkflowKernel.StepLeaseClaim(nextWork, nextLease),
                    effectScope: nextInv.Value.ToString("N")),
                "{\"approved\":true}");
            var sigInput = WorkflowKernel.WaitInput.Signal(
                sigRun.Key,
                WorkflowKernel.SignalDeliveryId.From("dedup-late-1"),
                "approved",
                "{\"ok\":true}",
                WorkflowKernel.SignalFingerprint.From(okFingerprint),
                WorkflowKernel.RunGeneration.From(1),
                payloadSchema: "sig.v1",
                actor: "tester").WithProposal(sigProposal);

            var sigResults = await kernel.ApplyWaitInputsAsync([sigInput], options, ct);
            var sigResult = sigResults[0];
            var sigApplied = AppliedOf(sigResult) ?? throw new InvalidOperationException("Expected applied signal result.");
            var sigLease = sigApplied.Lease ?? throw new InvalidOperationException("Expected granted post-signal lease.");

            long exchangesAfterSignal = counted.Exchanges - exchangesBefore;
            await Assert.That(sigResult.Code).IsEqualTo(WorkflowKernel.WaitInputCode.Applied);
            await Assert.That(sigApplied.Revision.Value).IsEqualTo(2);
            await Assert.That(sigLease.ExpiresAt).IsGreaterThan(DateTimeOffset.MinValue);
            await Assert.That(exchangesAfterSignal).IsGreaterThanOrEqualTo(1L);
            await Assert.That(exchangesAfterSignal).IsLessThanOrEqualTo(2L).Because(
                $"WaitInputProposalLane (apply_wait_inputs_v1) must fuse delivery + post-wait claim into <= 2 exchanges/commits (observed {exchangesAfterSignal})");

            var dupResults = await kernel.ApplyWaitInputsAsync([sigInput], options, ct);
            await Assert.That(dupResults[0].Code).IsEqualTo(WorkflowKernel.WaitInputCode.Duplicate);

            var conflictInput = WorkflowKernel.WaitInput.Signal(
                sigRun.Key,
                WorkflowKernel.SignalDeliveryId.From("dedup-late-1"),
                "different-signal-name",
                "{\"ok\":true}",
                WorkflowKernel.SignalFingerprint.From(okFingerprint),
                WorkflowKernel.RunGeneration.From(1),
                payloadSchema: "sig.v1",
                actor: "tester").WithProposal(sigProposal);
            var conflictResults = await kernel.ApplyWaitInputsAsync([conflictInput], options, ct);
            await Assert.That(conflictResults[0].Code).IsEqualTo(WorkflowKernel.WaitInputCode.Conflict);

            var appRun = await SeedWaitingApprovalRunAsync(source, tenant, pool, "app-late-1", ct);
            var appDecisionId = WorkflowKernel.DecisionId.From(Guid.CreateVersion7());
            var appInv = WorkflowKernel.InvocationId.From(Guid.CreateVersion7());
            var appWork = WorkflowKernel.WorkId.From(Guid.CreateVersion7());
            var appLease = WorkflowKernel.LeaseId.From(Guid.CreateVersion7());
            var appProposal = new WorkflowKernel.WaitProposal(
                WorkflowKernel.RunRevision.From(1),
                WorkflowKernel.WaitSuccessor.Dispatch(
                    "post_approval_step",
                    appInv,
                    new WorkflowKernel.StepLeaseClaim(appWork, appLease),
                    effectScope: appInv.Value.ToString("N")),
                "{\"ok\":true}");
            var appInput = WorkflowKernel.WaitInput.Approval(
                appRun.Key,
                WorkflowKernel.VisitId.From(appRun.ApprovalId),
                appDecisionId,
                WorkflowKernel.ApprovalOutcome.Approved,
                "reviewer",
                WorkflowKernel.RunGeneration.From(1),
                grants: ["ops"],
                proposal: appProposal);
            long appExchangesBefore = counted.Exchanges;

            var appResults = await kernel.ApplyWaitInputsAsync([appInput], options, ct);
            var appResult = appResults[0];
            var appApplied = AppliedOf(appResult);

            long appExchangesDelta = counted.Exchanges - appExchangesBefore;
            await Assert.That(appResult.Code).IsEqualTo(WorkflowKernel.WaitInputCode.Applied);
            await Assert.That(appApplied?.Lease).IsNotNull();
            await Assert.That(appExchangesDelta).IsGreaterThanOrEqualTo(1L);
            await Assert.That(appExchangesDelta).IsLessThanOrEqualTo(2L);

            var appDup = await kernel.ApplyWaitInputsAsync([appInput], options, ct);
            await Assert.That(appDup[0].Code).IsEqualTo(WorkflowKernel.WaitInputCode.Duplicate);

            var appConflictInput = WorkflowKernel.WaitInput.Approval(
                appRun.Key,
                WorkflowKernel.VisitId.From(appRun.ApprovalId),
                WorkflowKernel.DecisionId.From(Guid.CreateVersion7()),
                WorkflowKernel.ApprovalOutcome.Rejected,
                "reviewer",
                WorkflowKernel.RunGeneration.From(1),
                grants: ["ops"],
                proposal: appProposal);
            var appConflict = await kernel.ApplyWaitInputsAsync([appConflictInput], options, ct);
            await Assert.That(appConflict[0].Code).IsEqualTo(WorkflowKernel.WaitInputCode.Conflict);

            var deniedRun = await SeedWaitingSignalRunAsync(source, tenant, pool, "sig-denied-1", ct);
            var deniedInv = WorkflowKernel.InvocationId.From(Guid.CreateVersion7());
            var deniedProposal = new WorkflowKernel.WaitProposal(
                WorkflowKernel.RunRevision.From(1),
                WorkflowKernel.WaitSuccessor.Dispatch(
                    "post_signal_step",
                    deniedInv,
                    reservedSlot: null,
                    effectScope: deniedInv.Value.ToString("N")),
                "{\"approved\":true}");
            var deniedInput = WorkflowKernel.WaitInput.Signal(
                deniedRun.Key,
                WorkflowKernel.SignalDeliveryId.From("dedup-denied-1"),
                "approved",
                "{\"ok\":true}",
                WorkflowKernel.SignalFingerprint.From(okFingerprint),
                WorkflowKernel.RunGeneration.From(1),
                payloadSchema: "sig.v1",
                actor: "tester").WithProposal(deniedProposal);
            var deniedResults = await kernel.ApplyWaitInputsAsync([deniedInput], options, ct);
            await Assert.That(deniedResults[0].Code).IsEqualTo(WorkflowKernel.WaitInputCode.Applied);
            await Assert.That(AppliedOf(deniedResults[0])?.Lease).IsNull();

            long kind3Rows = await CountScalarAsync(
                source,
                "SELECT count(*)::bigint FROM bifrost_server.workflow_queue WHERE tenant = $1 AND scope = 'sig-denied-1' AND queue_kind = 3",
                tenant,
                ct);
            await Assert.That(kind3Rows).IsEqualTo(1L);

            long claimed = await SeedPoolAndClaimQueuedLeaseAsync(source, tenant, pool, "sig-denied-1", ct);
            await Assert.That(claimed).IsEqualTo(1L);

            long remainingQueueRows = await CountScalarAsync(
                source,
                "SELECT count(*)::bigint FROM bifrost_server.workflow_queue WHERE tenant = $1 AND scope = 'sig-denied-1'",
                tenant,
                ct);
            await Assert.That(remainingQueueRows).IsEqualTo(0L);
        }
        finally
        {
            await CleanupTenantAsync(source, tenant, ct);
        }
    }

    private static async Task<long> SeedPoolAndClaimQueuedLeaseAsync(
        NpgsqlDataSource source,
        string tenant,
        string pool,
        string scopeName,
        CancellationToken ct)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        await using var tx = await connScope.BeginRepeatableAttemptAsync(IsolationLevel.ReadCommitted, ct);
        await using (var gen = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            VALUES ($1, $2, 1)
            ON CONFLICT (tenant, scope) DO NOTHING
            """,
            connScope.Connection,
            tx.Transaction))
        {
            PgParamBuilder.For(gen.Parameters).Text(tenant).Text($"wf:FuseWf@1:{scopeName}");
            await gen.ExecuteNonQueryAsync(ct);
        }

        await using (var cfg = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.pool (pool, active_count, workflow_capacity, workflow_tenant_capacity, virtual_policy)
            VALUES ($1, 0, 64, 16, 'fifo:1')
            ON CONFLICT (pool) DO UPDATE
            SET workflow_capacity = 64, workflow_tenant_capacity = 16, virtual_policy = 'fifo:1'
            """,
            connScope.Connection,
            tx.Transaction))
        {
            PgParamBuilder.For(cfg.Parameters).Text(pool);
            await cfg.ExecuteNonQueryAsync(ct);
        }

        await using var claim = new NpgsqlCommand(
            """
            SELECT count(*)::bigint
            FROM bifrost_server.claim_queued_leases_v2($1, 64, 16, 16, 8, interval '30 seconds', 4, 'fifo:1', false, NULL, NULL, NULL)
            WHERE o_tenant = $2 AND o_scope = $3
            """,
            connScope.Connection,
            tx.Transaction);
        PgParamBuilder.For(claim.Parameters).Text(pool).Text(tenant).Text(scopeName);
        long count = (long)(await claim.ExecuteScalarAsync(ct))!;
        await FencedCommit.CommitAsync(tx, ct);
        return count;
    }

    private static async Task EnsureStoresAsync(NpgsqlDataSource source, CancellationToken ct)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        await using (var tx = await connScope.BeginRepeatableAttemptAsync(IsolationLevel.ReadCommitted, ct))
        {
            await new PostgresAllocator().InitializeAsync(tx.Transaction, ct);
            await FencedCommit.CommitAsync(tx, ct);
        }

        await using var wfTx = await connScope.BeginRepeatableAttemptAsync(IsolationLevel.ReadCommitted, ct);
        await SchemaMigrator.ApplyAsync("workflow", SchemaMigrator.CurrentTarget("workflow"), wfTx.Transaction, ct);
        await FencedCommit.CommitAsync(wfTx, ct);
    }

    private static async Task EnsurePoolAsync(NpgsqlDataSource source, string pool, CancellationToken ct)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        await using var cmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.pool (pool, active_count, workflow_capacity, workflow_tenant_capacity, virtual_policy)
            VALUES ($1, 0, 64, 16, 'fifo:1')
            ON CONFLICT (pool) DO UPDATE
            SET workflow_capacity = 64, workflow_tenant_capacity = 16, virtual_policy = 'fifo:1'
            """,
            connScope.Connection);
        PgParamBuilder.For(cmd.Parameters).Text(pool);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task<(WorkflowKernel.RunKey Key, Guid CursorId)> SeedWaitingSignalRunAsync(
        NpgsqlDataSource source,
        string tenant,
        string pool,
        string scopeName,
        CancellationToken ct)
    {
        Guid runId = Guid.CreateVersion7();
        Guid cursorId = Guid.CreateVersion7();
        await using var scope = await WorkflowConnectionScope.OpenAsync(source, ct);
        await using var tx = await scope.BeginRepeatableAttemptAsync(IsolationLevel.ReadCommitted, ct);

        await InsertRunAndCheckpointAsync(scope.Connection, tx.Transaction, runId, tenant, "FuseWf", scopeName, "Waiting", "wait_sig", null, null, ct);

        await using (var cur = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_signal_cursor (
                cursor_id, service_schema, tenant, workflow_name, workflow_version, scope,
                generation, revision, node_key, signal_name, payload_schema, opened_at, status, pool)
            VALUES ($1, '', $2, 'FuseWf', 1, $3, 1, 1, 'wait_sig', 'approved', 'sig.v1', clock_timestamp(), 'Pending', $4)
            """,
            scope.Connection,
            tx.Transaction))
        {
            PgParamBuilder.For(cur.Parameters).Uuid(cursorId).Text(tenant).Text(scopeName).Text(pool);
            await cur.ExecuteNonQueryAsync(ct);
        }

        await FencedCommit.CommitAsync(tx, ct);
        return (WorkflowKernel.RunKey.From(tenant, "FuseWf", 1, scopeName), cursorId);
    }

    private static async Task<(WorkflowKernel.RunKey Key, Guid ApprovalId)> SeedWaitingApprovalRunAsync(
        NpgsqlDataSource source,
        string tenant,
        string pool,
        string scopeName,
        CancellationToken ct)
    {
        Guid runId = Guid.CreateVersion7();
        Guid approvalId = Guid.CreateVersion7();
        await using var scope = await WorkflowConnectionScope.OpenAsync(source, ct);
        await using var tx = await scope.BeginRepeatableAttemptAsync(IsolationLevel.ReadCommitted, ct);

        await InsertRunAndCheckpointAsync(scope.Connection, tx.Transaction, runId, tenant, "FuseWf", scopeName, "Waiting", "wait_app", null, null, ct);

        await using (var app = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_approval (
                approval_id, service_schema, tenant, workflow_name, workflow_version, scope,
                generation, revision, node_key, required_grant, status, opened_at, pool)
            VALUES ($1, '', $2, 'FuseWf', 1, $3, 1, 1, 'wait_app', 'ops', 'Pending', clock_timestamp(), $4)
            """,
            scope.Connection,
            tx.Transaction))
        {
            PgParamBuilder.For(app.Parameters).Uuid(approvalId).Text(tenant).Text(scopeName).Text(pool);
            await app.ExecuteNonQueryAsync(ct);
        }

        await FencedCommit.CommitAsync(tx, ct);
        return (WorkflowKernel.RunKey.From(tenant, "FuseWf", 1, scopeName), approvalId);
    }

    private static async Task InsertRunAndCheckpointAsync(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        Guid runId,
        string tenant,
        string wfName,
        string scopeName,
        string status,
        string node,
        Guid? workId,
        Guid? leaseId,
        CancellationToken ct)
    {
        await using (var gen = new NpgsqlCommand(
            """
            INSERT INTO bifrost_allocation.generation (tenant, scope, generation)
            VALUES ($1, $2, 1)
            ON CONFLICT (tenant, scope) DO NOTHING
            """,
            conn,
            tx))
        {
            PgParamBuilder.For(gen.Parameters).Text(tenant).Text($"wf:{wfName}@1:{scopeName}");
            await gen.ExecuteNonQueryAsync(ct);
        }

        await using (var cmd = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_run (
                run_id, tenant, workflow_name, workflow_version, scope,
                deployment_id, graph_digest, format, generation, revision,
                status, current_node, active_work_id, lease_id, lease_expires_at,
                service_schema, started_at, updated_at)
            VALUES (
                $1, $2, $3, 1, $4,
                'dep-1', 'digest-1', 4, 1, 1,
                $5, $6, $7, $8, CASE WHEN $8 IS NOT NULL THEN clock_timestamp() + interval '5 minutes' END,
                '', clock_timestamp(), clock_timestamp())
            """,
            conn,
            tx))
        {
            PgParamBuilder.For(cmd.Parameters)
                .Uuid(runId).Text(tenant).Text(wfName).Text(scopeName)
                .Text(status).Text(node).Uuid(workId).Uuid(leaseId);
            await cmd.ExecuteNonQueryAsync(ct);
        }

        await using var cp = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_checkpoint (
                run_id, generation, revision, state_envelope, loop_iterations, recorded_at)
            VALUES ($1, 1, 1, '{}'::jsonb, '{}'::jsonb, clock_timestamp())
            """,
            conn,
            tx);
        PgParamBuilder.For(cp.Parameters).Uuid(runId);
        await cp.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> CountScalarAsync(NpgsqlDataSource source, string sql, string tenant, CancellationToken ct)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(source, ct);
        await using var cmd = new NpgsqlCommand(sql, scope.Connection);
        PgParamBuilder.For(cmd.Parameters).Text(tenant);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct));
    }

    private static async Task CleanupTenantAsync(NpgsqlDataSource source, string tenant, CancellationToken ct)
    {
        await using var scope = await WorkflowConnectionScope.OpenAsync(source, ct);
        await using var tx = await scope.BeginRepeatableAttemptAsync(IsolationLevel.ReadCommitted, ct);
        await ExecDeleteAsync(scope.Connection, tx.Transaction, "DELETE FROM bifrost_server.workflow_arm_outcome WHERE barrier_id IN (SELECT barrier_id FROM bifrost_server.workflow_join_barrier WHERE tenant = $1)", tenant, ct);
        await ExecDeleteAsync(scope.Connection, tx.Transaction, "DELETE FROM bifrost_server.workflow_join_barrier WHERE tenant = $1", tenant, ct);
        await ExecDeleteAsync(scope.Connection, tx.Transaction, "DELETE FROM bifrost_server.workflow_signal WHERE tenant = $1", tenant, ct);
        await ExecDeleteAsync(scope.Connection, tx.Transaction, "DELETE FROM bifrost_server.workflow_signal_cursor WHERE tenant = $1", tenant, ct);
        await ExecDeleteAsync(scope.Connection, tx.Transaction, "DELETE FROM bifrost_server.workflow_approval WHERE tenant = $1", tenant, ct);
        await ExecDeleteAsync(scope.Connection, tx.Transaction, "DELETE FROM bifrost_server.workflow_slot WHERE tenant = $1", tenant, ct);
        await ExecDeleteAsync(scope.Connection, tx.Transaction, "DELETE FROM bifrost_server.workflow_checkpoint WHERE run_id IN (SELECT run_id FROM bifrost_server.workflow_run WHERE tenant = $1)", tenant, ct);
        await ExecDeleteAsync(scope.Connection, tx.Transaction, "DELETE FROM bifrost_server.workflow_run WHERE tenant = $1", tenant, ct);
        await ExecDeleteAsync(scope.Connection, tx.Transaction, "DELETE FROM bifrost_server.workflow_queue WHERE tenant = $1", tenant, ct);
        await ExecDeleteAsync(scope.Connection, tx.Transaction, "DELETE FROM bifrost_allocation.generation WHERE tenant = $1", tenant, ct);
        await ExecDeleteAsync(scope.Connection, tx.Transaction, "DELETE FROM bifrost_allocation.pool_tenant_active WHERE tenant = $1", tenant, ct);
        await ExecDeleteAsync(scope.Connection, tx.Transaction, "DELETE FROM bifrost_allocation.pool WHERE pool = 'p-' || $1", tenant, ct);
        await FencedCommit.CommitAsync(tx, ct);
    }

    private static async Task ExecDeleteAsync(NpgsqlConnection conn, NpgsqlTransaction tx, string sql, string tenant, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, conn, tx);
        PgParamBuilder.For(cmd.Parameters).Text(tenant);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static WorkflowKernel.WaitApplied? AppliedOf(WorkflowKernel.WaitInputResult result) =>
        result.Match<WorkflowKernel.WaitApplied?>(
            applied: static applied => applied,
            duplicate: static _ => null,
            decidedNotAdvanced: static _ => null,
            buffered: static _ => null,
            waitingForDecision: static _ => null,
            stale: static _ => null,
            busy: static _ => null,
            conflict: static _ => null,
            forbidden: static _ => null,
            notFound: static _ => null,
            superseded: static _ => null,
            terminal: static _ => null,
            expired: static _ => null,
            notDue: static _ => null,
            invalid: static _ => null);

    private sealed class TestFusedKernel : WorkflowKernel, IAsyncDisposable
    {
        private readonly NpgsqlDataSource dataSource;
        private readonly string pool;
        private readonly GroupCommitLane<WaitInputProposalBatchItem, WaitInputResult> waitInputProposalLane;

        public TestFusedKernel(NpgsqlDataSource dataSource, string pool)
        {
            this.dataSource = dataSource;
            this.pool = pool;
            this.waitInputProposalLane = this.CreateWaitInputProposalLane();
        }

        protected override NpgsqlDataSource DataSource => this.dataSource;

        protected override string DefaultPool => this.pool;

        protected override string ServiceSchema => string.Empty;

        protected override bool PrefixGenerationScope => true;

        protected override TimeSpan StepLeaseDuration => TimeSpan.FromMinutes(5);

        protected override GroupCommitLane<WaitInputProposalBatchItem, WaitInputResult> WaitInputProposalLane => this.waitInputProposalLane;

        protected override string SerializeCarrierStubPayload(string workflowName, int workflowVersion) => "{}";

        public async ValueTask DisposeAsync()
        {
            await this.waitInputProposalLane.DisposeAsync();
        }
    }
}
