// =============================================================================
// <copyright file="LockFreeCallerAdmissionTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using System.Diagnostics;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Postgres;
using Bifrost.Schema;
using Npgsql;

namespace Bifrost.Durable.Tests;

/// <summary>
/// Deterministic concurrency and co-commit proofs for PR 4.3 (#770, <c>PG010</c>):
/// proves two open caller transactions admitting runs on the exact same pool never block each other,
/// and proves terminal emission receipts co-commit atomically with the run in one transaction.
/// </summary>
public sealed class LockFreeCallerAdmissionTests
{
    private const string ConnectionVariable = "BIFROST_ALLOCATION_TEST_CONN";

    [Test]
    [NotInParallel]
    public async Task TwoOpenCallerTransactionsOnSamePoolNeverBlockEachOther(CancellationToken ct)
    {
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string tenant = "t-txfree-" + Guid.NewGuid().ToString("N")[..10];
        string pool = "p-" + tenant;

        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);
        await EnsureStoresAsync(source, ct);

        var kernel = new TestCallerTxKernel(source, pool);
        try
        {
            await using var scope1 = await WorkflowConnectionScope.OpenAsync(source, ct);
            await using var tx1 = await scope1.BeginRepeatableAttemptAsync(IsolationLevel.ReadCommitted, ct);
            var req1 = MakeRequest(pool, tenant, "scope-tx1");
            var res1 = await kernel.EnqueueCallerTxRunAsync(tx1.Transaction, req1, ct);
            await Assert.That(res1.Admitted).IsTrue();

            var sw = Stopwatch.StartNew();
            await using (var scope2 = await WorkflowConnectionScope.OpenAsync(source, ct))
            await using (var tx2 = await scope2.BeginRepeatableAttemptAsync(IsolationLevel.ReadCommitted, ct))
            {
                var req2 = MakeRequest(pool, tenant, "scope-tx2");
                var res2 = await kernel.EnqueueCallerTxRunAsync(tx2.Transaction, req2, ct);
                await Assert.That(res2.Admitted).IsTrue();
                await FencedCommit.CommitAsync(tx2, ct);
            }

            sw.Stop();
            await Assert.That(sw.Elapsed).IsLessThan(TimeSpan.FromSeconds(2)).Because(
                $"tx2 on the same pool must commit immediately while tx1 remains open (elapsed {sw.ElapsedMilliseconds} ms)");

            await FencedCommit.CommitAsync(tx1, ct);

            long runCount = await CountScalarAsync(source, "SELECT count(*)::bigint FROM bifrost_server.workflow_run WHERE tenant = $1", tenant, ct);
            long queueCount = await CountScalarAsync(source, "SELECT count(*)::bigint FROM bifrost_server.workflow_queue WHERE tenant = $1 AND queue_kind = 3", tenant, ct);
            await Assert.That(runCount).IsEqualTo(2L);
            await Assert.That(queueCount).IsEqualTo(2L);
        }
        finally
        {
            await CleanupTenantAsync(source, tenant, ct);
        }
    }

    [Test]
    [NotInParallel]
    public async Task CallerTxAdmissionCoCommitsTerminalEmissionReceiptInOneTransaction(CancellationToken ct)
    {
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string tenant = "t-emit-" + Guid.NewGuid().ToString("N")[..10];
        string pool = "p-" + tenant;

        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);
        await EnsureStoresAsync(source, ct);

        var kernel = new TestCallerTxKernel(source, pool);
        try
        {
            Guid emissionId = Guid.CreateVersion7();
            var emission = WorkflowKernel.KernelSideRecord.TerminalMessage(
                emissionId,
                messageVersion: 1,
                endNode: "finish",
                messageSchema: "order.completed.v1",
                codecDigest: "codec-sha",
                payloadDigest: "payload-sha",
                receiptJson: "{\"ok\":true}");

            await using var scope = await WorkflowConnectionScope.OpenAsync(source, ct);
            await using var tx = await scope.BeginRepeatableAttemptAsync(IsolationLevel.ReadCommitted, ct);
            var req = new WorkflowKernel.CallerTxRunRequest(
                pool,
                WorkflowKernel.RunKey.From(tenant, "EmitWf", 1, "emit-scope-1"),
                Guid.CreateVersion7(),
                "program:emit-1",
                "digest-emit-1",
                Format: 4,
                Status: "Completed",
                NextNode: null,
                OperationKey: null,
                EffectScope: null,
                StateJson: "{\"done\":true}",
                LoopsJson: "{}",
                StagedJson: null,
                OriginJson: null,
                Guid.CreateVersion7(),
                Emission: emission);

            var res = await kernel.EnqueueCallerTxRunAsync(tx.Transaction, req, ct);
            await FencedCommit.CommitAsync(tx, ct);

            await Assert.That(res.Admitted).IsTrue();
            long receiptCount = await CountScalarAsync(
                source,
                "SELECT count(*)::bigint FROM bifrost_server.workflow_emission_receipt WHERE tenant = $1",
                tenant,
                ct);
            await Assert.That(receiptCount).IsEqualTo(1L);
        }
        finally
        {
            await CleanupTenantAsync(source, tenant, ct);
        }
    }

    private static WorkflowKernel.CallerTxRunRequest MakeRequest(string pool, string tenant, string runScope)
    {
        Guid invocationId = Guid.CreateVersion7();
        return new WorkflowKernel.CallerTxRunRequest(
            pool,
            WorkflowKernel.RunKey.From(tenant, "CallerTxWf", 1, runScope),
            Guid.CreateVersion7(),
            "dep-tx",
            "digest-tx",
            Format: 4,
            Status: "Running",
            NextNode: "step_1",
            OperationKey: null,
            EffectScope: invocationId.ToString("N"),
            StateJson: "{\"v\":1}",
            LoopsJson: "{}",
            StagedJson: null,
            OriginJson: null,
            invocationId);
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
        await ExecDeleteAsync(scope.Connection, tx.Transaction, "DELETE FROM bifrost_server.workflow_emission_receipt WHERE tenant = $1", tenant, ct);
        await ExecDeleteAsync(scope.Connection, tx.Transaction, "DELETE FROM bifrost_server.workflow_checkpoint WHERE run_id IN (SELECT run_id FROM bifrost_server.workflow_run WHERE tenant = $1)", tenant, ct);
        await ExecDeleteAsync(scope.Connection, tx.Transaction, "DELETE FROM bifrost_server.workflow_run WHERE tenant = $1", tenant, ct);
        await ExecDeleteAsync(scope.Connection, tx.Transaction, "DELETE FROM bifrost_server.workflow_queue WHERE tenant = $1", tenant, ct);
        await ExecDeleteAsync(scope.Connection, tx.Transaction, "DELETE FROM bifrost_allocation.generation WHERE tenant = $1", tenant, ct);
        await FencedCommit.CommitAsync(tx, ct);
    }

    private static async Task ExecDeleteAsync(NpgsqlConnection conn, NpgsqlTransaction tx, string sql, string tenant, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(sql, conn, tx);
        PgParamBuilder.For(cmd.Parameters).Text(tenant);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private sealed class TestCallerTxKernel(NpgsqlDataSource dataSource, string pool) : WorkflowKernel
    {
        protected override NpgsqlDataSource DataSource => dataSource;

        protected override string DefaultPool => pool;

        protected override string ServiceSchema => string.Empty;

        protected override bool PrefixGenerationScope => true;

        protected override TimeSpan StepLeaseDuration => TimeSpan.FromMinutes(5);

        protected override string SerializeCarrierStubPayload(string workflowName, int workflowVersion) => "{}";
    }
}
