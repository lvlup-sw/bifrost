// =============================================================================
// <copyright file="CrossDomainInvocationTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using Bifrost.Durable.Workflow.Kernel;
using Bifrost.Postgres;
using Bifrost.Schema;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed class CrossDomainInvocationTests
{
    [Test]
    public async Task CrossDomainInvocationAndReplyAreExactlyOnceUnderDuplicatesReorderingCrashesAndSupersededVisits(CancellationToken ct)
    {
        string? baseConn = Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN");
        if (string.IsNullOrWhiteSpace(baseConn))
        {
            throw new InvalidOperationException("Set BIFROST_ALLOCATION_TEST_CONN to a disposable PostgreSQL server.");
        }

        string sourceDb = $"bifrost_xdsrc_{Guid.NewGuid():N}"[..31];
        string targetDb = $"bifrost_xdtgt_{Guid.NewGuid():N}"[..31];
        bool sourceCreated = false;
        bool targetCreated = false;
        NpgsqlDataSource? dsSource = null;
        NpgsqlDataSource? dsTarget = null;

        try
        {
            await CreateDatabaseAsync(baseConn, sourceDb, ct);
            sourceCreated = true;
            await CreateDatabaseAsync(baseConn, targetDb, ct);
            targetCreated = true;

            dsSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(baseConn) { Database = sourceDb }.ConnectionString);
            dsTarget = BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(baseConn) { Database = targetDb }.ConnectionString);

            foreach (NpgsqlDataSource ds in new[] { dsSource, dsTarget })
            {
                await using var connScope = await WorkflowConnectionScope.OpenAsync(ds, ct);
                var conn = connScope.Connection;
                await using var tx = await conn.BeginTransactionAsync(ct);
                await SchemaMigrator.ApplyAsync("allocator", SchemaMigrator.CurrentTarget("allocator"), tx, ct);
                await SchemaMigrator.ApplyAsync("workflow", SchemaMigrator.CurrentTarget("workflow"), tx, ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            Guid sourceRunId = Guid.CreateVersion7();
            Guid sourceVisitId = Guid.CreateVersion7();
            const string contractDigest = "sha256:orders.reserve.v1:abcdef";
            const string requestJson = """{"orderId":"ord-42","amount":125}""";
            const string replyJson = """{"reserved":true,"code":"RES-99"}""";

            var frames = new List<int[]>();
            int targetStarts = 0;
            int sourceAdvances = 0;

            CrossDomainInvocationEnvelope env1;
            await using (var connScope = await WorkflowConnectionScope.OpenAsync(dsSource, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                env1 = await WorkflowKernel.BeginCrossDomainInvocationAsync(
                    tx,
                    "orders",
                    "inventory",
                    sourceRunId,
                    sourceVisitId,
                    sourceEpoch: 1,
                    contractDigest,
                    requestJson,
                    ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            await using (var connScope = await WorkflowConnectionScope.OpenAsync(dsSource, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                CrossDomainInvocationEnvelope replayBegin = await WorkflowKernel.BeginCrossDomainInvocationAsync(
                    tx,
                    "orders",
                    "inventory",
                    sourceRunId,
                    sourceVisitId,
                    sourceEpoch: 2,
                    contractDigest,
                    """{ "amount": 125, "orderId": "ord-42" }""",
                    ct);
                await Assert.That(replayBegin.InvocationId).IsEqualTo(env1.InvocationId);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            frames.Add([targetStarts, sourceAdvances, 0, 1]);

            CrossDomainAcceptResult accept1;
            await using (var connScope = await WorkflowConnectionScope.OpenAsync(dsTarget, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                accept1 = await WorkflowKernel.AcceptCrossDomainInvocationAsync(tx, env1, ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            await Assert.That(accept1.Status).IsEqualTo(CrossDomainAcceptStatus.Started);
            targetStarts++;

            await using (var connScope = await WorkflowConnectionScope.OpenAsync(dsTarget, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                CrossDomainAcceptResult dup = await WorkflowKernel.AcceptCrossDomainInvocationAsync(
                    tx,
                    env1 with { SourceEpoch = 2 },
                    ct);
                await Assert.That(dup.Status).IsEqualTo(CrossDomainAcceptStatus.IdempotentReplay);
                await Assert.That(dup.TargetRunId).IsEqualTo(accept1.TargetRunId);

                CrossDomainAcceptResult badPayload = await WorkflowKernel.AcceptCrossDomainInvocationAsync(
                    tx,
                    env1 with { RequestFingerprint = WorkflowKernel.ComputeCrossDomainFingerprint("""{"orderId":"ord-42","amount":999}"""), RequestPayloadJson = """{"orderId":"ord-42","amount":999}""" },
                    ct);
                await Assert.That(badPayload.Status).IsEqualTo(CrossDomainAcceptStatus.Conflict);

                CrossDomainAcceptResult tamperedBody = await WorkflowKernel.AcceptCrossDomainInvocationAsync(
                    tx,
                    env1 with { RequestPayloadJson = """{"orderId":"ord-42","amount":999}""" },
                    ct);
                await Assert.That(tamperedBody.Status).IsEqualTo(CrossDomainAcceptStatus.Conflict);

                CrossDomainAcceptResult badDigest = await WorkflowKernel.AcceptCrossDomainInvocationAsync(
                    tx,
                    env1 with { ContractDigest = "sha256:orders.reserve.v2:different" },
                    ct);
                await Assert.That(badDigest.Status).IsEqualTo(CrossDomainAcceptStatus.Conflict);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            int inboxCountAfterDup = await ReadTargetInboxCountAsync(dsTarget, env1.InvocationId, ct);
            await Assert.That(inboxCountAfterDup).IsEqualTo(1);
            frames.Add([targetStarts, sourceAdvances, inboxCountAfterDup, 1]);

            CrossDomainReplyEnvelope reply1;
            await using (var connScope = await WorkflowConnectionScope.OpenAsync(dsTarget, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                reply1 = await WorkflowKernel.CompleteCrossDomainInvocationAsync(tx, env1.InvocationId, replyJson, ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            await using (var connScope = await WorkflowConnectionScope.OpenAsync(dsTarget, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                CrossDomainAcceptResult replayAfterComplete = await WorkflowKernel.AcceptCrossDomainInvocationAsync(tx, env1, ct);
                await Assert.That(replayAfterComplete.Status).IsEqualTo(CrossDomainAcceptStatus.IdempotentReplay);
                await Assert.That(replayAfterComplete.Completed).IsTrue();
                await Assert.That(replayAfterComplete.StoredReplyPayloadJson).IsNotNull();
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            await using (var connScope = await WorkflowConnectionScope.OpenAsync(dsSource, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                CrossDomainReplyStatus r1 = await WorkflowKernel.ApplyCrossDomainReplyAsync(tx, reply1, ct);
                await Assert.That(r1).IsEqualTo(CrossDomainReplyStatus.Applied);
                sourceAdvances++;

                CrossDomainReplyStatus rDup = await WorkflowKernel.ApplyCrossDomainReplyAsync(tx, reply1, ct);
                await Assert.That(rDup).IsEqualTo(CrossDomainReplyStatus.IdempotentReplay);

                CrossDomainReplyStatus rConflict = await WorkflowKernel.ApplyCrossDomainReplyAsync(
                    tx,
                    reply1 with { ReplyFingerprint = WorkflowKernel.ComputeCrossDomainFingerprint("""{"reserved":false}""") },
                    ct);
                await Assert.That(rConflict).IsEqualTo(CrossDomainReplyStatus.Conflict);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            await using (var connScope = await WorkflowConnectionScope.OpenAsync(dsTarget, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                await WorkflowKernel.MarkCrossDomainReplyDeliveredAsync(tx, env1.InvocationId, ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            (int outboxRows, int appliedRows) = await ReadSourceCountsAsync(dsSource, sourceRunId, ct);
            await Assert.That(outboxRows).IsEqualTo(1);
            await Assert.That(appliedRows).IsEqualTo(1);
            frames.Add([targetStarts, sourceAdvances, inboxCountAfterDup, appliedRows]);

            Guid oldRunId = Guid.CreateVersion7();
            Guid oldVisitId = Guid.CreateVersion7();
            Guid newVisitId = Guid.CreateVersion7();
            CrossDomainInvocationEnvelope oldEnv;
            CrossDomainInvocationEnvelope newEnv;
            await using (var connScope = await WorkflowConnectionScope.OpenAsync(dsSource, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                oldEnv = await WorkflowKernel.BeginCrossDomainInvocationAsync(
                    tx, "orders", "inventory", oldRunId, oldVisitId, 1, contractDigest, requestJson, ct);
                await WorkflowKernel.SupersedeCrossDomainInvocationAsync(tx, oldRunId, oldVisitId, ct);
                newEnv = await WorkflowKernel.BeginCrossDomainInvocationAsync(
                    tx, "orders", "inventory", oldRunId, newVisitId, 2, contractDigest, requestJson, ct);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            await using (var connScope = await WorkflowConnectionScope.OpenAsync(dsSource, ct))
            await using (var tx = await connScope.Connection.BeginTransactionAsync(ct))
            {
                var delayedOldReply = new CrossDomainReplyEnvelope(
                    oldEnv.InvocationId,
                    "orders",
                    "inventory",
                    oldRunId,
                    oldVisitId,
                    contractDigest,
                    WorkflowKernel.ComputeCrossDomainFingerprint(replyJson),
                    replyJson);
                CrossDomainReplyStatus oldStatus = await WorkflowKernel.ApplyCrossDomainReplyAsync(tx, delayedOldReply, ct);
                await Assert.That(oldStatus).IsEqualTo(CrossDomainReplyStatus.SupersededOrUnknown);

                CrossDomainReplyStatus crossVisit = await WorkflowKernel.ApplyCrossDomainReplyAsync(
                    tx,
                    delayedOldReply with { SourceVisitId = newVisitId },
                    ct);
                await Assert.That(crossVisit).IsEqualTo(CrossDomainReplyStatus.Conflict);

                (_, int appliedForOldRun) = await WorkflowKernel.ReadCrossDomainSourceCountsAsync(tx, oldRunId, ct);
                await Assert.That(appliedForOldRun).IsEqualTo(0);
                await FencedCommit.CommitOnceAsync(tx, ct);
            }

            frames.Add([targetStarts, sourceAdvances, inboxCountAfterDup, 0]);

            string? captureDir = Environment.GetEnvironmentVariable("BIFROST_MODEL_CAPTURE");
            if (string.IsNullOrWhiteSpace(captureDir))
            {
                return;
            }

            Directory.CreateDirectory(captureDir);
            string json = JsonSerializer.Serialize(new { kind = "cross_domain_r14", frames });
            await File.WriteAllTextAsync(Path.Combine(captureDir, "cross_domain_r14.json"), json, ct);
        }
        finally
        {
            if (dsSource is not null)
            {
                await dsSource.DisposeAsync();
            }

            if (dsTarget is not null)
            {
                await dsTarget.DisposeAsync();
            }

            if (sourceCreated)
            {
                await DropDatabaseAsync(baseConn, sourceDb);
            }

            if (targetCreated)
            {
                await DropDatabaseAsync(baseConn, targetDb);
            }
        }
    }

    private static async Task<int> ReadTargetInboxCountAsync(NpgsqlDataSource ds, Guid invocationId, CancellationToken ct)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(ds, ct);
        var conn = connScope.Connection;
        await using var tx = await conn.BeginTransactionAsync(ct);
        int count = await WorkflowKernel.ReadCrossDomainTargetCountAsync(tx, invocationId, ct);
        await FencedCommit.CommitOnceAsync(tx, ct);
        return count;
    }

    private static async Task<(int Outbox, int Applied)> ReadSourceCountsAsync(NpgsqlDataSource ds, Guid runId, CancellationToken ct)
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(ds, ct);
        var conn = connScope.Connection;
        await using var tx = await conn.BeginTransactionAsync(ct);
        var res = await WorkflowKernel.ReadCrossDomainSourceCountsAsync(tx, runId, ct);
        await FencedCommit.CommitOnceAsync(tx, ct);
        return res;
    }

    private static async Task CreateDatabaseAsync(string baseConn, string dbName, CancellationToken ct)
    {
        await using var adminScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(baseConn, ct);
        var admin = adminScope.Connection;
        await using var cmd = new NpgsqlCommand(Bifrost.Tests.Shared.AsyncResourceStack.CreateDatabaseSql(dbName), admin);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task DropDatabaseAsync(string baseConn, string dbName)
    {
        await using var adminScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(baseConn);
        var admin = adminScope.Connection;
        await using var term = new NpgsqlCommand(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
            admin);
        PgParamBuilder.For(term.Parameters).Text(dbName);
        await term.ExecuteNonQueryAsync();
        await using var drop = new NpgsqlCommand($"DROP DATABASE IF EXISTS {PgIdentifier.Quote(dbName)}", admin);
        await drop.ExecuteNonQueryAsync();
    }
}
