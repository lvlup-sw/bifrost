// =============================================================================
// <copyright file="BifrostServerTests.ReleasedRuns.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Data;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using Bifrost.Contracts.Generated;
using Bifrost.Postgres;
using Bifrost.Schema;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Server.Tests;

/// <summary>
/// Task 5.10: the runs of a 4.1.0 store continue on this release (DR-10).
/// </summary>
/// <remarks>
/// <para>
/// The store is built from the migrations of the v4.1.0 tag: the workflow store to migration 3, the allocator store to
/// migration 44 and the effects store to migration 7. Those migration files are unchanged since the tag, and the migrator
/// checks the shape digest that v4.1.0 recorded for each of them, so a build that is not the released shape fails here.
/// </para>
/// <para>
/// The runs are written by the SQL of the 4.1.0 server, copied from the tag: each start goes through the start lane of
/// 4.1.0, <c>advance_leases_v1</c>, that this store still holds, and a stored signal through the signal insert of 4.1.0.
/// The time of a transition into a wait is moved back where a case needs an older wait.
/// </para>
/// </remarks>
public sealed partial class BifrostServerTests
{
    private const string ReleasedAllocatorMigration = "20261204000044_BatchedStandalonePermitFenceAndCompactWal";
    private const string ReleasedEffectsMigration = "20261204000007_DurableAgentSessions";
    private const string ReleasedWorkflowMigration = "20261204000003_IndexPinnedWorkflowRunPlans";
    private const string ReleasedTenant = "tenant-released";
    private const string ReleasedTableFlow = "released-table-flow";
    private const string ReleasedTableDeployment = "dep-released";
    private const string ReleasedGraphFlow = "released-graph-flow";
    private const string ReleasedGraphDigest = "5555555555555555555555555555555555555555555555555555555555555555";

    /// <summary>
    /// After the cutover (the 4.1.0 host stops, the tool migrates each store, a 4.2.0 host starts), each running run
    /// finishes and each waiting run has a visit, a wake time from its worker, or a review with its reason. Each deadline
    /// counts from the transition into the wait. A stored signal wakes the adopted run, for a named wait and for the
    /// unnamed wait of a graph with no node table.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task RunsOfAReleasedStoreContinueAfterTheCutover()
    {
        await using var db = await PrivateDatabase.CreateEmptyAsync(RequireWaitProtocolDatabase());
        string direct = Unpooled(db.ConnectionString);
        await BuildReleasedStoreAsync(direct);
        await SeedReleasedRunsAsync(direct, withRunning: true);
        var entered = await ReadEnteredAtAsync(direct);

        foreach (string store in (string[])["allocator", "effects", "workflow"])
        {
            var (code, output) = await RunSchemaToolAsync(direct, "apply", store, SchemaMigrator.CurrentTarget(store));
            await Assert.That(code).IsEqualTo(0).Because(output);
        }

        await using var restored = Environment.GetEnvironmentVariable("BIFROST_QUALIFICATION_LOGICAL_RESTORE") == "1"
            ? await PrivateDatabase.CreateEmptyAsync(RequireWaitProtocolDatabase())
            : null;
        if (restored is not null)
        {
            var target = Unpooled(restored.ConnectionString);
            await RestoreFencedRunsAsync(direct, target);
            direct = target;
        }

        await using var workerApp = await StartReleasedWorkerAsync();
        var adoptionLogs = new AdoptionLogCollector();
        await using var host = await StartReleasedHostAsync((restored ?? db).ConnectionString, workerApp.BaseUri, logCollector: adoptionLogs);
        var runtime = host.App.Services.GetRequiredService<ServerWorkflowRuntime>();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(90));

        await Assert.That(adoptionLogs.Events.Count).IsEqualTo(1);
        var adoptionEvent = adoptionLogs.Events[0];
        await Assert.That(adoptionEvent.Category).IsEqualTo("Bifrost.Server.Adoption");
        await Assert.That(adoptionEvent.EventId.Id).IsEqualTo(5410);
        await Assert.That(adoptionEvent.EventId.Name).IsEqualTo("ReleasedRunsAdopted");
        await Assert.That(adoptionEvent.Visits).IsEqualTo(6);
        await Assert.That(adoptionEvent.Sleeps).IsEqualTo(2);
        await Assert.That(adoptionEvent.Reviews).IsEqualTo(1);

        var approval = await ReadVisitDeadlineAsync(direct, "workflow_approval", "timeout_at", "approve-1");
        await Assert.That(approval).IsEqualTo(entered["approve-1"] + TimeSpan.FromHours(1));
        var fresh = await ReadVisitDeadlineAsync(direct, "workflow_signal_cursor", "timeout_at", "signal-fresh");
        await Assert.That(fresh).IsEqualTo(entered["signal-fresh"] + TimeSpan.FromMinutes(5));
        var nap = await ReadVisitDeadlineAsync(direct, "workflow_timer", "due_at", "nap-1");
        await Assert.That(nap).IsEqualTo(entered["nap-1"] + TimeSpan.FromHours(1));
        var snooze = await ReadVisitDeadlineAsync(direct, "workflow_timer", "due_at", "snooze-1");
        await Assert.That(snooze).IsEqualTo(entered["snooze-1"] + TimeSpan.FromHours(2));
        var reason = await ReadReviewReasonAsync(direct, "gone-1");
        await Assert.That(reason).Contains("is not available");
        Console.WriteLine($"adoption={adoptionEvent} approval_entered={entered["approve-1"]:O} approval_deadline={approval:O} signal={fresh:O} nap={nap:O} snooze={snooze:O} review={reason}");

        await WaitForStageAsync(runtime, ReleasedGraphFlow, "running-direct", "charged", deadline.Token);
        await WaitForStageAsync(runtime, ReleasedGraphFlow, "running-unadmitted", "charged", deadline.Token);
        await WaitForStageAsync(runtime, ReleasedTableFlow, "signal-expired", "expired", deadline.Token);
        await WaitForStageAsync(runtime, ReleasedTableFlow, "signal-buffered", "paid", deadline.Token);
        await WaitForStageAsync(runtime, ReleasedGraphFlow, "hold-buffered", "go", deadline.Token);

        var held = (await runtime.QueryWorkflowStateAsync(ReleasedTenant, ReleasedGraphFlow, 1, "hold-quiet", deadline.Token))!;
        await Assert.That(held.Status).IsEqualTo(ServerWorkflowRunStatus.Waiting);
        await Assert.That(await WaitVisitGuard.CountWaitingRunsWithoutVisitAsync(direct)).IsEqualTo(0L);
        await Assert.That(await ScalarOfAsync<long>(
            direct,
            """
            SELECT count(*) FROM bifrost_server.workflow_run AS wr
            WHERE wr.status = 'ReviewRequired'
              AND NOT EXISTS (SELECT 1 FROM bifrost_server.workflow_decision_failure AS f WHERE f.run_id = wr.run_id AND f.reason <> '')
            """)).IsEqualTo(0L);

        var alerts = await EvaluatePortableAlertSqlRulesAsync(direct);
        await Assert.That(alerts["BFA001"]).IsLessThanOrEqualTo(60.0);
        await Assert.That(alerts["BFA002"]).IsLessThanOrEqualTo(30.0);
        await Assert.That(alerts["BFA003"]).IsEqualTo(0.0);
        await Assert.That(alerts["BFA004"]).IsEqualTo(1.0);
        await Assert.That(alerts["BFA005"]).IsLessThanOrEqualTo(60.0);
        if (restored is not null)
        {
            await ResumeRestoredSignalAsync(direct, runtime, deadline.Token);
        }
    }

    /// <summary>
    /// The adoption can stop after any run and go on at the next start, and it changes an adopted run only once. The
    /// first host stops after its first commit. The second host adopts the other runs and leaves the first one as it is.
    /// A third host changes nothing.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task AdoptionResumesAfterAKillAndASecondStartChangesNothing()
    {
        await using var db = await PrivateDatabase.CreateEmptyAsync(RequireWaitProtocolDatabase());
        string direct = Unpooled(db.ConnectionString);
        await BuildReleasedStoreAsync(direct);
        await SeedReleasedRunsAsync(direct, withRunning: false);
        await ExecuteSqlAsync(
            direct,
            """
            DELETE FROM bifrost_server.workflow_signal;
            DELETE FROM bifrost_server.workflow_checkpoint AS cp USING bifrost_server.workflow_run AS wr
            WHERE cp.run_id = wr.run_id AND wr.scope IN ('signal-expired', 'signal-buffered', 'hold-buffered');
            DELETE FROM bifrost_server.workflow_run WHERE scope IN ('signal-expired', 'signal-buffered', 'hold-buffered');
            """);
        await MigrateInProcessAsync(direct);
        await using var workerApp = await StartReleasedWorkerAsync();

        var firstLogs = new AdoptionLogCollector();
        var killed = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            await using var first = await StartReleasedHostAsync(
                db.ConnectionString,
                workerApp.BaseUri,
                runtime => runtime.AfterRunAdoptedProbe = static (count, _) =>
                    count == 1 ? throw new InvalidOperationException("killed after the first adoption") : ValueTask.CompletedTask,
                firstLogs);
        });
        await Assert.That(killed!.Message).Contains("killed after the first adoption");
        await Assert.That(firstLogs.Events.Count).IsEqualTo(0);
        var afterKill = await ReadAdoptionSnapshotAsync(direct);
        await Assert.That(afterKill.Count(static row => row.Marked)).IsEqualTo(1);
        await Assert.That(afterKill.Count(static row => !row.Marked)).IsEqualTo(5);
        var firstAdopted = afterKill.Single(static row => row.Marked);

        var secondLogs = new AdoptionLogCollector();
        await using (await StartReleasedHostAsync(db.ConnectionString, workerApp.BaseUri, logCollector: secondLogs))
        {
        }

        await Assert.That(secondLogs.Events.Count).IsEqualTo(1);
        var resumedEvent = secondLogs.Events[0];
        await Assert.That(resumedEvent.EventId.Id).IsEqualTo(5410);
        await Assert.That(resumedEvent.Visits + resumedEvent.Sleeps + resumedEvent.Reviews).IsEqualTo(5);

        var adopted = await ReadAdoptionSnapshotAsync(direct);
        await Assert.That(adopted.All(static row => row.Marked)).IsTrue();
        await Assert.That(adopted.Single(row => row.Scope == firstAdopted.Scope)).IsEqualTo(firstAdopted);
        await Assert.That(adopted.Where(row => row.Scope != firstAdopted.Scope).All(static row => row.Revision == 2)).IsTrue();

        var thirdLogs = new AdoptionLogCollector();
        await using (await StartReleasedHostAsync(db.ConnectionString, workerApp.BaseUri, logCollector: thirdLogs))
        {
        }

        await Assert.That(thirdLogs.Events.Count).IsEqualTo(0);

        var again = await ReadAdoptionSnapshotAsync(direct);
        await Assert.That(again.SequenceEqual(adopted)).IsTrue();
    }

    /// <summary>
    /// A server start does not upgrade a populated store of 4.1.0: it stops, and the store keeps its shape and its rows.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task AServerStartDoesNotUpgradeAPopulatedReleasedStore()
    {
        await using var db = await PrivateDatabase.CreateEmptyAsync(RequireWaitProtocolDatabase());
        string direct = Unpooled(db.ConnectionString);
        await BuildReleasedStoreAsync(direct);
        await SeedReleasedRunsAsync(direct, withRunning: true);
        long runs = await ScalarOfAsync<long>(direct, "SELECT count(*) FROM bifrost_server.workflow_run");
        await using var workerApp = await StartReleasedWorkerAsync();

        var refused = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            await using var host = await StartReleasedHostAsync(db.ConnectionString, workerApp.BaseUri);
        });

        await Assert.That(refused!.Message).Contains("A server start does not upgrade it");
        foreach (string store in (string[])["allocator", "effects", "workflow"])
        {
            var plan = await PlanStoreAsync(direct, store);
            await Assert.That(plan.State).IsEqualTo("pending");
        }

        await Assert.That(await ScalarOfAsync<long>(direct, "SELECT count(*) FROM bifrost_server.workflow_run")).IsEqualTo(runs);
        await Assert.That(await ScalarOfAsync<long>(direct, "SELECT count(*) FROM bifrost_workflow_history.history")).IsEqualTo(3L);
    }

    /// <summary>
    /// The migration of the tool refuses while a session of a Bifrost host is connected to the database, as the listener
    /// of a 4.1.0 host that still runs is, and changes nothing. A session that names itself a Bifrost host is refused
    /// too. An operator session and a monitoring session that have not touched the store stay connected, and the same
    /// command then migrates the store.
    /// </summary>
    /// <remarks>
    /// Broken control: the guard of task 5.10 counted every client session, so the last apply, with the operator and
    /// monitoring sessions still open, exited 1 (the schema-migrations gate failed the same way).
    /// </remarks>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task TheMigrationRefusesWhileAnotherSessionIsConnected()
    {
        await using var db = await PrivateDatabase.CreateEmptyAsync(RequireWaitProtocolDatabase());
        string direct = Unpooled(db.ConnectionString);
        await BuildReleasedStoreAsync(direct);
        await SeedReleasedRunsAsync(direct, withRunning: true);

        await using var operatorSessionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(direct + ";Application Name=psql");
        var operatorSession = operatorSessionScope.Connection;
        await using (var select = new NpgsqlCommand("SELECT 1", operatorSession))
        {
            await select.ExecuteScalarAsync();
        }

        await using var monitoringSessionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(direct + ";Application Name=exporter");
        var monitoringSession = monitoringSessionScope.Connection;
        await using (var select = new NpgsqlCommand("SELECT count(*) FROM pg_catalog.pg_stat_activity", monitoringSession))
        {
            await select.ExecuteScalarAsync();
        }

        var (exclusiveCode, exclusiveMessage) = await RunSchemaToolAsync(
            direct, "apply", "workflow", SchemaMigrator.CurrentTarget("workflow"), "--exclusive");
        await Assert.That(exclusiveCode).IsEqualTo(1);
        await Assert.That(exclusiveMessage).Contains("Exclusive cutover refused");

        await using (var releasedHostScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(direct))
        {
            var releasedHost = releasedHostScope.Connection;
            await using (var listen = new NpgsqlCommand("LISTEN bifrost_pool_wake", releasedHost))
            {
                await listen.ExecuteNonQueryAsync();
            }

            var (refusedCode, refusedOutput) = await RunSchemaToolAsync(direct, "apply", "workflow", SchemaMigrator.CurrentTarget("workflow"));
            await Assert.That(refusedCode).IsEqualTo(1);
            await Assert.That(refusedOutput).Contains("1 other session(s) of a Bifrost host are connected");
        }

        foreach (var name in new[] { "bifrost-replica-2", "delivery-Bifrost-4.1.0" })
        {
            await using var namedHostScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(direct + ";Application Name=" + name);
            var (refusedCode, refusedOutput) = await RunSchemaToolAsync(direct, "apply", "workflow", SchemaMigrator.CurrentTarget("workflow"));
            await Assert.That(refusedCode).IsEqualTo(1);
            await Assert.That(refusedOutput).Contains("1 other session(s) of a Bifrost host are connected");
        }

        await Assert.That((await PlanStoreAsync(direct, "workflow")).State).IsEqualTo("pending");
        var (code, output) = await RunSchemaToolAsync(direct, "apply", "workflow", SchemaMigrator.CurrentTarget("workflow"));
        await Assert.That(code).IsEqualTo(0).Because(output);
        await Assert.That((await PlanStoreAsync(direct, "workflow")).State).IsEqualTo("current");
        await Assert.That(operatorSession.State).IsEqualTo(ConnectionState.Open);
    }

    /// <summary>
    /// A database that also holds unfinished runs in the Marten documents of 4.1.0 still migrates, and the migration does
    /// not read or change those tables. The document tables have the names that the 4.1.0 runtime used.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task ADatabaseWithUnfinishedDocumentRunsMigratesAndKeepsThoseTables()
    {
        await using var db = await PrivateDatabase.CreateEmptyAsync(RequireWaitProtocolDatabase());
        string direct = Unpooled(db.ConnectionString);
        await BuildReleasedStoreAsync(direct);
        await SeedReleasedRunsAsync(direct, withRunning: true);
        await ExecuteSqlAsync(direct, ReleasedDocumentTablesSql);
        string before = await ScalarOfAsync<string>(direct, DocumentDigestSql);

        foreach (string store in (string[])["allocator", "effects", "workflow"])
        {
            var (code, output) = await RunSchemaToolAsync(direct, "apply", store, SchemaMigrator.CurrentTarget(store));
            await Assert.That(code).IsEqualTo(0).Because(output);
            await Assert.That((await PlanStoreAsync(direct, store)).State).IsEqualTo("current");
        }

        await Assert.That(await ScalarOfAsync<string>(direct, DocumentDigestSql)).IsEqualTo(before);
        await Assert.That(await ScalarOfAsync<long>(
            direct,
            "SELECT count(*) FROM bifrost_documents.mt_doc_workflowrundocument WHERE data->>'Status' = 'Running'")).IsEqualTo(2L);
    }

    private const string ReleasedDocumentTablesSql = """
        CREATE SCHEMA bifrost_documents;
        CREATE TABLE bifrost_documents.mt_doc_workflowrundocument (
            id uuid PRIMARY KEY, data jsonb NOT NULL, mt_last_modified timestamptz DEFAULT transaction_timestamp(),
            mt_version uuid NOT NULL DEFAULT (md5(random()::text || clock_timestamp()::text)::uuid), mt_dotnet_type varchar);
        CREATE TABLE bifrost_documents.mt_doc_workflowvisitdocument (
            id uuid PRIMARY KEY, data jsonb NOT NULL, mt_last_modified timestamptz DEFAULT transaction_timestamp(),
            mt_version uuid NOT NULL DEFAULT (md5(random()::text || clock_timestamp()::text)::uuid), mt_dotnet_type varchar);
        CREATE TABLE bifrost_documents.mt_doc_workflowapprovaldocument (
            id uuid PRIMARY KEY, data jsonb NOT NULL, mt_last_modified timestamptz DEFAULT transaction_timestamp(),
            mt_version uuid NOT NULL DEFAULT (md5(random()::text || clock_timestamp()::text)::uuid), mt_dotnet_type varchar);
        INSERT INTO bifrost_documents.mt_doc_workflowrundocument (id, data, mt_dotnet_type)
        VALUES ('00000000-0000-0000-0000-00000000d001', '{"Status":"Running","Node":"charge"}', 'Bifrost.Durable.Workflow.WorkflowRunDocument'),
               ('00000000-0000-0000-0000-00000000d002', '{"Status":"Running","Node":"approve"}', 'Bifrost.Durable.Workflow.WorkflowRunDocument');
        INSERT INTO bifrost_documents.mt_doc_workflowvisitdocument (id, data, mt_dotnet_type)
        VALUES ('00000000-0000-0000-0000-00000000d011', '{"Run":"00000000-0000-0000-0000-00000000d001"}', 'Bifrost.Durable.Workflow.WorkflowVisitDocument');
        INSERT INTO bifrost_documents.mt_doc_workflowapprovaldocument (id, data, mt_dotnet_type)
        VALUES ('00000000-0000-0000-0000-00000000d021', '{"Run":"00000000-0000-0000-0000-00000000d002","Status":"Pending"}', 'Bifrost.Durable.Workflow.WorkflowApprovalDocument');
        """;

    private const string DocumentDigestSql = """
        SELECT md5(
            (SELECT string_agg(c.relname || ':' || a.attname || ':' || format_type(a.atttypid, a.atttypmod), ',' ORDER BY c.relname, a.attnum)
             FROM pg_class AS c JOIN pg_attribute AS a ON a.attrelid = c.oid
             WHERE c.relnamespace = 'bifrost_documents'::regnamespace AND a.attnum > 0 AND NOT a.attisdropped)
            || (SELECT string_agg(r::text, ',' ORDER BY r::text) FROM bifrost_documents.mt_doc_workflowrundocument AS r)
            || (SELECT string_agg(r::text, ',' ORDER BY r::text) FROM bifrost_documents.mt_doc_workflowvisitdocument AS r)
            || (SELECT string_agg(r::text, ',' ORDER BY r::text) FROM bifrost_documents.mt_doc_workflowapprovaldocument AS r))
        """;

    /// <summary>The start lane of 4.1.0, as <c>WorkflowKernel.AdvanceLeasesCallSql</c> of the tag calls it.</summary>
    private const string ReleasedAdvanceLeasesSql =
        "SELECT o_kind, o_ord, o_started_at, o_admitted_at FROM bifrost_server.advance_leases_v1(" +
        "$1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, " +
        "$13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31, $32, " +
        "$33, $34, $35, $36, $37, $38, $39, $40, $41, $42, $43, $44)";

    /// <summary>The signal insert of the 4.1.0 server, for a signal that no wait took.</summary>
    private const string ReleasedSignalInsertSql = """
        INSERT INTO bifrost_server.workflow_signal
            (tenant, workflow_name, workflow_version, scope, deduplication_id, signal_name, payload, consumed, awakeable_generation)
        VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, false, $8)
        ON CONFLICT (tenant, workflow_name, workflow_version, scope, deduplication_id) DO NOTHING
        """;

    /// <summary>The pool seed of the 4.1.0 server for its default pool with first-in, first-out limits.</summary>
    private const string ReleasedPoolSeedSql = """
        INSERT INTO bifrost_allocation.pool
            (pool, workflow_capacity, workflow_tenant_capacity, virtual_policy, relaxed_version, relaxed_sizing_input, relaxed_explicit, relaxed_stripes, fairness_pending, fairness_concurrency)
        VALUES ('default', 131072, 131072, 'fifo:1', 0, 0, false, 0, NULL, NULL)
        """;

    private static string Unpooled(string connectionString) =>
        new NpgsqlConnectionStringBuilder(connectionString) { Pooling = false }.ConnectionString;

    /// <summary>Builds the three stores of a 4.1.0 server from the migrations of the tag, and the pool row of 4.1.0.</summary>
    private static async Task BuildReleasedStoreAsync(string connectionString)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        foreach (var (store, target) in ((string, string)[])[
            ("allocator", ReleasedAllocatorMigration),
            ("effects", ReleasedEffectsMigration),
            ("workflow", ReleasedWorkflowMigration)])
        {
            await using var tx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted);
            await SchemaMigrator.ApplyAsync(store, target, tx);
            await FencedCommit.CommitOnceAsync(tx);
        }

        await using var seed = new NpgsqlCommand(ReleasedPoolSeedSql, connection);
        await seed.ExecuteNonQueryAsync();
    }

    /// <summary>Writes the runs that a 4.1.0 server leaves behind when it stops.</summary>
    private static async Task SeedReleasedRunsAsync(string connectionString, bool withRunning)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        if (withRunning)
        {
            await ReleasedStartAsync(connection, ReleasedGraphFlow, "running-direct", "default", ReleasedGraphDigest, "Running", "charge", ReleasedStaged(), canDirect: true);
            await ReleasedStartAsync(connection, ReleasedGraphFlow, "running-unadmitted", "default", ReleasedGraphDigest, "Running", "charge", ReleasedStaged(), canDirect: false);
        }

        string tableDigest = CompileReleasedTableCatalog().Digest;
        await ReleasedStartAsync(connection, ReleasedTableFlow, "approve-1", ReleasedTableDeployment, tableDigest, "Waiting", "approve");
        await ReleasedStartAsync(connection, ReleasedTableFlow, "signal-fresh", ReleasedTableDeployment, tableDigest, "Waiting", "await-payment");
        await ReleasedStartAsync(connection, ReleasedTableFlow, "signal-expired", ReleasedTableDeployment, tableDigest, "Waiting", "await-payment");
        await ReleasedStartAsync(connection, ReleasedTableFlow, "signal-buffered", ReleasedTableDeployment, tableDigest, "Waiting", "await-payment");
        await ReleasedStartAsync(connection, ReleasedTableFlow, "nap-1", ReleasedTableDeployment, tableDigest, "Waiting", "nap");
        await ReleasedStartAsync(connection, ReleasedGraphFlow, "snooze-1", "default", ReleasedGraphDigest, "Waiting", "snooze");
        await ReleasedStartAsync(connection, ReleasedGraphFlow, "gone-1", "dep-gone", ReleasedGraphDigest, "Waiting", "snooze");
        await ReleasedStartAsync(connection, ReleasedGraphFlow, "hold-quiet", "default", ReleasedGraphDigest, "Waiting", "hold");
        await ReleasedStartAsync(connection, ReleasedGraphFlow, "hold-buffered", "default", ReleasedGraphDigest, "Waiting", "hold");
        await ReleasedSignalAsync(connection, ReleasedTableFlow, "signal-buffered", "early-pay", PaymentSignal);
        await ReleasedSignalAsync(connection, ReleasedGraphFlow, "hold-buffered", "early-go", "go");

        await using var shift = new NpgsqlCommand(
            """
            UPDATE bifrost_server.workflow_run SET updated_at = updated_at - interval '10 minutes' WHERE scope = 'signal-expired';
            UPDATE bifrost_server.workflow_run SET updated_at = updated_at - interval '1 minute'
            WHERE scope IN ('signal-fresh', 'approve-1', 'nap-1', 'snooze-1');
            """,
            connection);
        await shift.ExecuteNonQueryAsync();
    }

    private static async Task ReleasedStartAsync(
        NpgsqlConnection connection,
        string workflow,
        string scope,
        string deployment,
        string digest,
        string status,
        string node,
        string staged = "",
        bool canDirect = false)
    {
        string state = JsonSerializer.Serialize(MakeStateEnvelope(JsonSerializer.SerializeToElement(new { stage = "released" }, WireOptions)), WireOptions);
        await using var cmd = new NpgsqlCommand(ReleasedAdvanceLeasesSql, connection);
        PgParamBuilder.For(cmd.Parameters)
            .Array(NpgsqlDbType.Integer, default(PooledUnnestColumn<int>))
            .Array(NpgsqlDbType.Text, default(PooledUnnestColumn<string>))
            .Array(NpgsqlDbType.Text, default(PooledUnnestColumn<string>))
            .Array(NpgsqlDbType.Integer, default(PooledUnnestColumn<int>))
            .Array(NpgsqlDbType.Text, default(PooledUnnestColumn<string>))
            .Array(NpgsqlDbType.Bigint, default(PooledUnnestColumn<long>))
            .Array(NpgsqlDbType.Integer, default(PooledUnnestColumn<int>))
            .Array(NpgsqlDbType.Uuid, default(PooledUnnestColumn<Guid>))
            .Array(NpgsqlDbType.Uuid, default(PooledUnnestColumn<Guid>))
            .Array(NpgsqlDbType.Text, default(PooledUnnestColumn<string>))
            .Array(NpgsqlDbType.Text, default(PooledUnnestColumn<string>))
            .Array(NpgsqlDbType.Text, default(PooledUnnestColumn<string>));

        Add(cmd, NpgsqlDbType.Integer, new[] { 0 });
        Add(cmd, NpgsqlDbType.Text, new[] { ReleasedTenant });
        Add(cmd, NpgsqlDbType.Text, new[] { workflow });
        Add(cmd, NpgsqlDbType.Integer, new[] { 1 });
        Add(cmd, NpgsqlDbType.Text, new[] { scope });
        Add(cmd, NpgsqlDbType.Uuid, new[] { Guid.CreateVersion7() });
        Add(cmd, NpgsqlDbType.Text, new[] { deployment });
        Add(cmd, NpgsqlDbType.Text, new[] { digest });
        Add(cmd, NpgsqlDbType.Text, new[] { status });
        Add(cmd, NpgsqlDbType.Text, new[] { node });
        Add(cmd, NpgsqlDbType.Text, new[] { state });
        Add(cmd, NpgsqlDbType.Text, new[] { "{}" });
        Add(cmd, NpgsqlDbType.Text, new[] { "[]" });
        Add(cmd, NpgsqlDbType.Text, new[] { "op-" + scope });
        Add(cmd, NpgsqlDbType.Text, new[] { Guid.CreateVersion7().ToString("N") });
        Add(cmd, NpgsqlDbType.Text, new[] { staged });
        Add(cmd, NpgsqlDbType.Boolean, new[] { canDirect });
        Add(cmd, NpgsqlDbType.Uuid, new[] { Guid.CreateVersion7() });
        Add(cmd, NpgsqlDbType.Uuid, new[] { Guid.CreateVersion7() });
        Add(cmd, NpgsqlDbType.Uuid, new[] { Guid.CreateVersion7() });
        PgParamBuilder.For(cmd.Parameters)
            .Text("default")
            .Int(131_072)
            .Int(131_072)
            .Int(32)
            .Int(32)
            .Interval(TimeSpan.FromMilliseconds(1))
            .Int(1)
            .Bool(false)
            .Text(string.Empty)
            .NullArray(NpgsqlDbType.Text)
            .Text("fifo:1")
            .Bool(true);
        await using (var reader = await cmd.ExecuteReaderAsync())
        {
            while (await reader.ReadAsync())
            {
            }
        }

        await using var check = new NpgsqlCommand(
            "SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1 AND workflow_name = $2 AND scope = $3 AND status = $4",
            connection);
        PgParamBuilder.For(check.Parameters)
            .Text(ReleasedTenant)
            .Text(workflow)
            .Text(scope)
            .Text(status);
        if ((long)(await check.ExecuteScalarAsync())! != 1L)
        {
            throw new InvalidOperationException($"The start lane of 4.1.0 did not write the run '{scope}'.");
        }

        static void Add<T>(NpgsqlCommand command, NpgsqlDbType type, T[] value) =>
            PgParamBuilder.For(command.Parameters).Array(type, PooledUnnestColumn<T>.WrapBorrowed(value));
    }

    private static async Task ReleasedSignalAsync(NpgsqlConnection connection, string workflow, string scope, string deliveryId, string signalName)
    {
        await using var cmd = new NpgsqlCommand(ReleasedSignalInsertSql, connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(ReleasedTenant)
            .Text(workflow)
            .Int(1)
            .Text(scope)
            .Text(deliveryId)
            .Text(signalName)
            .Text("{\"amount\":12}")
            .BigInt(null);
        await cmd.ExecuteNonQueryAsync();
    }

    private static string ReleasedStaged() =>
        JsonSerializer.Serialize(
            new StagedDispatchIntentV1
            {
                JobName = "work",
                JobVersion = 1,
                Request = new { step = 1 },
                RequestSchemaId = "orders.work",
                OperationKey = "op-charge-" + Guid.CreateVersion7().ToString("N"),
                DeadlineUtc = DateTimeOffset.UtcNow.AddMinutes(10).ToString("O", System.Globalization.CultureInfo.InvariantCulture),
            },
            WireOptions);

    private static async Task<Dictionary<string, DateTimeOffset>> ReadEnteredAtAsync(string connectionString)
    {
        var entered = new Dictionary<string, DateTimeOffset>(StringComparer.Ordinal);
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var cmd = new NpgsqlCommand("SELECT scope, updated_at FROM bifrost_server.workflow_run", connection);
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            entered[reader.GetString(0)] = await reader.GetFieldValueAsync<DateTimeOffset>(1);
        }

        return entered;
    }

    private static async Task<DateTimeOffset?> ReadVisitDeadlineAsync(string connectionString, string table, string column, string scope)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var cmd = new NpgsqlCommand($"SELECT {PgIdentifier.Quote(column)} FROM {PgIdentifier.Qualify("bifrost_server", table)} WHERE scope = $1 AND status = 'Pending'", connection);
        PgParamBuilder.For(cmd.Parameters).Text(scope);
        return await cmd.ExecuteScalarAsync() is DateTime value ? new DateTimeOffset(value, TimeSpan.Zero) : null;
    }

    private static async Task<string> ReadReviewReasonAsync(string connectionString, string scope)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var cmd = new NpgsqlCommand(
            """
            SELECT wr.status || ': ' || f.reason
            FROM bifrost_server.workflow_run AS wr
            JOIN bifrost_server.workflow_decision_failure AS f ON f.run_id = wr.run_id
            WHERE wr.scope = $1
            """,
            connection);
        PgParamBuilder.For(cmd.Parameters).Text(scope);
        return (string?)await cmd.ExecuteScalarAsync() ?? "no review";
    }

    private static async Task WaitForStageAsync(
        ServerWorkflowRuntime runtime,
        string workflow,
        string scope,
        string stage,
        CancellationToken cancellationToken)
    {
        var settled = await runtime.AttachWorkflowAsync(ReleasedTenant, workflow, 1, scope, cancellationToken);
        await Assert.That(settled?.Status).IsEqualTo(ServerWorkflowRunStatus.Succeeded).Because(scope);
        var payload = JsonSerializer.SerializeToElement(settled!.State.Payload, WireOptions);
        await Assert.That(payload.GetProperty("stage").GetString()).IsEqualTo(stage);
    }

    /// <summary>Reads, for each waiting run of the seed, its revision, its status and its adoption marker.</summary>
    private static async Task<List<AdoptionRow>> ReadAdoptionSnapshotAsync(string connectionString)
    {
        var rows = new List<AdoptionRow>();
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var cmd = new NpgsqlCommand(
            """
            SELECT wr.scope, wr.revision, wr.status, wr.updated_at,
                   COALESCE((SELECT string_agg(v.id::text || '@' || COALESCE(v.due::text, '-'), ',' ORDER BY v.id) FROM (
                       SELECT cursor_id AS id, timeout_at AS due FROM bifrost_server.workflow_signal_cursor AS c
                       WHERE c.scope = wr.scope AND c.generation = wr.generation AND c.revision = wr.revision
                       UNION ALL SELECT approval_id, timeout_at FROM bifrost_server.workflow_approval AS a
                       WHERE a.scope = wr.scope AND a.generation = wr.generation AND a.revision = wr.revision
                       UNION ALL SELECT timer_id, due_at FROM bifrost_server.workflow_timer AS t
                       WHERE t.scope = wr.scope AND t.generation = wr.generation AND t.revision = wr.revision) AS v), '')
                   || COALESCE((SELECT string_agg(f.reason, ',') FROM bifrost_server.workflow_decision_failure AS f
                                WHERE f.run_id = wr.run_id AND f.revision = wr.revision), '') AS marker
            FROM bifrost_server.workflow_run AS wr
            ORDER BY wr.scope
            """,
            connection);
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            rows.Add(new AdoptionRow(
                reader.GetString(0),
                reader.GetInt32(1),
                reader.GetString(2),
                await reader.GetFieldValueAsync<DateTimeOffset>(3),
                reader.GetString(4)));
        }

        return rows;
    }

    private static async Task MigrateInProcessAsync(string connectionString)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        foreach (string store in (string[])["allocator", "effects", "workflow"])
        {
            await using var tx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted);
            await SchemaMigrator.UpgradeAsync(store, SchemaMigrator.CurrentTarget(store), tx);
            await FencedCommit.CommitOnceAsync(tx);
        }
    }

    private static async Task<SchemaPlan> PlanStoreAsync(string connectionString, string store)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var tx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted);
        return await SchemaMigrator.PlanAsync(store, tx);
    }

    private static async Task<T> ScalarOfAsync<T>(string connectionString, string sql)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var connection = connectionScope.Connection;
        await using var cmd = new NpgsqlCommand(sql, connection);
        return (T)(await cmd.ExecuteScalarAsync())!;
    }

    /// <summary>Runs the built <c>bifrost-schema</c> tool against the database, as an operator runs it at the cutover.</summary>
    private static async Task<(int ExitCode, string Output)> RunSchemaToolAsync(string connectionString, params string[] arguments)
    {
        string configuration = AppContext.BaseDirectory.Contains($"{Path.DirectorySeparatorChar}Release{Path.DirectorySeparatorChar}", StringComparison.Ordinal)
            ? "Release"
            : "Debug";
        string tool = Environment.GetEnvironmentVariable("BIFROST_QUALIFICATION_SCHEMA_TOOL_DLL") ?? Path.GetFullPath(Path.Combine(
            AppContext.BaseDirectory, "..", "..", "..", "..", "..", "src", "Bifrost.Schema.Tool", "bin", configuration, "net10.0", "Bifrost.Schema.Tool.dll"));
        if (!File.Exists(tool))
        {
            throw new FileNotFoundException("Build src/Bifrost.Schema.Tool first: the test runs the tool.", tool);
        }

        var start = new ProcessStartInfo("dotnet")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        start.ArgumentList.Add(tool);
        foreach (string argument in arguments)
        {
            start.ArgumentList.Add(argument);
        }

        start.Environment["BIFROST_SCHEMA_CONNECTION"] = connectionString;
        using var process = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(start) ?? throw new InvalidOperationException("The schema tool did not start.");
        var stdout = process.StandardOutput.ReadToEndAsync();
        var stderr = process.StandardError.ReadToEndAsync();
        await process.WaitForExitAsync();
        return (process.ExitCode, await stdout + await stderr);
    }

    private static CompiledService CompileReleasedTableCatalog()
    {
        var compilation = ServiceCompiler.Compile(new ServiceDefinition(
            ServiceKey: "released-table-service",
            FormatVersion: ServiceCompiler.FormatVersion,
            Pools: [new PoolDefinition("default", PoolOrdering.FirstInFirstOut, 16, 16, 1, 16)],
            Jobs: [],
            Workflows:
            [
                new WorkflowDefinition(
                    new VersionedKey(ReleasedTableFlow, 1),
                    "orders.state",
                    "await-payment",
                    [
                        new NodeDefinition(
                            "await-payment",
                            NodeKind.Signal,
                            [
                                new EdgeDefinition(
                                    EdgeKind.Signaled,
                                    "signaled",
                                    "approve",
                                    new BindingReference("orders.on-paid", ["orders.state", "orders.payment"], "orders.state")),
                                new EdgeDefinition(EdgeKind.TimedOut, "timed-out", "nap"),
                            ],
                            Timeout: TimeSpan.FromMinutes(5))
                        {
                            Signal = new SignalDefinition(PaymentSignal, "orders.payment"),
                        },
                        new NodeDefinition(
                            "approve",
                            NodeKind.Approval,
                            [
                                new EdgeDefinition(EdgeKind.Approved, "approved", "paid"),
                                new EdgeDefinition(EdgeKind.Rejected, "rejected", "expired"),
                            ],
                            ApprovalGrant: "orders.approve",
                            Timeout: TimeSpan.FromHours(1)),
                        new NodeDefinition("nap", NodeKind.Sleep, [new EdgeDefinition(EdgeKind.Next, "next", "paid")], Timeout: TimeSpan.FromHours(1)),
                        new NodeDefinition("paid", NodeKind.End, []),
                        new NodeDefinition("expired", NodeKind.End, []),
                    ]),
            ],
            Schedules: [],
            RequiredCapabilities: [],
            RoleContracts: [],
            Imports: [])
        {
            NormalizationVersion = ServiceCompiler.CurrentNormalizationVersion,
        });
        if (!compilation.IsSuccess || compilation.Service is null)
        {
            throw new InvalidOperationException(
                "Failed to compile the released table catalog: " + string.Join("; ", compilation.Diagnostics.Select(static d => d.Code + " " + d.Message)));
        }

        return compilation.Service;
    }

    private static BindingEvaluateResultV1 EvaluateReleasedBinding(BindingEvaluateItemV1 item) =>
        item.EvaluateKind switch
        {
            BindingEvaluateKindV1.UpcastAndPrepare => WaitStep(
                item, item.CurrentNode, new { stage = "released" }, item.CurrentNode == "snooze" ? 7_200_000 : null),
            BindingEvaluateKindV1.SignalTimedOut => WaitStep(item, null, new { stage = "expired" }),
            BindingEvaluateKindV1.SignalDelivered => WaitStep(item, null, new { stage = SignalNameOf(item) == "go" ? "go" : "paid" }),
            BindingEvaluateKindV1.SleepWake => WaitStep(item, null, new { stage = "awake" }),
            BindingEvaluateKindV1.StepContinuation => WaitStep(item, null, new { stage = "charged" }),
            _ => WaitRefusal(item),
        };

    /// <summary>
    /// Starts the worker of the released runs. It keeps a run at its node for <c>upcast_and_prepare</c>, with a sleep
    /// duration for the node <c>snooze</c>, runs the job of a step and ends the run after a step, a signal or a timeout.
    /// </summary>
    private static Task<RunningApp> StartReleasedWorkerAsync() =>
        StartLoopbackHttp2AppAsync(endpoints =>
        {
            endpoints.MapPost("/bifrost/v1/bindings:evaluate", async (HttpContext http) =>
            {
                var batch = (await JsonSerializer.DeserializeAsync<BindingEvaluateBatchRequestV1>(http.Request.Body, WireOptions, http.RequestAborted))!;
                return Results.Json(
                    new BindingEvaluateBatchResponseV1
                    {
                        ProtocolVersion = "1.0",
                        Results = [.. batch.Items.Select(EvaluateReleasedBinding)],
                    },
                    WireOptions);
            });
            endpoints.MapPost("/bifrost/v1/steps:execute", async (HttpContext http) =>
            {
                var request = (await JsonSerializer.DeserializeAsync<StepExecuteRequestV1>(http.Request.Body, WireOptions, http.RequestAborted))!;
                http.Response.StatusCode = StatusCodes.Status200OK;
                http.Response.ContentType = "application/x-ndjson";
                JsonElement result = JsonSerializer.SerializeToElement(new { charged = true });
                await WriteNdjsonFrameAsync(http.Response, new StepCompletedFrameV1
                {
                    Outcome = StepAttemptOutcomeKindV1.Succeeded,
                    Result = result,
                    ResultSchemaId = "orders.work-result",
                    ResultDigest = ServerStepStore.ComputePrefixedSha256(result),
                    SpeculativeContinuation = request.ContinuationContext is { } context
                        ? new SpeculativeContinuationV1
                        {
                            ExpectedRunRevision = context.ExpectedRunRevision,
                            NextState = MakeStateEnvelope(JsonSerializer.SerializeToElement(new { stage = "charged" }, WireOptions)),
                            NextNode = null,
                            LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                        }
                        : null,
                }, http.RequestAborted);
            });
        });

    /// <summary>
    /// Builds and starts a 4.2.0 host for the released runs. The node table of the released deployment, the route of the
    /// graph with no table and the address of a deployment whose worker is gone are set before the start, as an
    /// application sets them between build and run, because the adoption runs in the start.
    /// </summary>
    private static async Task<RunningApp> StartReleasedHostAsync(
        string connectionString,
        Uri workerBaseUri,
        Action<ServerWorkflowRuntime>? beforeStart = null,
        AdoptionLogCollector? logCollector = null)
    {
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { EnvironmentName = "Development" });
        builder.Logging.ClearProviders();
        if (logCollector is not null)
        {
            builder.Logging.AddProvider(logCollector);
        }

        builder.WebHost.ConfigureKestrel(kestrel => kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2));
        builder.Services.AddBifrostServer(connectionString, opts =>
        {
            opts.UseInsecureDevelopmentDefaults();
            opts.DefaultHandlerBaseUri = workerBaseUri;
            opts.DefaultPoolCapacity = 32;
            opts.AttachPollInterval = TimeSpan.FromMilliseconds(15);
        });

        var app = builder.Build();
        app.MapBifrostServer();
        var runtime = app.Services.GetRequiredService<ServerWorkflowRuntime>();
        runtime.RegisterCompiledService(ReleasedTableDeployment, CompileReleasedTableCatalog());
        runtime.RegisterWorkflowRoute("default", ReleasedGraphDigest, ReleasedGraphFlow, 1);
        using (var closed = new TcpListener(IPAddress.Loopback, 0))
        {
            closed.Start();
            int port = ((IPEndPoint)closed.LocalEndpoint).Port;
            closed.Stop();
            app.Services.GetRequiredService<ServerHandlerEndpointRegistry>().RegisterDeployment(ReleasedTenant, "dep-gone", new Uri($"http://127.0.0.1:{port}"));
        }

        beforeStart?.Invoke(runtime);
        try
        {
            await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app);
        }
        catch
        {
            await app.DisposeAsync();
            throw;
        }

        return new RunningApp(app, new Uri(app.Urls.First()));
    }

    internal static async Task<Dictionary<string, double>> EvaluatePortableAlertSqlRulesAsync(string connectionString)
    {
        string path = FindRepoFile("docs/operations/portable-alerts.json");
        using var doc = JsonDocument.Parse(await File.ReadAllTextAsync(path));
        var results = new Dictionary<string, double>(StringComparer.Ordinal);
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(connectionString);
        var conn = connScope.Connection;
        foreach (var rule in doc.RootElement.GetProperty("rules").EnumerateArray())
        {
            if (!string.Equals(rule.GetProperty("kind").GetString(), "sql", StringComparison.Ordinal))
            {
                continue;
            }

            string id = rule.GetProperty("id").GetString()!;
            string query = rule.GetProperty("query").GetString()!;
            await using var cmd = new NpgsqlCommand(query, conn);
            object? value = await cmd.ExecuteScalarAsync();
            results[id] = Convert.ToDouble(value, System.Globalization.CultureInfo.InvariantCulture);
        }

        return results;
    }

    private static string FindRepoFile(string relativePath)
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null)
        {
            string candidate = Path.Combine(dir.FullName, relativePath);
            if (File.Exists(candidate))
            {
                return candidate;
            }

            dir = dir.Parent;
        }

        throw new FileNotFoundException($"Could not locate repository file '{relativePath}'.");
    }

    private sealed record AdoptionLogEvent(string Category, EventId EventId, int Visits, int Sleeps, int Reviews);

    private sealed class AdoptionLogCollector : ILoggerProvider
    {
        private readonly System.Collections.Concurrent.ConcurrentQueue<AdoptionLogEvent> events = new();

        internal IReadOnlyList<AdoptionLogEvent> Events => [.. this.events];

        public ILogger CreateLogger(string categoryName) => new CategoryLogger(categoryName, this.events);

        public void Dispose()
        {
        }

        private sealed class CategoryLogger(
            string category,
            System.Collections.Concurrent.ConcurrentQueue<AdoptionLogEvent> sink) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter)
            {
                if (eventId.Id != 5410)
                {
                    return;
                }

                int visits = 0;
                int sleeps = 0;
                int reviews = 0;
                if (state is IEnumerable<KeyValuePair<string, object?>> pairs)
                {
                    UpdateVisits(pairs, ref visits, ref sleeps, ref reviews);
                }

                sink.Enqueue(new AdoptionLogEvent(category, eventId, visits, sleeps, reviews));

                static void UpdateVisits(
                    IEnumerable<KeyValuePair<string, object?>> pairs,
                    ref int visits,
                    ref int sleeps,
                    ref int reviews)
                {
                    foreach (var (key, val) in pairs)
                    {
                        if (key == "Visits" && val is int v)
                        {
                            visits = v;
                        }
                        else if (key == "Sleeps" && val is int s)
                        {
                            sleeps = s;
                        }
                        else if (key == "Reviews" && val is int r)
                        {
                            reviews = r;
                        }
                    }
                }
            }
        }
    }

    private sealed record AdoptionRow(string Scope, int Revision, string Status, DateTimeOffset UpdatedAt, string Marker)
    {
        internal bool Marked => this.Marker.Length > 0;
    }
}
