using System.Data;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Wolverine;
using Wolverine.Runtime;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private const string StagedChild = "BIFROST_STAGED_START_CHILD";

    [Test]
    public async Task StagedAdmissionCommitsAtomicallyWithBusinessDataAndWakesOnlyAfterCommit()
    {
        var handle = RunHandle(Compile());
        var tenant = Guid.NewGuid().ToString("N");
        var policy = new ProducerPolicy();
        await using var fixture = await Fixture.StartAsync(listen: true);
        var client = NewProducer(fixture.Coordinator, tenant, policy);
        await using var scope = fixture.OpenEffectScope();
        var runs = RunClient(scope.ServiceProvider, tenant);
        var table = PgIdentifier.Qualify(fixture.OwnedSchema + "doc", "invoice_payment");
        await fixture.ExecuteEffectFixtureSqlAsync($"CREATE TABLE {table}(invoice text PRIMARY KEY)");
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(fixture.Database);
        var connection = connectionScope.Connection;
        await using (var rollback = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted))
        {
            var first = await StagePaymentAsync(rollback);
            await Assert.ThrowsAsync<InvalidOperationException>(() => first.AfterCommitAsync());
            await Assert.That(await runs.GetRunAsync(handle, first.Id)).IsNull();
            await Assert.That(await PaymentCountAsync()).IsEqualTo(0L);
            await rollback.RollbackAsync();
            await Assert.That(await runs.GetRunAsync(handle, first.Id)).IsNull();
            await Assert.That(await PaymentCountAsync()).IsEqualTo(0L);
        }

        await using var commit = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted);
        var accepted = await StagePaymentAsync(commit);
        await Assert.That(await runs.GetRunAsync(handle, accepted.Id)).IsNull();
        await Assert.That(await PaymentCountAsync()).IsEqualTo(0L);
        await FencedCommit.CommitOnceAsync(commit);
        await Assert.That(await PaymentCountAsync()).IsEqualTo(1L);
        await Assert.That(await runs.GetRunAsync(handle, accepted.Id)).IsNotNull();
        await accepted.AfterCommitAsync();
        await accepted.AfterCommitAsync();
        await AssertDeliveredOnceAsync(fixture, accepted.Receipt);

        await using var retry = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted);
        policy.Allowed = false;
        var denied = (StagedWorkflowStart<int>.Rejected)await client.StageStartAsync(handle, 42, "invoice", retry);
        await Assert.That(denied.Reason).IsEqualTo(JobStartFailure.Forbidden);
        await Assert.That(denied.GetType().GetMethod("AfterCommitAsync")).IsNull();
        policy.Allowed = true;
        var repeated = (StagedWorkflowStart<int>.Accepted)await client.StageStartAsync(handle, 42, "invoice", retry);
        await Assert.That(repeated.Replayed).IsTrue();
        await Assert.That(repeated.Receipt).IsEqualTo(accepted.Receipt);
        await Assert.That(repeated.Id).IsEqualTo(accepted.Id);
        var conflict = (StagedWorkflowStart<int>.Rejected)await client.StageStartAsync(handle, 43, "invoice", retry);
        await Assert.That(conflict.Reason).IsEqualTo(JobStartFailure.Conflict);
        await FencedCommit.CommitOnceAsync(retry);
        await repeated.AfterCommitAsync();
        await AssertDeliveredOnceAsync(fixture, accepted.Receipt);

        async Task<StagedWorkflowStart<int>.Accepted> StagePaymentAsync(NpgsqlTransaction transaction)
        {
            var staged = (StagedWorkflowStart<int>.Accepted)await client.StageStartAsync(handle, 42, "invoice", transaction);
            await Assert.That(staged.Replayed).IsFalse();
            await using var insert = new NpgsqlCommand($"INSERT INTO {table} VALUES ($1)", connection, transaction);
            PgParamBuilder.For(insert.Parameters).Text(staged.Id.Value);
            await insert.ExecuteNonQueryAsync();
            return staged;
        }

        async Task<long> PaymentCountAsync() =>
            (long)((await fixture.ExecuteEffectFixtureSqlAsync($"SELECT count(*) FROM {table}")) ?? throw new InvalidOperationException("Expected non-null value."));
    }

    [Test]
    public async Task StagedAdmissionReconcilesALostCommitReplyWithTheAuthorizedKey()
    {
        var tenant = Guid.NewGuid().ToString("N");
        var handle = RunHandle(Compile());
        await using var fixture = await Fixture.StartAsync();
        var services = fixture.Services;
        var database = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable(ConnectionVariable));
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(30)));
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var marker = Guid.NewGuid();
        var cut = new DropCommitReply(marker);
        var relay = cut.RelayAsync(listener, database.Host ?? throw new InvalidOperationException("Expected non-null value."), database.Port, timeout.Token);
        database.Host = IPAddress.Loopback.ToString();
        database.Port = ((IPEndPoint)listener.LocalEndpoint).Port;
        database.Pooling = false;
        await using var proxied = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        var transactions = new WorkflowTransactions(proxied, fixture.Documents, services,
            NullLogger<WorkflowTransactions>.Instance);
        var coordinator = new DurableCoordinator(transactions, services.GetRequiredService<PostgresAllocator>(),
            services.GetRequiredService<WorkflowActivationCatalog>(), services.GetRequiredService<DurableDispatchRoutes>());
        var policy = new ProducerPolicy();
        var caller = NewProducer(coordinator, tenant, policy);
        var table = PgIdentifier.Qualify(fixture.OwnedSchema + "doc", "invoice_payment");
        await fixture.ExecuteEffectFixtureSqlAsync($"CREATE TABLE {table}(invoice text PRIMARY KEY, locator text)");
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(proxied, timeout.Token);
        var connection = connectionScope.Connection;
        await using var transaction = await connection.BeginTransactionAsync(timeout.Token);
        var staged = (StagedWorkflowStart<int>.Accepted)await caller.StageStartAsync(handle, 42, "invoice", transaction, timeout.Token);
        await using var payment = new NpgsqlCommand($"INSERT INTO {table} VALUES ('invoice', $1)", connection, transaction);
        PgParamBuilder.For(payment.Parameters).Text(staged.Id.Value);
        await payment.ExecuteNonQueryAsync(timeout.Token);
        await cut.ReachAsync(new TransactionCheckpoint(ExecutionTransaction.Resume, TransactionMoment.BeforeCommit, marker.ToString("N")));
        await Assert.ThrowsAsync<NpgsqlException>(() => FencedCommit.CommitOnceAsync(transaction, timeout.Token));
        await relay;

        var locator = await fixture.ExecuteEffectFixtureSqlAsync($"SELECT locator FROM {table} WHERE invoice = 'invoice'");
        await Assert.That((string?)locator).IsEqualTo(staged.Id.Value);
        var fresh = NewProducer(fixture.Coordinator, tenant, policy);
        policy.Allowed = false;
        var denied = (WorkflowStartResult.Rejected)await fresh.StartWorkflowAsync(handle, 42, "invoice");
        await Assert.That(denied.Reason).IsEqualTo(JobStartFailure.Forbidden);
        policy.Allowed = true;
        var replay = (WorkflowStartResult.Accepted)await fresh.StartWorkflowAsync(handle, 42, "invoice");
        await Assert.That(replay.Replayed).IsTrue();
        await Assert.That(replay.Receipt).IsEqualTo(staged.Receipt);
        long runCount = (long)((await fixture.ExecuteEffectFixtureSqlAsync(
            "SELECT count(*) FROM bifrost_server.workflow_run WHERE service_schema = $1",
            fixture.Documents.SchemaName)) ?? throw new InvalidOperationException("Expected non-null value."));
        await Assert.That(runCount).IsEqualTo(1L);
        await Assert.That(await SqlDeliveryAndEmissionStore.CountDeliveriesAsync(fixture.Documents)).IsEqualTo(1);
    }

    [Test]
    public async Task StagedAdmissionSurvivesProcessDeathBetweenCommitAndWake()
    {
        if (Environment.GetEnvironmentVariable(StagedChild) is { } childSchema)
        {
            await using var producer = await StagedHostAsync(childSchema, Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value."));
            var caller = NewProducer(producer.Coordinator, childSchema, new ProducerPolicy());
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(producer.Database);
            var connection = connectionScope.Connection;
            await using var transaction = await connection.BeginTransactionAsync();
            var staged = (StagedWorkflowStart<int>.Accepted)await caller.StageStartAsync(RunHandle(Compile()), 42, "invoice", transaction);
            await FencedCommit.CommitOnceAsync(transaction);
            using var diagnostics = Console.OpenStandardError();
            diagnostics.Write(Encoding.UTF8.GetBytes($"COMMITTED {childSchema} {staged.Id.Value}\n"));
            diagnostics.Flush();
            using var self = Process.GetCurrentProcess();
            self.Kill();
            self.WaitForExit();
            throw new InvalidOperationException("The child survived the crash point.");
        }

        var schema = "s" + Guid.NewGuid().ToString("N");
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(CancellationToken.None);
        var start = new ProcessStartInfo("dotnet") { RedirectStandardOutput = true, RedirectStandardError = true, UseShellExecute = false };
        start.ArgumentList.Add(typeof(WorkflowCoordinatorTests).Assembly.Location);
        start.ArgumentList.Add("--treenode-filter");
        start.ArgumentList.Add("/*/*/WorkflowCoordinatorTests/StagedAdmissionSurvivesProcessDeathBetweenCommitAndWake");
        start.Environment[StagedChild] = schema;
        start.Environment[ConnectionVariable] = database.ConnectionString;
        using var child = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(start) ?? throw new InvalidOperationException("Expected non-null value.");
        var output = child.StandardOutput.ReadToEndAsync();
        var errors = child.StandardError.ReadToEndAsync();
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(90)));
        try
        {
            await child.WaitForExitAsync(timeout.Token);
        }
        finally
        {
            if (!child.HasExited)
            {
                child.Kill(entireProcessTree: true);
                await child.WaitForExitAsync();
            }
        }

        var log = await output + await errors;
        await Assert.That(child.ExitCode).IsNotEqualTo(0);
        await Assert.That(log.Contains($"COMMITTED {schema} ", StringComparison.Ordinal)).IsTrue().Because(log);
        await using var restarted = await StagedHostAsync(schema, database.ConnectionString);
        await using var scope = restarted.OpenEffectScope();
        var runs = RunClient(scope.ServiceProvider, schema);
        var replay = (WorkflowStartResult<int>.Accepted)await runs.StartAsync(RunHandle(Compile()), 42, "invoice");
        await Assert.That(replay.Replayed).IsTrue();
        await Assert.That(log.Contains($"COMMITTED {schema} {replay.Run.Id.Value}", StringComparison.Ordinal)).IsTrue();
        await AssertDeliveredOnceAsync(restarted, replay.Receipt);
    }

    [Test]
    public async Task StagedAdmissionLeavesAutomaticCommitAndWakeToTheOrdinaryStart()
    {
        await using var fixture = await Fixture.StartAsync(listen: true);
        await using var scope = fixture.OpenEffectScope();
        var runs = RunClient(scope.ServiceProvider, Guid.NewGuid().ToString("N"));
        var start = (WorkflowStartResult<int>.Accepted)await runs.StartAsync(RunHandle(Compile()), 42, "invoice");
        await Assert.That(start.Replayed).IsFalse();
        await AssertDeliveredOnceAsync(fixture, start.Receipt);
    }

    /// <summary>
    /// A start in the transaction of the caller reads a bounded part of <c>workflow_run</c> on a store with many runs of the
    /// same workflow and no statistics (#657). The first start plans on the empty store, as on a new host.
    /// </summary>
    /// <returns>A task that completes when the test ends.</returns>
    [Test]
    public async Task StagedAdmissionReadsFewRunsOnAStoreWithManyRunsAndNoStatistics()
    {
        const string Counts = """
            SELECT COALESCE(sum(pg_stat_get_xact_numscans(c.oid)) FILTER (WHERE c.relkind = 'r' OR c.relname = 'workflow_run_by_workflow_idx'), 0)::bigint,
                   COALESCE(sum(pg_stat_get_xact_blocks_fetched(c.oid)), 0)::bigint
            FROM pg_class AS c
            WHERE c.oid = 'bifrost_server.workflow_run'::regclass
               OR c.oid IN (SELECT i.indexrelid FROM pg_index AS i WHERE i.indrelid = 'bifrost_server.workflow_run'::regclass)
            """;
        await using var database = await CountDatabase.CreateAsync();
        await using var fixture = await Fixture.StartAsync(connectionString: database.ConnectionString);
        var handle = RunHandle(Compile());
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(fixture.Database);
        var connection = connectionScope.Connection;
        await using (var settings = new NpgsqlCommand("ALTER TABLE bifrost_server.workflow_run SET (autovacuum_enabled = false)", connection))
        {
            await settings.ExecuteNonQueryAsync();
        }

        await StageAsync("tenant-one");
        await using (var load = new NpgsqlCommand(
            """
            INSERT INTO bifrost_server.workflow_run
                (tenant, workflow_name, workflow_version, scope, run_id, deployment_id, graph_digest, generation, revision, status, service_schema, run_origin)
            SELECT r.tenant, r.workflow_name, r.workflow_version, 'load-' || g, gen_random_uuid(), r.deployment_id, r.graph_digest, 1, 1, 'Completed',
                   r.service_schema, (r.run_origin::jsonb || jsonb_build_object('d', gen_random_uuid()))::text
            FROM (SELECT * FROM bifrost_server.workflow_run LIMIT 1) AS r
            CROSS JOIN generate_series(1, 5000) AS g
            """,
            connection))
        {
            await Assert.That(await load.ExecuteNonQueryAsync()).IsEqualTo(5000);
        }

        (long scans, long blocks) = await StageAsync("tenant-two");

        await Assert.That(scans).IsEqualTo(0L).Because("a start scans neither the table nor the index of the workflow version");
        await Assert.That(blocks).IsLessThanOrEqualTo(60L);

        async Task<(long Scans, long Blocks)> StageAsync(string tenant)
        {
            var client = NewProducer(fixture.Coordinator, tenant, new ProducerPolicy());
            await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted);
            (long scansBefore, long blocksBefore) = await ReadCountsAsync(transaction);
            var staged = (StagedWorkflowStart<int>.Accepted)await client.StageStartAsync(handle, 42, "invoice", transaction);
            await Assert.That(staged.Replayed).IsFalse();
            (long scansAfter, long blocksAfter) = await ReadCountsAsync(transaction);
            await FencedCommit.CommitOnceAsync(transaction);
            return (scansAfter - scansBefore, blocksAfter - blocksBefore);
        }

        async Task<(long Scans, long Blocks)> ReadCountsAsync(NpgsqlTransaction transaction)
        {
            await using var command = new NpgsqlCommand(Counts, connection, transaction);
            await using var reader = await command.ExecuteReaderAsync();
            await reader.ReadAsync();
            return (reader.GetInt64(0), reader.GetInt64(1));
        }
    }

    private static Task<Fixture> StagedHostAsync(string schema, string connection) =>
        Fixture.StartAsync(listen: true, providerSchema: schema, connectionString: connection,
            configureHost: options => options.Durability.Mode = DurabilityMode.Solo);

    private static DurableWorkflowClient NewProducer(DurableCoordinator coordinator, string tenant, ProducerPolicy policy) =>
        new(coordinator, policy, new RemoteJobPrincipal { TenantId = tenant, ActorId = "author" }, JsonSerializerOptions.Web);

    private static async Task AssertDeliveredOnceAsync(Fixture fixture, WorkflowStartReceipt receipt)
    {
        var invocation = receipt.FirstInvocation ?? throw new InvalidOperationException("Expected non-null value.");
        var identity = new WorkflowRunIdentity(receipt.Tenant, receipt.Scope, receipt.Generation, new(receipt.Workflow, receipt.Version), receipt.GraphDigest) { ActivationId = receipt.ActivationId };
        await fixture.WaitForAsync("staged admission", async () => (await fixture.ReadRunAsync(identity))?.CurrentInvocation);
        var run = (await fixture.ReadRunAsync(identity)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(run.CurrentInvocation).IsEqualTo(invocation);
        await Assert.That(await SqlDeliveryAndEmissionStore.CountDeliveriesAsync(fixture.Documents)).IsEqualTo(1);
        long runs = (long)((await fixture.ExecuteEffectFixtureSqlAsync(
            "SELECT count(*) FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2",
            receipt.Tenant,
            receipt.Scope)) ?? throw new InvalidOperationException("Expected non-null value."));
        await Assert.That(runs).IsEqualTo(1L);
        long pending = (long)((await fixture.ExecuteEffectFixtureSqlAsync(
            "SELECT (SELECT count(*) FROM bifrost_server.workflow_queue WHERE tenant = $1 AND scope = $2) + (SELECT count(*) FROM bifrost_server.workflow_slot WHERE tenant = $1 AND scope = $2)",
            receipt.Tenant,
            receipt.Scope)) ?? throw new InvalidOperationException("Expected non-null value."));
        await Assert.That(pending).IsEqualTo(1L);
    }
}
