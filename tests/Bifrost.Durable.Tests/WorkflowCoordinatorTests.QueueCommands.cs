using System.Diagnostics;
using System.Net;
using System.Security.Claims;
using System.Security.Cryptography;
using System.Text.Json;
using Bifrost.Client;
using Bifrost.Contracts.Generated;
using Bifrost.Durable.Allocation;
using Bifrost.Inspector;
using Bifrost.Postgres;
using Bifrost.Server;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private static OperatorQueuePolicy Dedicated(bool development = true) =>
        new()
        {
            Environment = Guid.NewGuid(),
            Tenant = "incident-team",
            Pool = Guid.NewGuid().ToString("N"),
            Label = development ? "Development" : "Production",
            Development = development,
            Standalone = new() { Pool = 12000, PerTenant = 12000 },
            Allows = (actor, _) => actor == "operator",
        };

    private static QueueCommandV1 CommandFor(OperatorQueuePolicy queue, string action = "Status", int revision = 1) =>
        new()
        {
            Environment = queue.Environment.ToString("D"), Action = action, Revision = revision,
            RequestId = Guid.NewGuid().ToString("D"), Reason = "API outage",
        };

    private static async Task<WebApplication> QueueHostAsync(Fixture fixture, OperatorQueuePolicy queue,
        bool inspector = false, bool readOnly = false, OperationsStore? index = null)
    {
        var store = index ?? new OperationsStore(fixture.Database, fixture.Documents.Options.DatabaseSchemaName, RandomNumberGenerator.GetBytes(32));
        await store.RegisterQueueAsync(queue);
        var builder = WebApplication.CreateBuilder(new WebApplicationOptions { EnvironmentName = "Production" });
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        if (inspector)
        {
            builder.Services.AddAuthorization();
            builder.Services.AddAuthentication();
            builder.Services.AddBifrostInspector(Compile(), options =>
            {
                options.AllowProductionHosting = true;
                options.EnableOperations = true;
            });
        }

        var host = builder.Build();
        host.Use(async (context, next) =>
        {
            var claims = new List<Claim>
            {
                new("tenant", queue.Tenant), new("sub", "operator"), new("bifrost.operations", "read"),
                new("bifrost.operations", "diagnostics"), new("bifrost.environment", queue.Environment.ToString("D")),
                new("bifrost.queue", "Status"),
            };
            if (!readOnly && !context.Request.Headers.ContainsKey("revoke"))
            {
                foreach (var action in new[] { "Pause", "Resume", "Rename", "Clear", "Retry", "Remove", "Purge" })
                    claims.Add(new("bifrost.queue", action));
            }

            context.User = new ClaimsPrincipal(new ClaimsIdentity(claims, "fixture"));
            await next(context);
        });
        if (inspector)
        {
            host.UseAuthorization();
            host.MapBifrostInspector();
        }

        host.MapBifrostOperations(store);
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(host);
        return host;
    }

    private static HttpClient QueueHttp(WebApplication app) => new() { BaseAddress = new Uri(app.Urls.Single()) };

    private static async Task<QueueResultV1> ConfirmAsync(BifrostClient client, QueueCommandV1 query)
    {
        var preview = await client.ManageQueueAsync(query);
        return await client.ManageQueueAsync(query with { Confirmation = preview.Confirmation });
    }

    private static async Task<Guid[]> FailuresAsync(Fixture fixture, OperatorQueuePolicy queue, int count, string scope = "incident")
    {
        await using var connScope = await WorkflowConnectionScope.OpenAsync(fixture.Database);
        var conn = connScope.Connection;
        await using var tx = await conn.BeginTransactionAsync();
        await new PostgresAllocator().SetGenerationAsync(tx, queue.Tenant, scope, 1);
        await using var seed = new NpgsqlCommand("""
            WITH inserted AS (
                INSERT INTO bifrost_allocation.intent(tenant,invocation_id,scope,generation,pool,operation_key,
                    request_fingerprint,payload,deadline,work_id,admitted_at,outcome_kind,revision,ever_leased)
                SELECT $1,gen_random_uuid(),$2,1,$3,gen_random_uuid()::text,sha256('x'::bytea),'{}',
                    now()+interval '1 hour',gen_random_uuid(),now(),2,1,true FROM generate_series(1,$4)
                RETURNING tenant,work_id)
            INSERT INTO bifrost_allocation.outcome(tenant,work_id,revision,outcome_kind,reason,recorded_at)
            SELECT tenant,work_id,1,2,'API outage',now() FROM inserted RETURNING work_id
            """, conn, tx);
        PgParamBuilder.For(seed.Parameters)
            .Text(queue.Tenant)
            .Text(scope)
            .Text(queue.Pool)
            .Int(count);
        var ids = new List<Guid>();
        await using (var rows = await seed.ExecuteReaderAsync())
            while (await rows.ReadAsync()) ids.Add(rows.GetGuid(0));
        await FencedCommit.CommitOnceAsync(tx);
        return ids.Order().ToArray();
    }

    private enum JobSelection
    {
        Failed,
        Operator,
        Leased,
        Recheck,
        Succeeded,
        LiveLease,
        Unchanged,
        Cleared,
    }

    private static async Task<long> CountJobsAsync(Fixture fixture, OperatorQueuePolicy queue, JobSelection selection)
    {
        const string Count = "SELECT count(*) FROM bifrost_allocation.intent WHERE pool=$1 AND ";
        string sql = selection switch
        {
            JobSelection.Failed => Count + "outcome_kind=2",
            JobSelection.Operator => Count + "operation_key LIKE 'operator-%'",
            JobSelection.Leased => Count + "lease_id IS NOT NULL",
            JobSelection.Recheck => Count + "external_recheck_at IS NOT NULL",
            JobSelection.Succeeded => Count + "outcome_kind=1",
            JobSelection.LiveLease => Count + "lease_expires_at > clock_timestamp() AND outcome_kind IS NULL",
            JobSelection.Unchanged => Count + "revision=0",
            JobSelection.Cleared => Count + "outcome_kind=3",
            _ => throw new ArgumentOutOfRangeException(nameof(selection)),
        };
        await using var check = fixture.Database.CreateCommand(sql);
        PgParamBuilder.For(check.Parameters).Text(queue.Pool);
        return (long)((await check.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
    }

    /// <summary>Each bulk queue needs its own generation row because every decision locks the tenant and scope.</summary>
    private static OperatorQueuePolicy BulkQueue()
    {
        var queue = Dedicated();
        return queue with { Tenant = $"incident-team-{queue.Environment:N}" };
    }

    [Test]
    [Property("Consumer", "307")]
    public async Task BulkClearPreservesAudit()
    {
        await using var fixture = await Fixture.StartAsync();
        var queue = BulkQueue();
        await using var host = await QueueHostAsync(fixture, queue);
        using var http = QueueHttp(host);
        var client = new BifrostClient(http);
        await FailuresAsync(fixture, queue, 10000);
        await FailuresAsync(fixture, queue, 1, "other");
        var query = CommandFor(queue, "Clear") with { Scope = "incident" };
        var preview = await client.ManageQueueAsync(query);
        await Assert.That(preview.Total).IsEqualTo(10000);
        await FailuresAsync(fixture, queue, 1);
        var confirm = query with { Confirmation = preview.Confirmation };
        await Assert.ThrowsAsync<HttpRequestException>(() => client.ManageQueueAsync(confirm with { Scope = "other" }));
        for (int i = 0; i < 100; i++) await client.ManageQueueAsync(confirm);
        await Assert.That((await client.ManageQueueAsync(confirm)).Succeeded).IsEqualTo(10000);
        await Assert.That((await client.ManageQueueAsync(CommandFor(queue))).Total).IsEqualTo(2);
        await Assert.That(await CountJobsAsync(fixture, queue, JobSelection.Failed)).IsEqualTo(10002L);
    }

    [Test]
    [Property("Consumer", "308")]
    public async Task BulkRetryResumesAfterCrash()
    {
        await using var fixture = await Fixture.StartAsync();
        var queue = BulkQueue();
        var ids = await FailuresAsync(fixture, queue, 10000);
        var allowed = ids.Take(5000).ToHashSet();
        var denied = ids.Skip(5000).Take(2000).ToHashSet();
        queue = queue with { Allows = (_, id) => !denied.Contains(id), ProvenEffectFree = allowed.Contains };
        await using var host = await QueueHostAsync(fixture, queue);
        await using var peer = await QueueHostAsync(fixture, queue);
        using var http = QueueHttp(host);
        var client = new BifrostClient(http);
        var query = CommandFor(queue, "Retry");
        var confirm = query with { Confirmation = (await client.ManageQueueAsync(query)).Confirmation };
        await using var change = fixture.Database.CreateCommand("UPDATE bifrost_allocation.intent SET revision=2 WHERE tenant=$1 AND work_id=ANY($2)");
        PgParamBuilder.For(change.Parameters).Text(queue.Tenant);
        PgParamBuilder.For(change.Parameters).Array(NpgsqlDbType.Uuid, PooledUnnestColumn<Guid>.WrapBorrowed(ids[^1000..]));
        await change.ExecuteNonQueryAsync();
        http.DefaultRequestHeaders.Add("revoke", "1");
        await Assert.ThrowsAsync<HttpRequestException>(() => client.ManageQueueAsync(confirm));
        var start = new ProcessStartInfo("python3") { RedirectStandardOutput = true };
        start.ArgumentList.Add("-c");
        start.ArgumentList.Add("""
            import urllib.request,json,sys,time
            request=urllib.request.Request(sys.argv[1],sys.argv[2].encode(),{'Content-Type':'application/json','X-Bifrost-Command':'1'})
            for i in range(50):
                with urllib.request.urlopen(request) as response:
                    result=json.load(response)
            print(result['pending'],flush=True)
            time.sleep(60)
            """);
        start.ArgumentList.Add(host.Urls.Single() + "/bifrost/v1/operations/queue");
        start.ArgumentList.Add(JsonSerializer.Serialize(confirm));
        using var child = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(start) ?? throw new InvalidOperationException("Expected non-null value.");
        try
        {
            await Assert.That(await child.StandardOutput.ReadLineAsync().WaitAsync(TestTiming.Deadline(TimeSpan.FromMinutes(2)))).IsEqualTo("5000");
        }
        finally
        {
            if (!child.HasExited) child.Kill(entireProcessTree: true);
            await child.WaitForExitAsync();
        }

        await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(host);
        using var remote = QueueHttp(peer);
        var resumed = new BifrostClient(remote);
        for (int i = 0; i < 50; i++) await resumed.ManageQueueAsync(confirm);
        var result = await resumed.ManageQueueAsync(confirm);
        await Assert.That((result.Succeeded, result.Denied, result.Stale, result.UnsafeCount, result.Pending))
            .IsEqualTo((5000, 2000, 1000, 2000, 0));
        await Assert.That(await CountJobsAsync(fixture, queue, JobSelection.Operator)).IsEqualTo(5000L);
    }
}
