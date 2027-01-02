using System.Diagnostics;
using System.Security.Cryptography;
using System.Text.Json;
using Bifrost.Client;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.RabbitMQ;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Postgres;
using Bifrost.Server;
using Npgsql;
using RabbitMQ.Client;

namespace Bifrost.Durable.Tests;

public sealed partial class ProducerTests
{
    internal static Task InterruptRouteAsync(Func<Task> whilePaused, Func<Guid, Task> afterRestore) =>
        WithQueueAsync(async (broker, source, queue, token) =>
        {
            var route = new DeliverySubscription(BrokerAddress, queue, new(source, "red", true), StallWindow);
            int accepting = 1;
            using var stop = CancellationTokenSource.CreateLinkedTokenSource(token);
            var run = route.RunAsync(WriteEffectAsync, () => Volatile.Read(ref accepting) == 1, stop.Token);
            var watch = new SubscriptionWatch(run, token);
            try
            {
                await watch.UntilAsync(() => route.Health.Ready);
                Volatile.Write(ref accepting, 0);
                await watch.UntilAsync(() => route.Health.Paused);
                var key = await SendAsync(broker, queue, token);
                await whilePaused();
                await Assert.That(await broker.MessageCountAsync(queue, token)).IsEqualTo(1u);
                Volatile.Write(ref accepting, 1);
                await watch.UntilAsync(() => route.Health.LastDelivery.HasValue);
                await afterRestore(key);
                await Assert.That(await EffectCountAsync(source, token)).IsEqualTo(1);
            }
            finally
            {
                await stop.CancelAsync();
                await run;
            }
        });
}

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [NotInParallel]
    [RequiresIncidentMcp]
    [RequiresInspectorBrowser]
    [ProducerTests.RequiresBroker]
    public async Task RehearseInterruptedRouteWithRevocationAndOperatorLoss()
    {
        RequireTool();
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        var runner = new SupervisorRunner { LoseResponse = false, EffectDecision = WorkerEffectDecision.SafeToRetry };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits());
        runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var schema = fixture.Documents.Options.DatabaseSchemaName;
        var index = new OperationsStore(fixture.Database, schema, RandomNumberGenerator.GetBytes(32));
        await index.InstallAsync(token);
        var log = new TaskLogJournal(fixture.Database, schema, "tenant-test",
            text => text.Replace("secret-marker", "[redacted]", StringComparison.Ordinal));
        await log.InstallAsync(token);
        var other = Dedicated() with { Tenant = "foreign" };
        var active = await EnqueueAsync(fixture, other);
        var (run, claim) = await ClaimIncidentRunAsync(fixture, token);
        var launch = (await fixture.Supervisor.AdvanceAsync(claim, token)).LaunchId ?? throw new InvalidOperationException("The incident must start a launch.");
        var id = WorkflowRunDocument.Key(run);
        Guid incident = default;
        await ProducerTests.InterruptRouteAsync(async () =>
        {
            await Assert.That(await fixture.ClaimAsync(other.Tenant, active)).IsNotNull();
            runner.FailWith(launch, RunCustomAction(launch), true);
            await fixture.Supervisor.AdvanceAsync(claim, token);
        }, async key =>
        {
            incident = key;
            var identity = new TaskLogIdentity(id, claim.WorkId, launch, "main", "send", 1, "worker");
            await Assert.That(await log.AppendAsync(identity, 0, $"incident={key} secret-marker", true, token)).IsTrue();
        });
        var seed = (await fixture.ReadRunAsync(run)) ?? throw new InvalidOperationException("Expected non-null value.");
        var foreign = (await SeedRunsAsync(fixture, fixture.Database, index, seed with { Run = run with { Tenant = "foreign" } }, 1)).Single();
        Guid revoked = Guid.Empty;
        var queue = Dedicated(false) with
        {
            Tenant = run.Tenant, Allows = (_, item) => item != revoked, ProvenEffectFree = _ => true,
        };
        await using var host = await QueueHostAsync(fixture, queue, true, index: index);
        var url = host.Urls.Single();
        var detail = await InBrowserAsync(url + "/bifrost#runId=" + id, """
            async page => {
              await page.locator("#bf-visits [data-failed=true]").press("Enter");
              const record = page.locator("#bf-failure").filter({hasText:"UPSTREAM_TIMEOUT"});
              await record.waitFor();
              return await record.innerText();
            }
            """);
        await Assert.That(detail).Contains(launch.ToString());
        var directory = Directory.CreateTempSubdirectory("incident-export-");
        try
        {
            var target = Path.Combine(directory.FullName, "bundle");
            var export = await ToolAsync(true, "failure-bundle", url, target, launch.ToString());
            await Assert.That(export.Exit).IsZero();
            await Assert.That((await ToolAsync(false, "verify-bundle", target)).Exit).IsZero();
            var text = await File.ReadAllTextAsync(Directory.GetFiles(target, "*.log").Single(), token);
            await Assert.That(text).Contains(incident.ToString());
            await Assert.That(text).DoesNotContain("secret-marker");
        }
        finally
        {
            directory.Delete(recursive: true);
        }

        var scope = incident.ToString("N");
        var ids = await FailuresAsync(fixture, queue, 102, scope);
        using var local = QueueHttp(host);
        var query = CommandFor(queue, "Retry") with { Scope = scope };
        var preview = await new BifrostClient(local).ManageQueueAsync(query);
        var confirm = query with { Confirmation = preview.Confirmation };
        revoked = ids[^1];
        await using var stale = fixture.Database.CreateCommand("UPDATE bifrost_allocation.intent SET revision=2 WHERE tenant=$1 AND work_id=$2");
        PgParamBuilder.For(stale.Parameters)
            .Text(queue.Tenant)
            .Uuid(ids[^2]);
        await stale.ExecuteNonQueryAsync(token);
        var start = new ProcessStartInfo("python3") { RedirectStandardOutput = true };
        start.ArgumentList.Add("-c");
        start.ArgumentList.Add("""
            import urllib.request,json,sys,time
            request=urllib.request.Request(sys.argv[1],sys.argv[2].encode(),{'Content-Type':'application/json','X-Bifrost-Command':'1'})
            with urllib.request.urlopen(request) as response:
                print(json.load(response)['pending'],flush=True)
            time.sleep(120)
            """);
        start.ArgumentList.Add(url + "/bifrost/v1/operations/queue");
        start.ArgumentList.Add(JsonSerializer.Serialize(confirm));
        using var child = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(start) ?? throw new InvalidOperationException("Expected non-null value.");
        try
        {
            await Assert.That(await child.StandardOutput.ReadLineAsync(token)).IsEqualTo("2");
        }
        finally
        {
            if (!child.HasExited) child.Kill(entireProcessTree: true);
            await child.WaitForExitAsync();
        }

        await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(host);
        await using var peer = await QueueHostAsync(fixture, queue);
        using var remote = QueueHttp(peer);
        var client = new BifrostClient(remote);
        await client.ManageQueueAsync(confirm);
        var result = await client.ManageQueueAsync(confirm);
        await Assert.That((result.Succeeded, result.Stale, result.Denied, result.Pending)).IsEqualTo((100, 1, 1, 0));
        await Assert.That(await CountJobsAsync(fixture, queue, JobSelection.Operator)).IsEqualTo(100L);
        await Assert.That(await CountJobsAsync(fixture, other, JobSelection.Leased)).IsEqualTo(1L);
        await using var effectsScope = await WorkflowConnectionScope.OpenAsync(fixture.Database, token);
        var effects = effectsScope.Connection;
        await using var create = new NpgsqlCommand("CREATE TEMP TABLE downstream(business_key uuid PRIMARY KEY)", effects);
        await create.ExecuteNonQueryAsync(token);
        await using var receipts = new NpgsqlCommand($"""
            SELECT m.work,m.successor FROM {PgIdentifier.Quote(schema)}.operator_member m
            JOIN {PgIdentifier.Quote(schema)}.operator_batch b ON b.id=m.batch WHERE b.environment=$1 AND m.result='Succeeded'
            """, effects);
        PgParamBuilder.For(receipts.Parameters).Uuid(queue.Environment);
        var successors = new Dictionary<Guid, Guid>();
        await using (var reader = await receipts.ExecuteReaderAsync(token))
        {
            while (await reader.ReadAsync(token)) successors.Add(reader.GetGuid(0), reader.GetGuid(1));
        }

        await Assert.That(successors.Keys.ToArray()).IsEquivalentTo(ids[..100]);
        var allocator = new PostgresAllocator();
        foreach (var (businessKey, successor) in successors)
        {
            await using var tx = await effects.BeginTransactionAsync(token);
            var lease = await allocator.ClaimAsync(tx, queue.Tenant, successor, TimeSpan.FromMinutes(1), token);
            await using var apply = new NpgsqlCommand("INSERT INTO downstream VALUES ($1)", effects, tx);
            PgParamBuilder.For(apply.Parameters).Uuid(businessKey);
            await apply.ExecuteNonQueryAsync(token);
            var completed = await allocator.CompleteAsync(tx, queue.Tenant, successor, (lease ?? throw new InvalidOperationException("Expected non-null value.")).LeaseId,
                new(AllocationOutcomeKind.Succeeded, "{}"), token);
            await Assert.That(completed.Status).IsEqualTo(OutcomeStatus.Applied);
            await FencedCommit.CommitOnceAsync(tx, token);
        }

        await using var count = new NpgsqlCommand("SELECT count(*) FROM downstream", effects);
        await Assert.That((long)((await count.ExecuteScalarAsync(token)) ?? throw new InvalidOperationException("Expected non-null value."))).IsEqualTo(100L);
        await Assert.That((await client.ManageQueueAsync(CommandFor(queue))).Total).IsEqualTo(2);
        await VerifyMcpViewAsync(peer.Urls.Single(), id, foreign.Id, 1, token);
    }
}
