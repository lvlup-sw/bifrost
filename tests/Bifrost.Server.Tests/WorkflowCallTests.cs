using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using Bifrost.Client;
using Bifrost.Contracts.Generated;
using Bifrost.Postgres;
using Bifrost.Server.Sdk;
using Npgsql;

namespace Bifrost.Server.Tests;

[Bifrost.Conventions.LockWaitTimingControl]
public sealed partial class ServerRemediationClustersTests
{
    // The server is still waiting for our lock. Release it to exercise the commit guard.
    [Test]
    [Property("Consumer", "156")]
    public async Task WireDeadlineBoundsCall()
    {
        await WithCallsAsync(async (db, client, wire, start) =>
        {
            var blocked = start with { Scope = "blocked" };
            await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString);
            var connection = connectionScope.Connection;
            await using (var transaction = await connection.BeginTransactionAsync())
            {
                await using var hold = new NpgsqlCommand("LOCK TABLE bifrost_server.workflow_run IN SHARE MODE", connection, transaction);
                await hold.ExecuteNonQueryAsync();
                var bound = new WorkflowCallPolicy(DateTimeOffset.UtcNow.AddSeconds(2));
                var attempt = client.StartWorkflowAsync(blocked, bound);
                await using var waits = new NpgsqlCommand("""
                    SELECT count(*) FROM pg_locks WHERE relation='bifrost_server.workflow_run'::regclass
                        AND NOT granted AND mode='RowExclusiveLock'
                    """, connection, transaction);
                while ((long)(await waits.ExecuteScalarAsync())! == 0 && !attempt.IsCompleted)
                {
                    await Task.Delay(10);
                }

                await Assert.That(attempt.IsCompleted).IsFalse();
                try
                {
                    await attempt;
                    throw new InvalidOperationException("A blocked start outlived its deadline.");
                }
                catch (TimeoutException)
                {
                }

                await transaction.RollbackAsync();
                await Assert.That(wire.Deadlines.Single()).IsEqualTo(bound.DeadlineUtc);
            }

            wire.StallResponse = true;
            var later = new WorkflowCallPolicy(DateTimeOffset.UtcNow.AddSeconds(2));
            await Assert.ThrowsAsync<TimeoutException>(() => client.StartWorkflowAsync(start, later));
            await Assert.That(wire.Deadlines.Last()).IsEqualTo(later.DeadlineUtc);
            await Assert.That(wire.Committed).IsEqualTo(1);
            var query = await client.QueryWorkflowAsync(start.WorkflowName, 1, start.Scope);
            await Assert.That(query).IsNotNull();
            await Assert.That(await client.QueryWorkflowAsync(start.WorkflowName, 1, blocked.Scope)).IsNull();
            wire.StallConnection = true;
            wire.StallResponse = false;
            await Assert.ThrowsAsync<TimeoutException>(() => client.StartWorkflowAsync(blocked,
                new WorkflowCallPolicy(DateTimeOffset.UtcNow.AddMilliseconds(150))));
            await Assert.ThrowsAsync<TimeoutException>(() => client.StartWorkflowAsync(blocked, later));
            await Assert.That(wire.Deadlines.Count).IsEqualTo(3);
            await Assert.That(await client.QueryWorkflowAsync(start.WorkflowName, 1, blocked.Scope)).IsNull();
        });
    }

    [Test]
    [Property("Consumer", "293")]
    public async Task StartTimeoutReplaysIdentity()
    {
        await WithCallsAsync(async (db, client, wire, start) =>
        {
            wire.Lost = 2;
            var policy = new WorkflowCallPolicy(DateTimeOffset.UtcNow.AddSeconds(15))
            {
                InitialBackoff = TimeSpan.FromMilliseconds(20),
                MaximumBackoff = TimeSpan.FromMilliseconds(30),
            };
            var result = await client.StartWorkflowAsync(start, policy);
            await Assert.That(wire.Committed).IsEqualTo(3);
            await Assert.That(wire.Bodies.Distinct().Count()).IsEqualTo(1);
            await Assert.That(wire.Deadlines.Distinct().Single()).IsEqualTo(policy.DeadlineUtc);
            await Assert.That(((await client.QueryWorkflowAsync(start.WorkflowName, 1, start.Scope)) ?? throw new InvalidOperationException("Expected non-null value.")).RunId).IsEqualTo(result.RunId);
            var conflict = await Assert.ThrowsAsync<HttpRequestException>(() => client.StartWorkflowAsync(
                start with { InitialState = MakeEnvelope("orders.state", 1, MakePayload(new { paid = true })) }, policy));
            await Assert.That(conflict!.StatusCode).IsEqualTo(HttpStatusCode.Conflict);
            wire.Lost = int.MaxValue;
            await Assert.ThrowsAsync<HttpRequestException>(() => client.StartWorkflowAsync(start, policy));
            await Assert.That(wire.Committed).IsEqualTo(6);
            await Assert.That(wire.Deadlines.Count).IsEqualTo(7);
            await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString);
            var connection = connectionScope.Connection;
            await using var count = new NpgsqlCommand("SELECT count(*) FROM bifrost_server.workflow_run", connection);
            await Assert.That((long)((await count.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."))).IsEqualTo(1L);
        });
    }

    private static async Task WithCallsAsync(Func<PrivateDb, BifrostClient, ReplyLoss, ClientWorkflowStart, Task> test)
    {
        var connectionString = GetBaseConnectionString();
        Skip.When(connectionString is null, "Requires disposable PostgreSQL.");
        await using var db = await CreatePrivateDatabaseAsync(TestValue.Required(connectionString));
        var json = BuildSingleStepCompiledService("calls-flow").PortableJson;
        await using var worker = await StartSdkWorkerAsync("calls-worker", registry =>
            registry.AddPortableServiceJson(json).AddWorkflowEvaluator("calls-flow", 1, "orders.state", 1, (item, _) =>
                ValueTask.FromResult(new BindingEvaluateResultV1
                {
                    ItemId = item.ItemId, Succeeded = true,
                    Continuation = new SpeculativeContinuationV1
                    {
                        ExpectedRunRevision = 0,
                        NextState = item.CurrentState ?? throw new InvalidOperationException("Expected non-null value."),
                        NextNode = "step-1",
                        LoopIterations = new Dictionary<string, int>(StringComparer.Ordinal),
                    },
                })));
        await using var server = await StartServerHostAsync(db.ConnectionString);
        using var admin = CreateHttp2Client(server.BaseUri, "tenant-calls");
        using var registration = await admin.PostAsync("bifrost/v1/deployments",
            JsonContent(new ServerRegisterDeploymentRequest { DeploymentId = "calls-v1", BaseUri = worker.BaseUri }));
        registration.EnsureSuccessStatusCode();
        using var wire = new ReplyLoss { InnerHandler = new SocketsHttpHandler() };
        using var http = new HttpClient(wire)
        {
            BaseAddress = server.BaseUri,
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };
        http.DefaultRequestHeaders.Add("X-Bifrost-Tenant", "tenant-calls");
        await test(db, new BifrostClient(http), wire, new ClientWorkflowStart("calls-flow", 1, "a/b",
            MakeEnvelope("orders.state", 1, MakePayload(new { paid = false })), "start-key"));
    }

    private sealed class ReplyLoss : DelegatingHandler
    {
        internal bool StallConnection { get; set; }

        internal bool StallResponse { get; set; }

        internal int Lost { get; set; }

        internal int Committed { get; private set; }

        internal List<DateTimeOffset> Deadlines { get; } = [];

        internal List<string> Bodies { get; } = [];

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (request.Method != HttpMethod.Post)
            {
                return await base.SendAsync(request, cancellationToken);
            }

            this.Deadlines.Add(DateTimeOffset.Parse(request.Headers.GetValues("Bifrost-Call-Deadline").Single(), CultureInfo.InvariantCulture));
            this.Bodies.Add(Convert.ToHexString(SHA256.HashData(await (request.Content ?? throw new InvalidOperationException("Expected non-null value.")).ReadAsByteArrayAsync(cancellationToken))));
            if (this.StallConnection)
            {
                await Bifrost.Tests.Shared.DeterministicLatch.WaitUntilCanceledAsync(cancellationToken);
            }

            var response = await base.SendAsync(request, cancellationToken);
            if (response.IsSuccessStatusCode)
            {
                this.Committed++;
                if (this.StallResponse || this.Lost-- > 0)
                {
                    await HandleWaitUntilCanceledAsync(cancellationToken, response);
                }
            }

            return response;

            async ValueTask HandleWaitUntilCanceledAsync(CancellationToken cancellationToken, HttpResponseMessage response)
            {
                response.Dispose();
                if (this.StallResponse)
                {
                    await Bifrost.Tests.Shared.DeterministicLatch.WaitUntilCanceledAsync(cancellationToken);
                }

                throw new HttpRequestException(HttpRequestError.ResponseEnded, "Simulated reply loss.");
            }
        }
    }
}
