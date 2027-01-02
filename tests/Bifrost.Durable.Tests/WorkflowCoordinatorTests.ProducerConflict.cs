using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;

using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Property("Consumer", "364")]
    public async Task StreamConflictIsVisible()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        const string tenant = "stream-test";
        var compiled = Compile();
        var declared = compiled.Coordinator.Workflows.First();
        var handle = new WorkflowHandle<int>(compiled.Coordinator.Header.ServiceKey, declared.Key.Name, declared.Key.Version, declared.StateSchema);
        await using var fixture = await Fixture.StartAsync(connectionString: database.ConnectionString, service: compiled, configureProducer: services =>
        {
            services.AddSingleton<IDurableWorkflowStartPolicy>(new ProducerPolicy());
            services.AddScoped(_ => new RemoteJobPrincipal { TenantId = tenant, ActorId = "producer" });
            services.AddDurableWorkflowStarts(JsonSerializerOptions.Web);
        });
        var store = await ModuleStoreAsync(fixture.Database, tenant);
        var stream = Guid.NewGuid();
        await using (var create = fixture.Database.CreateCommand("""
            CREATE TABLE application_stream (stream uuid NOT NULL, version bigint NOT NULL, revision integer NOT NULL,
                PRIMARY KEY (stream, version))
            """))
        {
            await create.ExecuteNonQueryAsync();
        }

        await using (var initial = fixture.Database.CreateCommand("INSERT INTO application_stream VALUES ($1, 1, -1)"))
        {
            PgParamBuilder.For(initial.Parameters).Uuid(stream);
            await initial.ExecuteNonQueryAsync();
        }

        var builder = WebApplication.CreateBuilder();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        await using var host = builder.Build();
        var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entering = 0;
        host.MapPost("/commands/{index:int}", async (int index) =>
        {
            try
            {
                return Results.Json(await SubmitAsync(index));
            }
            catch (Exception error) when (error is VersionConflict or PostgresException { SqlState: PostgresErrorCodes.UniqueViolation })
            {
                return Results.Conflict();
            }
        });

        async Task<WorkflowStartReceipt?> SubmitAsync(int index)
        {
            await using var scope = fixture.OpenEffectScope();
            var client = scope.ServiceProvider.GetRequiredService<DurableWorkflowClient>();
            WorkflowStartReceipt? receipt = null;
            await store.ExecuteAsync(tenant, Guid.NewGuid(), async session =>
            {
                if (Interlocked.Increment(ref entering) == 2)
                {
                    ready.TrySetResult();
                }

                await ready.Task.WaitAsync(TimeSpan.FromSeconds(15));
                if (!await session.TryAppendAsync(stream, 1, ReadVersionAsync, AppendAsync))
                {
                    throw new VersionConflict();
                }

                async Task<long> ReadVersionAsync(NpgsqlTransaction transaction, CancellationToken token)
                {
                    await using var read = new NpgsqlCommand(
                        "SELECT coalesce(max(version), 0) FROM application_stream WHERE stream = $1", transaction.Connection, transaction);
                    PgParamBuilder.For(read.Parameters).Uuid(stream);
                    return (long)((await read.ExecuteScalarAsync(token)) ?? throw new InvalidOperationException("Expected non-null value."));
                }

                async Task AppendAsync(NpgsqlTransaction transaction, CancellationToken token)
                {
                    await using var write = new NpgsqlCommand(
                        "INSERT INTO application_stream VALUES ($1, 2, $2)", transaction.Connection, transaction);
                    PgParamBuilder.For(write.Parameters)
                        .Uuid(stream)
                        .Int(index);
                    await write.ExecuteNonQueryAsync(token);
                }

                await session.StageWorkflowAsync(async transaction =>
                {
                    var submitted = await client.StartWorkflowAsync(handle, index + 31, $"command-{index}", transaction);
                    receipt = ((WorkflowStartResult.Accepted)submitted.Result).Receipt;
                    return submitted.Commit;
                });
            });
            return receipt;
        }

        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(host);
        using var http = new HttpClient { BaseAddress = new Uri(host.Urls.Single()) };
        var responses = await Task.WhenAll(Enumerable.Range(0, 2).Select(i =>
            http.PostAsync(new Uri($"/commands/{i}", UriKind.Relative), null)));
        using var first = responses[0];
        using var second = responses[1];
        var winner = first.IsSuccessStatusCode ? 0 : 1;
        await Assert.That(responses[winner].StatusCode).IsEqualTo(HttpStatusCode.OK);
        await Assert.That(responses[1 - winner].StatusCode).IsEqualTo(HttpStatusCode.Conflict);
        var receipt = await responses[winner].Content.ReadFromJsonAsync<WorkflowStartReceipt>();
        await Assert.That(TestValue.Required(receipt).FirstInvocation).IsNotNull();
        var identity = new WorkflowRunIdentity(receipt.Tenant, receipt.Scope, receipt.Generation, new(receipt.Workflow, receipt.Version), receipt.GraphDigest) { ActivationId = receipt.ActivationId };
        var single = (await fixture.ReadRunAsync(identity)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(single.FirstInvocation).IsEqualTo(receipt.FirstInvocation);
        await using var verify = fixture.Database.CreateCommand(
            "SELECT array_agg(revision ORDER BY version) FROM application_stream WHERE stream = $1");
        PgParamBuilder.For(verify.Parameters).Uuid(stream);
        var history = (int[])((await verify.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
        await Assert.That(history.Length).IsEqualTo(2);
        await Assert.That(history[1]).IsEqualTo(winner);
        await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(host);
    }

    private sealed class VersionConflict : Exception;
}
