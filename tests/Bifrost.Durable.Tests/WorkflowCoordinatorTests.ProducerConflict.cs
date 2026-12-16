using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;

using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;

using JasperFx.Events;
using Marten;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;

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
        using var documents = DocumentStore.For(database.ConnectionString);
        var stream = Guid.NewGuid();
        await using (var initial = documents.LightweightSession())
        {
            initial.Events.StartStream(stream, new RevisionChanged(-1));
            await initial.SaveChangesAsync();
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
                    if (!await session.TryAppendAsync(documents, stream, 1, new RevisionChanged(index)))
                    {
                        throw new VersionConflict();
                    }

                    await session.StageWorkflowAsync(async transaction =>
                    {
                        var submitted = await client.StartWorkflowAsync(handle, index + 31, $"command-{index}", transaction);
                        receipt = ((WorkflowStartResult.Accepted)submitted.Result).Receipt;
                        return submitted.Commit;
                    });
                });
                return Results.Json(receipt);
            }
            catch (Exception error) when (error is VersionConflict or EventStreamUnexpectedMaxEventIdException)
            {
                return Results.Conflict();
            }
        });
        await host.StartAsync();
        using var http = new HttpClient { BaseAddress = new Uri(host.Urls.Single()) };
        var responses = await Task.WhenAll(Enumerable.Range(0, 2).Select(i =>
            http.PostAsync(new Uri($"/commands/{i}", UriKind.Relative), null)));
        using var first = responses[0];
        using var second = responses[1];
        var winner = first.IsSuccessStatusCode ? 0 : 1;
        await Assert.That(responses[winner].StatusCode).IsEqualTo(HttpStatusCode.OK);
        await Assert.That(responses[1 - winner].StatusCode).IsEqualTo(HttpStatusCode.Conflict);
        var receipt = await responses[winner].Content.ReadFromJsonAsync<WorkflowStartReceipt>();
        await Assert.That(receipt!.FirstInvocation).IsNotNull();
        await using var runs = fixture.Documents.QuerySession();
        var single = await runs.Query<WorkflowRunDocument>().SingleAsync();
        await Assert.That(single.FirstInvocation).IsEqualTo(receipt.FirstInvocation);
        var visit = await runs.Query<WorkflowVisitDocument>().SingleAsync();
        await Assert.That(visit.Visit.Intent.InvocationId).IsEqualTo(receipt.FirstInvocation!.Value);
        await using var verify = documents.QuerySession();
        var history = await verify.Events.FetchStreamAsync(stream);
        await Assert.That(history.Count).IsEqualTo(2);
        await Assert.That(((RevisionChanged)history[1].Data).Index).IsEqualTo(winner);
        await host.StopAsync();
    }

    private sealed class VersionConflict : Exception;

    public sealed record RevisionChanged(int Index);
}
