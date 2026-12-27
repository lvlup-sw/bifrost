using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Net;
using System.Net.Http.Headers;

using Bifrost.AspNetCore;
using Bifrost.Client;

using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task KeyedBatchSubmissionsRecoverReceiptsAndRetryOnlyRejectedMembers(bool optimized)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(50)));
        var token = timeout.Token;
        var watch = System.Diagnostics.Stopwatch.StartNew();
        var sent = new ConcurrentQueue<BatchRequest<int>>();
        var service = Service.Create("importer");
        var schema = new Schema<int>(Schema);
        var declaration = service.Job("execute", 1, schema, schema).In(service.Pool("logical")).Handler("durable.execute").MeterOperations("supplier");
        declaration.Batch = new() { KeySelector = "customer.v1", MaxItems = 3, MaxAge = TimeSpan.FromSeconds(5), MaxBytes = 32, MaxAttempts = 2 };
        var compiled = ServiceCompiler.Compile(service.Build()).Service ?? throw new InvalidOperationException("Batch compilation failed.");
        var handle = new JobHandle<int, int>(new("importer", "execute", 1), Schema, Schema);
        var caller = new RemoteJobPrincipal { TenantId = "tenant-test", ActorId = "producer" };
        var binding = DurableBatchBinding.Create(handle, new BatchBinding<int>
        {
            KeySelector = "customer.v1", Select = value => value > 10 ? "quiet" : "hot",
            Input = FixtureFairnessJson.Default.Int32, Pending = 32, PendingPerKey = 16,
        });
        var quota = new DurableDependencyQuota { MaximumConcurrent = 2, Burst = 8, StartsPerSecond = 2 };
        var policy = new ProducerPolicy();
        await using var fixture = await Fixture.StartAsync(service: compiled, productionFastPath: optimized, effects: true, effectPlan: new EffectFreeReentryPlan(),
            allocationLimits: new() { Pool = 2, PerTenant = 2 }, supervisedLimits: NewSupervisorLimits() with { CpuSlots = 2, SpendLimit = 12 },
            polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(50), MaxOwned = 2, ScanBatch = 8 },
            configureRoute: route => MeteredRoute(compiled, route, quota) with { Batch = binding },
            configureProducer: services =>
            {
                services.AddSingleton<IJobStartPolicy>(policy);
                services.AddSingleton(RemoteJobInput.Create(handle.Key, Schema, FixtureFairnessJson.Default.Int32));
                services.AddDurableJobStarts(compiled.JobsFor(ServiceRole.Worker));
            },
            remoteOperations: (workers, job, _) => workers.WithCapabilities(new HashSet<string> { OperationDependency.Capability, BatchPolicy.Capability })
                .AddBatchHandler(job, async (_, batch, attempt, ct) =>
                {
                    await attempt.RunAsync("import", new OperationDependency("supplier"), FixtureFairnessJson.Default.Int32, _ =>
                    {
                        Console.WriteLine($"Send {batch.Key} at {watch.Elapsed}.");
                        sent.Enqueue(batch);
                        return ValueTask.FromResult(batch.Members.Length);
                    }, Schema, ct);
                    return [.. batch.Members.Select(member => new BatchOutcome<int>(member.Id,
                        member.Input == 2 && batch.Members.Length > 1 ? BatchDisposition.Retry : BatchDisposition.Succeeded, member.Input * 10))];
                }, EffectFreeReentryPlan.Policy));
        await using var scope = fixture.OpenEffectScope();
        var store = scope.ServiceProvider.GetRequiredService<IStandaloneJobStore>();
        var prefix = Guid.NewGuid().ToString("N");
        JobStartV1 Start(int id) => new(1, handle.Key, $"{prefix}-{id}", Schema, Json(id));
        var duplicates = await Task.WhenAll(Enumerable.Range(0, 4).Select(async index =>
        {
            await using var client = fixture.OpenEffectScope();
            return (JobStartResult.Accepted)await client.ServiceProvider.GetRequiredService<IStandaloneJobStore>()
                .StartAsync(caller, Start(1), token);
        }));
        await Assert.That(duplicates.Count(item => !item.Replayed)).IsEqualTo(1);
        await Assert.That(duplicates.Select(item => item.Receipt.WorkId).Distinct().Count()).IsEqualTo(1);
        await Assert.That(await store.StartAsync(caller, Start(1) with { Input = Json(5) }, token))
            .IsEqualTo(new JobStartResult.Rejected(JobStartFailure.Conflict));
        var deliveries = new List<JobStartResult.Accepted> { duplicates[0] };
        foreach (int input in new[] { 2, 3, 4, 11 })
            deliveries.Add((JobStartResult.Accepted)await store.StartAsync(caller, Start(input), token));
        Console.WriteLine($"Buffered at {watch.Elapsed}.");
        var original = deliveries[0].Receipt;
        var key = new JobStartKeyV1(1, handle.Key, original.OperationKey);
        await Assert.That(await store.RecoverAsync(caller, key, token)).IsEqualTo(new JobStartResult.Accepted(original, true));
        var foreign = new RemoteJobPrincipal { TenantId = caller.TenantId, ActorId = "unrelated" };
        await Assert.That(await store.GetStatusAsync(foreign, handle.Key, Guid.Parse(original.WorkId), token)).IsNull();
        policy.Read = false;
        await Assert.That(await store.RecoverAsync(caller, key, token)).IsEqualTo(new JobStartResult.Rejected(JobStartFailure.Forbidden));
        policy.Read = true;
        var results = new List<int>();
        foreach (var delivery in deliveries)
        {
            var id = Guid.Parse(delivery.Receipt.WorkId);
            JobResultV1? result = null;
            await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                async ct => (result = await store.GetResultAsync(caller, handle.Key, id, ct)) is not null,
                TimeSpan.FromMinutes(1),
                token);
            await Assert.That(TestValue.Required(result).Outcome).IsEqualTo(OutcomeKindV1.Succeeded);
            results.Add(result.Result.GetInt32());
        }

        await Assert.That(results.SequenceEqual([10, 20, 30, 40, 110])).IsTrue();
        await Assert.That(sent.Count).IsEqualTo(4);
        await Assert.That(sent.SelectMany(group => group.Members).Count(member => member.Input == 2)).IsEqualTo(2);
        await Assert.That(sent.Single(group => group.Members.Length == 3).Members.Select(member => member.Input).SequenceEqual([1, 2, 3])).IsTrue();
        var groups = await SqlSupervisorAndBatchStore.ListBatchGroupsAsync(fixture.Documents, token);
        await Assert.That(groups.Count(group => group.Reason == BatchFlushReason.Age)).IsEqualTo(2);
        await Assert.That(groups.Count(group => group.Reason == BatchFlushReason.Retry)).IsEqualTo(1);
        await Assert.That(groups.All(group => group.Settled)).IsTrue();
        await Assert.That((await SqlSupervisorAndBatchStore.ListOperationsAsync(fixture.Documents, cancellationToken: token)).Count).IsEqualTo(4);
        await Assert.That(await SqlSupervisorAndBatchStore.CountBatchItemsAsync(fixture.Documents, token)).IsEqualTo(5);
        await VerifyBatchHttpAsync(store, handle, original, token);
        Console.WriteLine($"Verified at {watch.Elapsed}.");
        await Assert.That(sent.Count).IsEqualTo(4);
    }

    private static async Task VerifyBatchHttpAsync(IStandaloneJobStore store, JobHandle<int, int> handle, ReceiptV1 original,
        CancellationToken token)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(server => server.Listen(IPAddress.Loopback, 0));
        builder.Services.AddAuthentication("producer-fixture")
            .AddScheme<AuthenticationSchemeOptions, ProducerAuthentication>("producer-fixture", _ => { });
        builder.Services.AddSingleton(store);
        builder.Services.AddSingleton((IBatchItemStore)store);
        builder.Services.AddBifrostJobHttp();
        await using var app = builder.Build();
        app.MapBifrostJobHttp();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app, token);
        using var http = new HttpClient { BaseAddress = new Uri(app.Urls.Single()) };
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "producer-fixture");
        var client = new JobClient(new BifrostClient(http), FixtureFairnessJson.Default.Options);
        var recovered = (JobStartResult<int>.Accepted)await client.RecoverAsync(handle, original.OperationKey, token);
        await Assert.That(recovered.Receipt).IsEqualTo(original);
        await Assert.That((await client.GetResultAsync(recovered.Ticket, token))?.Value).IsEqualTo(10);
        var item = (await client.GetBatchItemAsync(recovered.Ticket, token)) ?? throw new InvalidOperationException("Missing batch receipt.");
        await Assert.That(item.FlushReason).IsEqualTo("Count");
        await Assert.That(item.Attempts).IsEqualTo(1);
        var added = (JobStartResult<int>.Accepted)await client.StartJobAsync(handle, 9, "cancel-" + original.WorkId, token);
        var open = (await client.GetBatchItemAsync(added.Ticket, token)) ?? throw new InvalidOperationException("Missing batch receipt.");
        await Assert.That(open.EligibleAt).IsNotNull();
        await Assert.That(open.FlushReason).IsNull();
        foreach (var denied in new[] { "other-actor-fixture", "other-tenant-fixture" })
        {
            http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", denied);
            await Assert.That(await client.GetBatchItemAsync(added.Ticket, token)).IsNull();
            await Assert.That(await client.CancelBatchItemAsync(added.Ticket, token)).IsNull();
        }

        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "producer-fixture");
        var stopped = (await client.CancelBatchItemAsync(added.Ticket, token)) ?? throw new InvalidOperationException("Missing batch receipt.");
        await Assert.That(stopped.Status.State).IsEqualTo(JobStateV1.Cancelled);
        await Assert.That(stopped.Attempts).IsZero();
        await Assert.That(await client.CancelBatchItemAsync(added.Ticket, token)).IsEqualTo(stopped);
        await Assert.That((await client.GetResultAsync(added.Ticket, token))?.Outcome).IsEqualTo(OutcomeKindV1.Cancelled);
    }
}
