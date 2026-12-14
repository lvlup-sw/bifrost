using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services.Compilation;

using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private static WorkflowHandle<int> RunHandle(CompiledService service) =>
        new(service.Coordinator.Header.ServiceKey, "flow", 1, Schema);

    private static DurableWorkflowRuns RunClient(IServiceProvider services, string tenant,
        AuthorizeRun? authorize = null, string actor = "author", IRunObservation? observation = null)
    {
        var coordinator = services.GetRequiredService<DurableCoordinator>();
        var principal = new RemoteJobPrincipal { TenantId = tenant, ActorId = actor };
        var access = new WorkflowRunAccess(services.GetRequiredService<Marten.IDocumentStore>(),
            services.GetRequiredService<WorkflowTransactions>(), services.GetRequiredService<WorkflowActivationCatalog>(),
            principal, authorize ?? (static (p, _, _, _) => ValueTask.FromResult(p.ActorId == "author")));
        return new(new DurableWorkflowClient(coordinator, new ProducerPolicy(), principal, JsonSerializerOptions.Web),
            access, coordinator, JsonSerializerOptions.Web, observation);
    }

    [Test]
    public async Task TypedRunReconnectsAcrossHostReplacementAndRetainsTheOriginalActivation()
    {
        string schema = "p" + Guid.NewGuid().ToString("N");
        string tenant = Guid.NewGuid().ToString("N");
        var service = Compile(approvalFirst: true);
        var handle = RunHandle(service);
        WorkflowRunId id;
        WorkflowStartReceipt receipt;
        WorkflowActivation retained;
        try
        {
            await using (var fixture = await Fixture.StartAsync(service: service, providerSchema: schema))
            {
                await using var scope = fixture.OpenEffectScope();
                retained = scope.ServiceProvider.GetRequiredService<WorkflowActivationCatalog>().Current;
                var client = RunClient(scope.ServiceProvider, tenant);
                var result = (WorkflowStartResult<int>.Accepted)await client.StartAsync(handle, 42, "delivery");
                id = result.Run.Id;
                receipt = result.Receipt;
                await Assert.That(receipt.FirstInvocation).IsNull();
                await Assert.That(id.Value.Contains(tenant, StringComparison.Ordinal)).IsFalse();
                await Assert.That(await client.GetRunAsync(handle, new WorkflowRunId(id.Value[..^1] + "X"))).IsNull();
            }

            await using var replacement = await Fixture.StartAsync(service: service, providerSchema: schema,
                coordinatorArtifact: Digest("replacement"), retained: retained);
            await using var fresh = replacement.OpenEffectScope();
            var reconnected = RunClient(fresh.ServiceProvider, tenant);
            var run = await reconnected.GetRunAsync(handle, id);
            await Assert.That((await run!.GetSnapshotAsync()).State).IsEqualTo(42);
            var replay = (WorkflowStartResult<int>.Accepted)await reconnected.StartAsync(handle, 42, "delivery");
            await Assert.That(replay.Replayed).IsTrue();
            await Assert.That(replay.Run.Id).IsEqualTo(id);
            await Assert.That(replay.Receipt).IsEqualTo(receipt);
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    [Test]
    public async Task TypedRunAuthorizesEachCallAndRejectsMismatchedHandles()
    {
        var service = Compile();
        var handle = RunHandle(service);
        string tenant = Guid.NewGuid().ToString("N");
        await using var fixture = await Fixture.StartAsync(service: service);
        await using var scope = fixture.OpenEffectScope();
        bool allowed = false;
        var client = RunClient(scope.ServiceProvider, tenant, (_, _, _, _) => ValueTask.FromResult(allowed));
        await Assert.That(await client.StartAsync(handle, 1, "key")).IsTypeOf<WorkflowStartResult<int>.Rejected>();
        allowed = true;
        var accepted = (WorkflowStartResult<int>.Accepted)await client.StartAsync(handle, 1, "key");
        await Assert.That(accepted.Replayed).IsFalse();
        var run = accepted.Run;
        foreach (var wrong in new[] { handle with { Service = "other" }, handle with { Version = 2 }, handle with { Workflow = "other" }, handle with { StateSchema = "other" } })
        {
            await Assert.That(await client.GetRunAsync(wrong, run.Id)).IsNull();
        }

        await Assert.That(await RunClient(scope.ServiceProvider, "other").GetRunAsync(handle, run.Id)).IsNull();
        await Assert.That(await RunClient(scope.ServiceProvider, tenant, actor: "other").GetRunAsync(handle, run.Id)).IsNull();
        await Assert.That(await client.GetRunAsync(handle, new WorkflowRunId("invalid"))).IsNull();
        allowed = false;
        await Assert.That(await client.GetRunAsync(handle, run.Id)).IsNull();
        await Assert.That(await client.StartAsync(handle, 1, "key")).IsTypeOf<WorkflowStartResult<int>.Rejected>();
        await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await run.GetSnapshotAsync());
        await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await run.RequestCancellationAsync());
        allowed = true;
        using var stop = new CancellationTokenSource();
        var waiter = run.WaitForCompletionAsync(stop.Token).AsTask();
        await stop.CancelAsync();
        try
        {
            await waiter;
            throw new InvalidOperationException("Expected the observer to stop.");
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested)
        {
        }

        await Assert.That((await run.GetSnapshotAsync()).Completion).IsNull();
    }
}
