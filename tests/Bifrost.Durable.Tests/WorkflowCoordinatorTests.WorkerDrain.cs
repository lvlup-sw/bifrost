using System.Collections.Concurrent;

using Bifrost.Contracts;
using Bifrost.Durable.Hosting;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;

using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    internal static async Task AssertWorkflowDrainAsync(bool kernel)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(50));
        var ct = timeout.Token;
        var schema = "p" + Guid.NewGuid().ToString("N");
        var started = new ConcurrentQueue<int>();
        var completed = new ConcurrentQueue<int>();
        var active = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var compiled = CompileThreeStepWorkflow();
        try
        {
            await using var host = await StartKernelClientHostAsync(compiled, schema, async (input, _, token) =>
            {
                started.Enqueue(input);
                active.TrySetResult();
                await release.Task.WaitAsync(token);
                return input + 10;
            }, kernel, TimeSpan.FromSeconds(5));
            await using var scope = host.Services.CreateAsyncScope();
            var client = scope.ServiceProvider.GetRequiredService<IWorkflowClient>();
            var handle = new WorkflowHandle<int>("durable-proof", "flow", 1, Schema);
            var start = await client.StartWorkflowAsync(handle, 5, Guid.NewGuid().ToString("N"), ct);
            var receipt = ((WorkflowStartResult.Accepted)start).Receipt;
            var run = new WorkflowRunIdentity(receipt.Tenant, receipt.Scope, receipt.Generation,
                new(receipt.Workflow, receipt.Version), receipt.GraphDigest) { ActivationId = receipt.ActivationId };
            await active.Task.WaitAsync(ct);
            host.Services.GetRequiredService<DurableWorkerDrain>().BeginDrain();
            release.SetResult();
            await using var peer = await StartKernelClientHostAsync(compiled, schema, (input, _, _) =>
            {
                completed.Enqueue(input);
                return ValueTask.FromResult(input + 10);
            }, kernel);
            var result = await WaitForSettledRunAsync(peer, run, kernel, ct);
            await Assert.That(result.TerminalOutcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(result.State.GetInt32()).IsEqualTo(35);
            await Assert.That(started.ToArray().SequenceEqual([5])).IsTrue();
            await Assert.That(completed.ToArray().SequenceEqual([15, 25])).IsTrue();
        }
        finally
        {
            release.TrySetResult();
            await DropCarrierSchemasAsync(schema);
        }
    }

    internal static async Task AssertSupervisorDrainAsync()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        var limits = NewSupervisorLimits() with { SpendLimit = 30 };
        var schema = "p" + Guid.NewGuid().ToString("N");
        try
        {
            await using var host = await Fixture.StartAsync(providerSchema: schema, supervisedRunner: runner, supervisedLimits: limits,
                allocationLimits: new() { Pool = 4, PerTenant = 4 },
                configureProducer: services => services.AddBifrostWorkerDrain(TimeSpan.FromSeconds(5)));
            var supervisor = host.Supervisor;
            runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
            var active = await StartSupervisedAsync(host);
            var prefetched = await StartSupervisedAsync(host);
            var launch = (await supervisor.AdvanceAsync(active)).LaunchId ?? throw new InvalidOperationException("Expected non-null value.");
            host.Services.GetRequiredService<DurableWorkerDrain>().BeginDrain();
            var returned = await supervisor.AdvanceAsync(prefetched);
            await Assert.That(returned.LaunchId).IsNull();
            await Assert.That(returned.Disposition).IsEqualTo(SupervisorDisposition.ScheduledRecheck);
            await Assert.That(runner.StartCount).IsEqualTo(1);
            runner.Succeed(launch, 27);
            await Assert.That((await supervisor.AdvanceAsync(active)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
            await Assert.That(await supervisor.ClaimAsync(prefetched.Address, prefetched.WorkId)).IsNull();
            await using var peer = await Fixture.StartAsync(providerSchema: schema, supervisedRunner: runner, supervisedLimits: limits,
                allocationLimits: new() { Pool = 4, PerTenant = 4 });
            var successor = peer.Supervisor;
            runner.VerifyAuthority = successor.VerifyLaunchAuthorityAsync;
            var claimed = (await successor.ClaimAsync(prefetched.Address, prefetched.WorkId)) ?? throw new InvalidOperationException("Expected non-null value.");
            var next = TestValue.Required((await successor.AdvanceAsync(claimed)).LaunchId);
            runner.Succeed(next, 27);
            await Assert.That((await successor.AdvanceAsync(claimed)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
            await Assert.That(runner.StartCount).IsEqualTo(2);
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }
}
