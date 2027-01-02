// =============================================================================
// <copyright file="WorkflowCoordinatorTests.SingleMintStress.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    /// <summary>
    /// Races concurrent 3-step fused runs against continuous reclaim sweeps on a pure-kernel pool,
    /// proving zero duplicate handler entries, zero dual-pump slot steals, and clean token release (PR 0.2, #770 Rank 1).
    /// The release check sets BIFROST_SINGLE_MINT_STRESS=1 to verify 10,000 runs on one live host.
    /// </summary>
    [Test]
    [NotInParallel]
    [Timeout(120_000)]
    public async Task FusedThreeStepRunsUnderConcurrentReclaimSweepsHaveZeroDuplicateEntries(CancellationToken token)
    {
        int runCount = Environment.GetEnvironmentVariable("BIFROST_SINGLE_MINT_STRESS") == "1" ? 10_000 : 256;
        string schema = "p" + Guid.NewGuid().ToString("N");
        var stepEntries = new ConcurrentDictionary<Guid, int>();
        int[] duplicateEntries = [0];

        try
        {
            await using var host = await Fixture.StartAsync(
                service: CompileThreeStepWorkflow(),
                providerSchema: schema,
                physicalPool: Pool + schema,
                pending: new WorkflowPendingLimits { Pool = runCount * 2, PerTenant = runCount * 2 },
                allocationLimits: new AllocationLimits { Pool = 64, PerTenant = 64 },
                supervisedLimits: NewSupervisorLimits(),
                polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = 64, ScanBatch = 64 },
                effects: true,
                effectPlan: new FixtureRerunEffectPlan(),
                inProcessWorker: (input, context, _) => RecordStepEntry(stepEntries, duplicateEntries, context.EffectId, input),
                productionFastPath: true,
                useWorkflowKernel: true,
                configureProducer: ConfigureSingleMintProducer);

            var kernel = host.Services.GetRequiredService<EmbeddedWorkflowKernelService>();
            var handle = new WorkflowHandle<int>("durable-proof", "flow", 1, Schema);
            await RunSingleMintWorkloadUnderSweepStormAsync(host, kernel, handle, runCount, token);

            await WriteSingleMintEvidenceAsync(runCount, stepEntries.Count, duplicateEntries[0], kernel.GrantRegistry.ActiveCount, token);
            await Assert.That(Volatile.Read(ref duplicateEntries[0])).IsEqualTo(0);
            await Assert.That(stepEntries.Count).IsEqualTo(runCount * 3);
            await Assert.That(kernel.GrantRegistry.ActiveCount).IsEqualTo(0);
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    private static async Task RunSingleMintWorkloadUnderSweepStormAsync(
        Fixture host,
        EmbeddedWorkflowKernelService kernel,
        WorkflowHandle<int> handle,
        int runCount,
        CancellationToken token)
    {
        await using var resources = new Bifrost.Tests.Shared.AsyncResourceStack();
        _ = resources.StartBackgroundTask(
            stopToken => RunReclaimSweepStormAsync(kernel, host.PhysicalPool, stopToken),
            token);
        await StartAndSettleSingleMintRunsAsync(host, handle, runCount, token);
    }

    private static async Task StartAndSettleSingleMintRunsAsync(
        Fixture host,
        WorkflowHandle<int> handle,
        int runCount,
        CancellationToken token)
    {
        var runs = new WorkflowRunIdentity[runCount];
        var startTasks = new Task[runCount];
        for (int i = 0; i < runCount; i++)
        {
            startTasks[i] = StartSingleRunAsync(host.Services, handle, i, runs, token);
        }

        await Task.WhenAll(startTasks);
        for (int i = 0; i < runCount; i++)
        {
            var settled = await WaitForSettledRunAsync(host, runs[i], useWorkflowKernel: true, token);
            await Assert.That(settled.TerminalOutcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(settled.State.GetInt32()).IsEqualTo(RunIndexInitial(i) + 30);
        }
    }

    private static async Task WriteSingleMintEvidenceAsync(int runs, int entries, int duplicates, int active, CancellationToken token)
    {
        if (Environment.GetEnvironmentVariable("BIFROST_EVIDENCE") is not { Length: > 0 } output)
        {
            return;
        }

        Directory.CreateDirectory(output);
        await File.WriteAllTextAsync(Path.Combine(output, "single-mint.csv"),
            FormattableString.Invariant($"runs,steps,duplicates,active\n{runs},{entries},{duplicates},{active}\n"), token);
    }

    private static ValueTask<int> RecordStepEntry(
        ConcurrentDictionary<Guid, int> stepEntries,
        int[] duplicateEntries,
        Guid effectId,
        int input)
    {
        int seen = stepEntries.AddOrUpdate(effectId, 1, static (_, prior) => prior + 1);
        if (seen > 1)
        {
            Interlocked.Increment(ref duplicateEntries[0]);
        }

        return ValueTask.FromResult(input + 10);
    }

    private static void ConfigureSingleMintProducer(IServiceCollection services)
    {
        services.AddScoped<IDurableWorkflowStartPolicy, KernelTestAllowAllStartPolicy>();
        services.AddScoped(_ => new RemoteJobPrincipal { TenantId = "tenant-test", ActorId = "producer-actor" });
        services.AddDurableWorkflowStarts(FixtureFairnessJson.Default.Options);
    }

    private static int RunIndexInitial(int index) => index + 1;

    private static async Task StartSingleRunAsync(
        IServiceProvider services,
        WorkflowHandle<int> handle,
        int index,
        WorkflowRunIdentity[] runs,
        CancellationToken token)
    {
        await using var scope = services.CreateAsyncScope();
        var client = scope.ServiceProvider.GetRequiredService<IWorkflowClient>();
        string delivery = $"single-mint-{index}-{Guid.NewGuid():N}";
        var started = await client.StartWorkflowAsync(handle, RunIndexInitial(index), delivery, token);
        var accepted = started as WorkflowStartResult.Accepted
            ?? throw new InvalidOperationException($"Expected workflow start acceptance, got {started}.");
        runs[index] = new WorkflowRunIdentity(
            accepted.Receipt.Tenant,
            accepted.Receipt.Scope,
            accepted.Receipt.Generation,
            new VersionedKey(accepted.Receipt.Workflow, accepted.Receipt.Version),
            accepted.Receipt.GraphDigest)
        {
            ActivationId = accepted.Receipt.ActivationId,
        };
    }

    private static async Task RunReclaimSweepStormAsync(
        EmbeddedWorkflowKernelService kernel,
        string pool,
        CancellationToken token)
    {
        while (!token.IsCancellationRequested)
        {
            try
            {
                await kernel.SweepPoolAsync(pool, reclaimExpired: true, token, checkTimedHorizon: true);
                await Task.Yield();
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                return;
            }
        }
    }
}
