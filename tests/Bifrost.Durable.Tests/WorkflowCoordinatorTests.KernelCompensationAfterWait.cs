// =============================================================================
// <copyright file="WorkflowCoordinatorTests.KernelCompensationAfterWait.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Text.Json;
using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    /// <summary>
    /// A run that leaves a wait or a join for a step whose deadline passed fails, and its applied step is undone, as after a
    /// step. A timer commits in the page of the sweep, a signal commits in the call of its sender, and a join commits when
    /// the parent wakes. The compensation is a job or a function.
    /// </summary>
    [Test]
    [Arguments("nap", false)]
    [Arguments("nap", true)]
    [Arguments("signal", false)]
    [Arguments("signal", true)]
    [Arguments("fork", false)]
    [Arguments("fork", true)]
    public async Task KernelWaitThatLeadsToAnExpiredStepUndoesTheAppliedStep(string wait, bool byFunction)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var ct = timeout.Token;
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        string prefix = "kcaw" + Guid.NewGuid().ToString("N")[..12];
        string tenant = "tenant-" + prefix;
        string poolName = "wait-pool-" + prefix;
        var undoCalls = new ConcurrentQueue<int>();

        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(baseConn);
        using var host = BuildKernelCompositionHost(
            source,
            CompileKernelUndoAfterWaitService(wait, byFunction),
            prefix,
            tenant,
            poolName,
            useWorkflowKernel: true,
            static (binding, args, context) => binding.Id switch
            {
                "kwait.late" => JsonSerializer.SerializeToElement(DateTimeOffset.UtcNow.AddMinutes(-5)),
                "kwait.merge" => args[0],
                _ => InvokeSagaCompensationBindings(binding, args, context),
            },
            [
                ("forward-job", static (_, input, _, _) => ValueTask.FromResult(input + 20)),
                ("undo-job", (_, ordinal, _, _) =>
                {
                    undoCalls.Enqueue(ordinal);
                    return ValueTask.FromResult(ordinal);
                }),
            ],
            proveAllCompensableVisits: true);
        try
        {
            await host.Services.MigrateBifrostWorkflowStorageAsync(ct);
            await host.StartAsync(ct);
            await using var scope = host.Services.CreateAsyncScope();
            var runs = scope.ServiceProvider.GetRequiredService<IWorkflowRunClient>();
            var handle = new WorkflowHandle<int>("kernel-undo-after-wait", "undo-after-wait", 1, Schema);

            var started = (WorkflowStartResult<int>.Accepted)await runs.StartAsync(handle, 5, "undo-after-wait-1", ct);
            if (wait == "signal")
            {
                var inspection = scope.ServiceProvider.GetRequiredService<IWorkflowInspectionSource>();
                await WaitForRunWaitingNodeAsync(inspection, tenant, "undo-after-wait", started.Receipt.Scope, "signal", ct);
                _ = await started.Run.SignalAsync(new WorkflowSignal<int>("saga.resume", new(Schema, 1)), 0, "go-1", ct);
            }

            var completion = await started.Run.WaitForCompletionAsync(ct);
            var snapshot = await started.Run.GetSnapshotAsync(ct);
            bool rolledBack = await ReadRollbackCompletedFlagAsync(host, source, prefix + "doc", tenant, started.Receipt, useWorkflowKernel: true, ct);
            await host.StopAsync(ct);

            await Assert.That(completion).IsNotTypeOf<WorkflowCompletion<int>.Succeeded>();
            await Assert.That(undoCalls.ToArray()).IsEquivalentTo(byFunction ? [] : new[] { 1 });
            await Assert.That(rolledBack).IsTrue();
            await Assert.That(snapshot.State).IsEqualTo(byFunction ? 252 : 25);
        }
        finally
        {
            await DropMultiPoolRowsAndSchemasAsync(baseConn, prefix, [poolName]);
        }
    }

    private static CompiledService CompileKernelUndoAfterWaitService(string wait, bool byFunction)
    {
        var definition = Service.Create("kernel-undo-after-wait");
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical");
        var forward = definition.Job("forward-job", 1, number, number).In(pool).Recovery(JobRecovery.Idempotent).Handler("ksaga.fwd");
        var undo = definition.Job("undo-job", 1, number, number).In(pool).Recovery(JobRecovery.Idempotent).Handler("ksaga.undo");
        var flow = definition.Workflow("undo-after-wait", 1, number)
            .Dispatch(
                "step-1",
                forward,
                d => d.Request("ksaga.id", KCompIdentity).Deadline("ksaga.dl", KCompMaxDeadline).OnSuccess("ksaga.rep", KCompReplace, wait),
                p => _ = byFunction
                    ? p.Compensate("undo-step-1", "ksaga.comp.sync2", KCompSagaSync2)
                    : p.CompensateJob("undo-step-1", undo, "ksaga.comp.req", KCompSagaReq));
        flow = wait switch
        {
            "nap" => flow.Sleep("nap", TimeSpan.FromMilliseconds(20), "late"),
            "signal" => flow.Signal("signal", "saga.resume", number, "ksaga.sig", KCompSagaSig, signaled: "late"),
            _ => flow
                .Fork("fork", "left", "right")
                .Dispatch("left", forward, d => d.Request("ksaga.id", KCompIdentity).Deadline("ksaga.dl", KCompMaxDeadline).OnSuccess("ksaga.rep", KCompReplace, "join"))
                .Dispatch("right", forward, d => d.Request("ksaga.id", KCompIdentity).Deadline("ksaga.dl", KCompMaxDeadline).OnSuccess("ksaga.rep", KCompReplace, "join"))
                .JoinAll("join", "late", "kwait.merge", KeepSeed, "left", "right"),
        };
        flow
            .Dispatch(
                "late",
                forward,
                d => d.Request("ksaga.id", KCompIdentity).Deadline("kwait.late", KCompMaxDeadline).OnSuccess("ksaga.rep", KCompReplace, "done"))
            .End("done");
        var compiled = ServiceCompiler.Compile(definition.Build());
        return compiled.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiled.Diagnostics));
    }

    private static int KeepSeed(int seed, ImmutableArray<JoinedWorkflowArm<int>> arms) => seed;
}
