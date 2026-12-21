// =============================================================================
// <copyright file="WorkflowCoordinatorTests.KernelReaders.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Data;
using System.Text.Json;
using Bifrost.Builders;
using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;

namespace Bifrost.Durable.Tests;

/// <summary>
/// Verifies every reader, operator command, and skip/refusal boundary in the DR-4 table for embedded workflow kernel runs
/// (#533 T-05: status, scope/pool search, stop, generation-2 supersede, history, service-scoped inspection &amp; census,
/// worker demand, recovery snapshot, and rerun/effect/signal/supervisor/sweeper exclusions).
/// </summary>
public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task ManualSupervisorRetriesTheSelectedGenerationAfterItsLockIsReleased()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner,
            supervisedLimits: NewSupervisorLimits(), useWorkflowKernel: true);
        var kernel = fixture.Services.GetRequiredService<EmbeddedWorkflowKernelService>();
        var run = fixture.NewRun();
        await using var connection = await fixture.Database.OpenConnectionAsync();
        await using var transaction = await connection.BeginTransactionAsync();
        DispatchIntent intent;
        using (await kernel.HoldPoolSweepsAsync(CancellationToken.None))
        {
            intent = (await fixture.Coordinator.StartAsync(run, Json(2), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
            await using var command = new NpgsqlCommand(
                "SELECT generation FROM bifrost_allocation.generation WHERE tenant = $1 AND scope = $2 FOR UPDATE",
                connection, transaction);
            command.Parameters.AddWithValue(run.Tenant);
            command.Parameters.AddWithValue(run.Scope);
            await Assert.That(await command.ExecuteScalarAsync()).IsEqualTo((object)run.Generation);
        }

        async Task<Guid?> ReadWorkAsync() => await fixture.ExecuteEffectFixtureSqlAsync(
            "SELECT work_id FROM bifrost_allocation.intent WHERE tenant = $1 AND invocation_id = $2",
            run.Tenant, intent.InvocationId) as Guid?;

        await kernel.SweepPoolAsync(fixture.PhysicalPool, false, CancellationToken.None);
        await Assert.That(await ReadWorkAsync()).IsNull();
        await transaction.CommitAsync();
        var work = await fixture.WaitForAsync("admission after releasing the generation lock", ReadWorkAsync);
        await Assert.That(await fixture.Supervisor.ClaimAsync(intent.Address, work)).IsNotNull();
    }

    [Test]
    public async Task SiblingWorkflowsShareGenerationUntilReplacementFencesBothApprovals()
    {
        var service = Service.Create("sibling-review");
        var number = new Schema<int>(Schema);
        var job = service.Job("execute", 1, number, number).In(service.Pool("logical")).Handler("durable.execute");
        foreach (var name in new[] { "review", "repair" })
        {
            service.Workflow(name, 1, number)
                .Approval("gate", TerminalEmissionProbe.Grant, "work", "rejected")
                .Dispatch("work", job, d => d
                    .Request("durable.request", Project)
                    .Deadline("durable.deadline", Deadline)
                    .OnSuccess("durable.reduce", Reduce))
                .End("rejected");
        }

        var compiled = ServiceCompiler.Compile(service.Build()).Service!;
        await using var fixture = await Fixture.StartAsync(service: compiled, supervisedLimits: NewSupervisorLimits(), useWorkflowKernel: true);
        var review = fixture.NewRun() with { Workflow = new("review", 1) };
        var repair = review with { Workflow = new("repair", 1) };
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        await fixture.Coordinator.StartAsync(review, Json(1), inputs);
        var first = (await fixture.ReadRunOrKernelAsync(review))!;
        await fixture.Coordinator.StartAsync(repair, Json(2), inputs);
        var second = (await fixture.ReadRunOrKernelAsync(repair))!;
        await Assert.That(first.CursorId).IsNotNull();
        await Assert.That(second.CursorId).IsNotNull();
        await Assert.That((await fixture.ReadRunOrKernelAsync(review))!.CursorId).IsEqualTo(first.CursorId);

        var next = review with { Generation = 2 };
        await fixture.Coordinator.StartAsync(next, Json(3), inputs);
        foreach (var prior in new[] { first, second })
        {
            var stale = await fixture.Coordinator.DecideApprovalAsync(prior.Run, prior.CursorId!.Value,
                new WorkflowApprovalDecision(Guid.NewGuid(), "operator", true, new HashSet<string> { TerminalEmissionProbe.Grant }));
            await Assert.That(stale.Receipt).IsNull();
            await Assert.That(stale.NextIntent).IsNull();
        }

        var current = (await fixture.ReadRunOrKernelAsync(next))!;
        await Assert.That(current.Run.Generation).IsEqualTo(2L);
        await Assert.That(current.CursorId).IsNotNull();
    }

    [Test]
    public async Task InFlightKernelStepIsFoundByStatusAndSearchAndStopEndsTheRun()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        string schema = "p" + Guid.NewGuid().ToString("N");
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        var compiled = CompileThreeStepWorkflow();
        var enteredStep2 = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseStep2 = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var step2Exited = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        int step3Count = 0;

        try
        {
            await using var host = await StartKernelReadersHostAsync(
                compiled,
                schema,
                async (input, _, token) =>
                {
                    if (input == 15)
                    {
                        enteredStep2.TrySetResult(true);
                        try
                        {
                            await releaseStep2.Task.WaitAsync(token);
                        }
                        finally
                        {
                            step2Exited.TrySetResult(true);
                        }
                    }
                    else if (input == 25)
                    {
                        Interlocked.Increment(ref step3Count);
                    }

                    return input + 10;
                });

            var fromUtc = DateTimeOffset.UtcNow.AddMinutes(-5);
            var run = host.NewRun();
            await Assert.That(await host.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct)).IsNotNull();
            await enteredStep2.Task.WaitAsync(ct);

            Guid workId = (Guid)(await host.ExecuteEffectFixtureSqlAsync(
                "SELECT active_work_id FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2",
                run.Tenant,
                run.Scope))!;

            var principal = new RemoteJobPrincipal { TenantId = run.Tenant, ActorId = "producer" };
            var unauthorized = new RemoteJobPrincipal { TenantId = run.Tenant, ActorId = "unauthorized" };
            var jobKey = new JobKeyV1("durable-proof", "execute", 1);

            await using var scope = host.Services.CreateAsyncScope();
            var statusByWorkId = scope.ServiceProvider.GetRequiredService<IRemoteJobStatusByWorkId>();
            var scopeSearch = scope.ServiceProvider.GetRequiredService<IRemoteWorkflowWorkSearch>();
            var poolSearch = scope.ServiceProvider.GetRequiredService<IRemoteWorkflowPoolWorkSearch>();
            var outcomeHistory = scope.ServiceProvider.GetRequiredService<IRemoteJobOutcomeHistory>();
            var attemptHistory = scope.ServiceProvider.GetRequiredService<IRemoteJobAttemptHistory>();
            var attemptHistoryV2 = scope.ServiceProvider.GetRequiredService<IRemoteJobAttemptHistoryV2>();
            var launchHistory = scope.ServiceProvider.GetRequiredService<IRemoteJobWorkerLaunchHistory>();
            var workStop = scope.ServiceProvider.GetRequiredService<IRemoteJobWorkStop>();
            var actionAudit = scope.ServiceProvider.GetRequiredService<IRemoteJobActionAudit>();
            var demandSource = scope.ServiceProvider.GetRequiredService<IWorkerDemandSource>();
            var inspector = scope.ServiceProvider.GetRequiredService<IWorkflowInspectionSource>();

            await Assert.That(await statusByWorkId.FindStatusByWorkIdAsync(unauthorized, jobKey, workId, ct)).IsNull();
            var status = await statusByWorkId.FindStatusByWorkIdAsync(principal, jobKey, workId, ct);
            await Assert.That(status).IsNotNull();
            await Assert.That(status!.State).IsEqualTo(JobStateV1.Running);
            await Assert.That(status.Receipt.WorkId).IsEqualTo(workId.ToString("N"));
            await Assert.That(status.Revision).IsEqualTo(2L);

            var beforeUtc = DateTimeOffset.UtcNow.AddMinutes(5);
            var scopePage = await scopeSearch.SearchAsync(
                principal,
                new WorkflowWorkSearchQuery(jobKey, run.Scope, run.Generation, fromUtc, beforeUtc, 10),
                ct);
            await Assert.That(scopePage).IsNotNull();
            await Assert.That(scopePage!.Items.Count).IsEqualTo(1);
            await Assert.That(scopePage.Items[0].Receipt.WorkId).IsEqualTo(workId.ToString("N"));
            await Assert.That(scopePage.Items[0].Revision).IsEqualTo(2L);

            var poolPage = await poolSearch.SearchAsync(
                principal,
                new WorkflowPoolWorkSearchQuery(jobKey, host.PhysicalPool, fromUtc, beforeUtc, 10),
                ct);
            await Assert.That(poolPage).IsNotNull();
            await Assert.That(poolPage!.Items.Count).IsEqualTo(1);
            await Assert.That(poolPage.Items[0].Receipt.WorkId).IsEqualTo(workId.ToString("N"));

            var outcomes = await outcomeHistory.FindOutcomeHistoryAsync(principal, jobKey, workId, 0, 10, ct);
            await Assert.That(outcomes).IsNotNull();
            await Assert.That(outcomes!.Entries).IsEmpty();

            var attemptsV1 = await attemptHistory.FindAttemptHistoryAsync(principal, jobKey, workId, 0, 10, ct);
            await Assert.That(attemptsV1).IsNotNull();
            await Assert.That(attemptsV1!.Entries.Count).IsEqualTo(1);

            var attemptsV2 = await attemptHistoryV2.FindAttemptHistoryV2Async(principal, jobKey, workId, 0, 10, ct);
            await Assert.That(attemptsV2).IsNotNull();
            await Assert.That(attemptsV2!.Entries.Count).IsEqualTo(1);

            var launches = await launchHistory.FindWorkerLaunchHistoryAsync(principal, jobKey, workId, 0, 10, ct);
            await Assert.That(launches).IsNotNull();
            await Assert.That(launches!.Entries).IsEmpty();

            var demand = await demandSource.GetDemandAsync(host.PhysicalPool, 1, ct);
            await Assert.That(demand.Active).IsEqualTo(1L);

            var poolStore = await inspector.ReadPoolStoreAsync(ct);
            var poolSlice = poolStore.Slices.Single(s => s.PoolKey == host.PhysicalPool && s.Tenant == run.Tenant);
            await Assert.That(poolSlice.Active).IsEqualTo(1);

            Guid stopDecisionId = Guid.CreateVersion7();
            var stopRes = await workStop.RequestStopAsync(principal, jobKey, workId, stopDecisionId, "operator-stop-kernel", ct);
            await Assert.That(stopRes.Status).IsEqualTo(RemoteJobWorkStopStatus.Recorded);
            await Assert.That(stopRes.Audit).IsNotNull();
            await Assert.That(stopRes.Audit!.Outcome).IsEqualTo(OutcomeKindV1.Cancelled);

            var stopReplay = await workStop.RequestStopAsync(principal, jobKey, workId, stopDecisionId, "operator-stop-kernel", ct);
            await Assert.That(stopReplay.Status).IsEqualTo(RemoteJobWorkStopStatus.Recorded);

            releaseStep2.TrySetResult(true);
            await step2Exited.Task.WaitAsync(ct);
            await host.WaitForAsync(
                "open kernel slots drained after stop",
                async () => await OpenKernelSlotCountAsync(baseConn, run) == 0 ? Guid.NewGuid() : (Guid?)null);

            var fenceFlushRun = host.NewRun();
            await Assert.That(await host.Coordinator.StartAsync(fenceFlushRun, Json(1000), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct)).IsNotNull();
            var fenceFlushSettled = await WaitForSettledRunAsync(host, fenceFlushRun, useWorkflowKernel: true, ct);
            await Assert.That(fenceFlushSettled.TerminalOutcome).IsEqualTo(EdgeKind.Success);

            await Assert.That(Volatile.Read(ref step3Count)).IsEqualTo(0)
                .Because("stopping step 2 ends the kernel run and fences step 2's hand-off");

            var stoppedSnapshot = await host.ReadRunOrKernelAsync(run);
            await Assert.That(stoppedSnapshot).IsNotNull();
            await Assert.That(stoppedSnapshot!.TerminalOutcome).IsEqualTo(EdgeKind.Cancelled);

            var stoppedStatus = await statusByWorkId.FindStatusByWorkIdAsync(principal, jobKey, workId, ct);
            await Assert.That(stoppedStatus).IsNotNull();
            await Assert.That(stoppedStatus!.State).IsEqualTo(JobStateV1.Cancelled);

            var audit = await actionAudit.FindActionAuditAsync(principal, jobKey, workId, stopDecisionId, ct);
            await Assert.That(audit).IsNotNull();
            await Assert.That(audit!.Actor).IsEqualTo("producer");
            await Assert.That(audit.DecisionReason).IsEqualTo("operator-stop-kernel");
            await Assert.That(audit.Outcome).IsEqualTo(OutcomeKindV1.Cancelled);

            int activeCountAfter = Convert.ToInt32(await host.ExecuteEffectFixtureSqlAsync(
                "SELECT active_count FROM bifrost_allocation.pool WHERE pool = $1",
                host.PhysicalPool));
            await Assert.That(activeCountAfter).IsEqualTo(0);
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    [Test]
    public async Task SettledKernelRunHistoryListsAllThreeStepsWithTheirEffectScopes()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        string schema = "p" + Guid.NewGuid().ToString("N");
        var observedEffects = new ConcurrentQueue<Guid>();

        try
        {
            await using var host = await StartCarrierHostAsync(
                CompileThreeStepWorkflow(),
                schema,
                (input, context, _) =>
                {
                    observedEffects.Enqueue(context.EffectId);
                    return ValueTask.FromResult(input + 10);
                },
                useWorkflowKernel: true);

            var run = host.NewRun();
            await Assert.That(await host.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct)).IsNotNull();
            var settled = await WaitForSettledRunAsync(host, run, useWorkflowKernel: true, ct);
            await Assert.That(settled.TerminalOutcome).IsEqualTo(EdgeKind.Success);

            var historyReader = new WorkflowHistoryReader(host.Documents);
            var runId = WorkflowRunDocument.Key(run);
            var page1 = await historyReader.ReadAsync(run.Tenant, run.Scope, runId, after: 0, limit: 2, ct);
            await Assert.That(page1).IsNotNull();
            await Assert.That(page1!.HasMore).IsTrue();
            await Assert.That(page1.Entries.Count).IsEqualTo(2);

            var page2 = await historyReader.ReadAsync(run.Tenant, run.Scope, runId, after: page1.Entries[^1].Sequence, limit: 2, ct);
            await Assert.That(page2).IsNotNull();
            await Assert.That(page2!.HasMore).IsTrue();
            await Assert.That(page2.Entries.Count).IsEqualTo(2);
            var page3 = await historyReader.ReadAsync(run.Tenant, run.Scope, runId, after: page2.Entries[^1].Sequence, limit: 2, ct);
            await Assert.That(page3!.HasMore).IsFalse();

            var settledEntries = page1.Entries.Concat(page2.Entries).Concat(page3.Entries).ToArray();
            await Assert.That(settledEntries.Select(e => e.Sequence).SequenceEqual([1L, 2L, 3L, 4L, 5L])).IsTrue();
            await Assert.That(settledEntries[0].Kind).IsEqualTo("WorkflowStarted");
            await Assert.That(settledEntries[^1].Kind).IsEqualTo("WorkflowSucceeded");
            var allEntries = settledEntries.Skip(1).Take(3).ToArray();
            await Assert.That(allEntries.Select(e => e.Node).SequenceEqual(["first", "second", "third"])).IsTrue();

            var workerEffects = observedEffects.ToArray();
            await Assert.That(workerEffects.Length).IsEqualTo(3);
            await Assert.That(allEntries.Select(e => e.OccurrenceId).SequenceEqual(workerEffects)).IsTrue();
            await Assert.That(allEntries.Select(e => e.Detail).SequenceEqual(workerEffects.Select(g => g.ToString("N")))).IsTrue();

            await Assert.That(await historyReader.ReadAsync("other-tenant", run.Scope, runId, cancellationToken: ct)).IsNull();
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    [Test]
    public async Task ExecutionDeadlineSurvivesAKernelStartAndItsSuccessors()
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(60)));
        var ct = timeout.Token;
        string schema = "p" + Guid.NewGuid().ToString("N");
        try
        {
            await using var host = await StartCarrierHostAsync(
                CompileThreeStepWorkflow(), schema, (input, _, _) => ValueTask.FromResult(input + 10),
                useWorkflowKernel: true);
            var run = host.NewRun();
            var cutoff = DateTimeOffset.UtcNow.AddMinutes(2);
            var inputs = Inputs(cutoff.AddMinutes(1)) with { ExecutionDeadline = cutoff };
            var first = await host.Coordinator.StartAsync(run, Json(5), inputs, ct);
            await Assert.That(first?.ExecutionDeadline).IsEqualTo(cutoff);
            var settled = await WaitForSettledRunAsync(host, run, useWorkflowKernel: true, ct);
            await Assert.That(settled.TerminalOutcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(settled.State.GetInt32()).IsEqualTo(35);
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    [Test]
    public async Task GenerationTwoStartClosesInFlightKernelRunAndStartsNewGeneration()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        string schema = "p" + Guid.NewGuid().ToString("N");
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        var enteredGen1Step2 = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseGen1Step2 = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var gen1Step2Exited = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var gen1Step3Ran = new ConcurrentQueue<int>();

        try
        {
            await using var host = await StartCarrierHostAsync(
                CompileThreeStepWorkflow(),
                schema,
                async (input, _, token) =>
                {
                    if (input == 15)
                    {
                        enteredGen1Step2.TrySetResult(true);
                        try
                        {
                            await releaseGen1Step2.Task.WaitAsync(token);
                        }
                        finally
                        {
                            gen1Step2Exited.TrySetResult(true);
                        }
                    }
                    else if (input == 25)
                    {
                        gen1Step3Ran.Enqueue(input);
                    }

                    return input + 10;
                },
                limits: new AllocationLimits { Pool = 2, PerTenant = 2 },
                useWorkflowKernel: true);

            var gen1Run = host.NewRun();
            await Assert.That(await host.Coordinator.StartAsync(gen1Run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct)).IsNotNull();
            await enteredGen1Step2.Task.WaitAsync(ct);

            var gen2Run = gen1Run with { Generation = 2 };
            var gen2Inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
            var gen2FirstIntent = await host.Coordinator.StartAsync(gen2Run, Json(100), gen2Inputs, ct);
            await Assert.That(gen2FirstIntent).IsNotNull();

            string? gen1KernelStatus = (string?)await host.ExecuteEffectFixtureSqlAsync(
                "SELECT status FROM bifrost_server.workflow_run_generations WHERE tenant = $1 AND scope = $2 AND generation = 1",
                gen1Run.Tenant,
                gen1Run.Scope);
            await Assert.That(gen1KernelStatus).IsEqualTo("Superseded")
                .Because("generation-2 start closes the generation-1 kernel run row in the same transaction");

            releaseGen1Step2.TrySetResult(true);
            await gen1Step2Exited.Task.WaitAsync(ct);
            await host.WaitForAsync(
                "superseded gen1 open kernel slots drained",
                async () => await OpenKernelSlotCountAsync(baseConn, gen1Run) == 0 ? Guid.NewGuid() : (Guid?)null);

            var gen2Settled = await WaitForSettledRunAsync(host, gen2Run, useWorkflowKernel: true, ct);
            await Assert.That(gen2Settled.TerminalOutcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(gen2Settled.State.GetInt32()).IsEqualTo(130);

            var history = new WorkflowHistoryReader(host.Documents);
            var oldPage = await history.ReadAsync(gen1Run.Tenant, gen1Run.Scope, WorkflowRunDocument.Key(gen1Run), cancellationToken: ct);
            var newPage = await history.ReadAsync(gen2Run.Tenant, gen2Run.Scope, WorkflowRunDocument.Key(gen2Run), cancellationToken: ct);
            await Assert.That(oldPage!.Entries.Count(entry => entry.Kind == "StepDispatched")).IsEqualTo(2);
            await Assert.That(oldPage.Entries[^1].Kind).IsEqualTo("WorkflowSuperseded");
            await Assert.That(oldPage.Entries[^1].Detail).IsEqualTo("2");
            await Assert.That(newPage!.Entries.Count(entry => entry.Kind == "StepDispatched")).IsEqualTo(3);
            var replay = await host.Coordinator.StartAsync(gen2Run, Json(100), gen2Inputs, ct);
            await Assert.That(replay?.InvocationId).IsEqualTo(gen2FirstIntent!.InvocationId);
            await Assert.ThrowsAsync<WorkflowStartConflictException>(() => host.Coordinator.StartAsync(gen2Run, Json(99), gen2Inputs, ct));
            await Assert.That(await host.Coordinator.StartAsync(gen1Run, Json(99), gen2Inputs, ct)).IsNull();
            var generations = (long)(await host.ExecuteEffectFixtureSqlAsync(
                "SELECT count(*) FROM bifrost_server.workflow_run_generations WHERE tenant = $1 AND scope = $2",
                gen1Run.Tenant, gen1Run.Scope))!;
            await Assert.That(generations).IsEqualTo(2L);

            var fenceFlushRun = host.NewRun();
            await Assert.That(await host.Coordinator.StartAsync(fenceFlushRun, Json(1000), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct)).IsNotNull();
            var fenceFlushSettled = await WaitForSettledRunAsync(host, fenceFlushRun, useWorkflowKernel: true, ct);
            await Assert.That(fenceFlushSettled.TerminalOutcome).IsEqualTo(EdgeKind.Success);

            await Assert.That(gen1Step3Ran.IsEmpty).IsTrue()
                .Because("superseded generation-1 kernel run must never execute step 3");

            long remainingSlots = (long)(await host.ExecuteEffectFixtureSqlAsync(
                "SELECT count(*) FROM bifrost_server.workflow_slot WHERE pool = $1",
                host.PhysicalPool))!;
            await Assert.That(remainingSlots).IsEqualTo(0L);
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    [Test]
    public async Task TwoServicesInOneDatabaseSeeOnlyTheirOwnKernelRunsInInspectionAndCensus()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        string schemaAlpha = "p" + Guid.NewGuid().ToString("N");
        string schemaBeta = "p" + Guid.NewGuid().ToString("N");
        var compiledAlpha = CompileNamedThreeStepWorkflow("service-alpha");
        var compiledBeta = CompileNamedThreeStepWorkflow("service-beta");
        var holdAlpha = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseAlpha = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var holdBeta = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseBeta = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        try
        {
            await using var alphaHost = await StartKernelReadersHostAsync(
                compiledAlpha,
                schemaAlpha,
                async (input, _, token) =>
                {
                    if (input == 115)
                    {
                        holdAlpha.TrySetResult(true);
                        await releaseAlpha.Task.WaitAsync(token);
                    }

                    return input + 10;
                });
            await using var betaHost = await StartKernelReadersHostAsync(
                compiledBeta,
                schemaBeta,
                async (input, _, token) =>
                {
                    if (input == 215)
                    {
                        holdBeta.TrySetResult(true);
                        await releaseBeta.Task.WaitAsync(token);
                    }

                    return input + 10;
                });

            var alphaSettledRun = alphaHost.NewRun();
            var alphaOpenRun = alphaHost.NewRun();
            var betaSettledRun = betaHost.NewRun();
            var betaOpenRun = betaHost.NewRun();

            await alphaHost.Coordinator.StartAsync(alphaSettledRun, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct);
            await betaHost.Coordinator.StartAsync(betaSettledRun, Json(15), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct);
            _ = await WaitForSettledRunAsync(alphaHost, alphaSettledRun, useWorkflowKernel: true, ct);
            _ = await WaitForSettledRunAsync(betaHost, betaSettledRun, useWorkflowKernel: true, ct);

            await alphaHost.Coordinator.StartAsync(alphaOpenRun, Json(105), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct);
            await betaHost.Coordinator.StartAsync(betaOpenRun, Json(205), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct);
            await holdAlpha.Task.WaitAsync(ct);
            await holdBeta.Task.WaitAsync(ct);

            await using var alphaScope = alphaHost.Services.CreateAsyncScope();
            await using var betaScope = betaHost.Services.CreateAsyncScope();
            var alphaInspector = alphaScope.ServiceProvider.GetRequiredService<IWorkflowInspectionSource>();
            var betaInspector = betaScope.ServiceProvider.GetRequiredService<IWorkflowInspectionSource>();
            var alphaCensus = alphaScope.ServiceProvider.GetRequiredService<IWorkflowRunCensus>();
            var betaCensus = betaScope.ServiceProvider.GetRequiredService<IWorkflowRunCensus>();

            var flowKey = new VersionedKey("flow", 1);
            var alphaInspected = await alphaInspector.ReadWorkflowRunsAsync(flowKey, 10, ct);
            var betaInspected = await betaInspector.ReadWorkflowRunsAsync(flowKey, 10, ct);

            await Assert.That(alphaInspected.Select(r => r.Scope)).IsEquivalentTo([alphaOpenRun.Scope, alphaSettledRun.Scope]);
            await Assert.That(betaInspected.Select(r => r.Scope)).IsEquivalentTo([betaOpenRun.Scope, betaSettledRun.Scope]);

            var principal = new RemoteJobPrincipal { TenantId = "tenant-test", ActorId = "operator" };
            var alphaCensusRes = await alphaCensus.ReadAsync(principal, "service-alpha", tenant: null, activationId: null, ct);
            var betaCensusRes = await betaCensus.ReadAsync(principal, "service-beta", tenant: null, activationId: null, ct);

            await Assert.That(alphaCensusRes).IsNotNull();
            await Assert.That(alphaCensusRes!.Entries.Sum(e => e.Unfinished)).IsEqualTo(1L);
            await Assert.That(betaCensusRes).IsNotNull();
            await Assert.That(betaCensusRes!.Entries.Sum(e => e.Unfinished)).IsEqualTo(1L);

            releaseAlpha.TrySetResult(true);
            releaseBeta.TrySetResult(true);
            _ = await WaitForSettledRunAsync(alphaHost, alphaOpenRun, useWorkflowKernel: true, ct);
            _ = await WaitForSettledRunAsync(betaHost, betaOpenRun, useWorkflowKernel: true, ct);
        }
        finally
        {
            await DropCarrierSchemasAsync(schemaAlpha);
            await DropCarrierSchemasAsync(schemaBeta);
        }
    }

    [Test]
    public async Task EveryExcludedOrRefusedDr4ReaderAndWriterHandlesKernelRunsCleanly()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        string schema = "p" + Guid.NewGuid().ToString("N");
        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        var compiled = CompileThreeStepWorkflow();
        var holdStep2 = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseStep2 = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        try
        {
            await using var host = await StartKernelReadersHostAsync(
                compiled,
                schema,
                async (input, _, token) =>
                {
                    if (input == 15)
                    {
                        holdStep2.TrySetResult(true);
                        await releaseStep2.Task.WaitAsync(token);
                    }

                    return input + 10;
                });

            var run = host.NewRun();
            var firstIntent = await host.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct);
            await Assert.That(firstIntent).IsNotNull();
            await holdStep2.Task.WaitAsync(ct);

            Guid workId = (Guid)(await host.ExecuteEffectFixtureSqlAsync(
                "SELECT active_work_id FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2",
                run.Tenant,
                run.Scope))!;
            Guid activeInvocationId = Guid.Parse((string)(await host.ExecuteEffectFixtureSqlAsync(
                "SELECT staged_dispatch->>'i' FROM bifrost_server.workflow_run WHERE tenant = $1 AND scope = $2",
                run.Tenant,
                run.Scope))!);
            var principal = new RemoteJobPrincipal { TenantId = run.Tenant, ActorId = "producer" };
            var jobKey = new JobKeyV1("durable-proof", "execute", 1);

            await using var scope = host.Services.CreateAsyncScope();

            var remoteRerun = scope.ServiceProvider.GetRequiredService<IRemoteJobEffectFreeRerun>();
            var remoteRerunRes = await remoteRerun.IssueEffectFreeRerunAsync(
                principal,
                new EffectFreeRerunTarget { Job = jobKey, WorkId = workId, DecisionId = Guid.CreateVersion7() },
                new JobEffectFreeRerunRequestV1(1, "attempt-kernel-rerun"),
                ct);
            await Assert.That(remoteRerunRes.Status).IsEqualTo(RemoteJobEffectFreeRerunStatus.Ineligible);

            var localRerun = scope.ServiceProvider.GetRequiredService<DurableWorkReruns>();
            var mismatchedRerunRes = await localRerun.IssueAsync(
                principal,
                new WorkflowWorkRerun(firstIntent!.Address, workId, Guid.CreateVersion7(), 1, "mismatched-invocation-kernel-rerun"),
                ct);
            await Assert.That(mismatchedRerunRes.Status).IsEqualTo(WorkflowWorkRerunStatus.NotFound);

            var activeAddress = new DispatchAddress(run.Tenant, run.Scope, run.Generation, activeInvocationId);
            var localRerunRes = await localRerun.IssueAsync(
                principal,
                new WorkflowWorkRerun(activeAddress, workId, Guid.CreateVersion7(), 1, "attempt-local-kernel-rerun"),
                ct);
            await Assert.That(localRerunRes.Status).IsEqualTo(WorkflowWorkRerunStatus.Ineligible);

            await using (var conn = new NpgsqlConnection(baseConn))
            {
                await conn.OpenAsync(ct);
                await using var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, ct);
                var candidates = await PostgresAllocator.ReadSupervisionCandidatesAsync(tx, [host.PhysicalPool], Guid.Empty, 16, ct);
                await Assert.That(candidates).IsEmpty();
                await tx.CommitAsync(ct);
            }

            var effectReview = scope.ServiceProvider.GetRequiredService<IRemoteEffectReview>();
            var effectAudit = await effectReview.ReadAuditAsync(
                principal,
                new EffectReviewTarget { Job = jobKey, WorkId = workId, CaseId = Guid.CreateVersion7(), DecisionId = Guid.CreateVersion7() },
                ct);
            await Assert.That(effectAudit).IsNull();

            var reviewResolution = scope.ServiceProvider.GetRequiredService<IRemoteJobWorkReviewResolution>();
            var resolutionRes = await reviewResolution.ResolveReviewAsync(
                principal,
                jobKey,
                workId,
                Guid.CreateVersion7(),
                1,
                RemoteJobReviewOutcome.Cancelled,
                "cannot-resolve-kernel-run",
                ct);
            await Assert.That(resolutionRes.Status).IsEqualTo(RemoteJobWorkReviewResolutionStatus.NotFound);

            await Assert.ThrowsAsync<InvalidOperationException>(() => host.Coordinator.DeliverSignalAsync(
                run,
                new WorkflowSignal { Name = "external.sig", PayloadSchema = Schema, DeliveryKey = "sig-1" },
                Json(42),
                "operator-1",
                ct));
            var sigRes = await host.Coordinator.DeliverSignalAsync(
                run with { Scope = "unstarted-" + run.Scope },
                new WorkflowSignal { Name = "external.sig", PayloadSchema = Schema, DeliveryKey = "sig-1" },
                Json(42),
                "operator-1",
                ct);
            await Assert.That(sigRes.Status).IsEqualTo(DurableSignalDeliveryStatus.Ignored);
            await using (var query = host.Documents.QuerySession())
            {
                await Assert.That(await query.Query<WorkflowBufferedSignalDocument>().CountAsync(ct)).IsEqualTo(0);
            }

            int overdueUpdated = await ExecuteAsync(
                baseConn,
                """
                UPDATE bifrost_server.workflow_run
                SET staged_dispatch = jsonb_set(
                    staged_dispatch,
                    '{u}',
                    to_jsonb(to_char((clock_timestamp() - interval '1 minute') AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')))
                WHERE tenant = $1 AND scope = $2 AND lease_id IS NOT NULL
                """,
                run.Tenant,
                run.Scope);
            await Assert.That(overdueUpdated).IsEqualTo(1);

            var sweeper = host.Services.GetServices<IHostedService>().OfType<WorkflowPendingDeadlineSweeper>().Single();
            await using var dataSource = NpgsqlDataSource.Create(baseConn);
            int swept = await sweeper.SweepOverdueAsync(dataSource, host.Documents, ct);
            await Assert.That(swept).IsEqualTo(0);

            await using (var snapConn = await dataSource.OpenConnectionAsync(ct))
            {
                string sysId;
                string clusterName;
                string lsn;
                string timelineHex;
                await using (var posCmd = new NpgsqlCommand(
                    "SELECT (pg_control_system()).system_identifier::text, current_setting('cluster_name'), pg_current_wal_insert_lsn()::text, left(pg_walfile_name(pg_current_wal_insert_lsn()), 8)",
                    snapConn))
                await using (var posReader = await posCmd.ExecuteReaderAsync(ct))
                {
                    await posReader.ReadAsync(ct);
                    sysId = posReader.GetString(0);
                    clusterName = posReader.GetString(1);
                    lsn = posReader.GetString(2);
                    timelineHex = posReader.GetString(3);
                }

                var enrolledSchemas = new List<string> { schema + "doc", "bifrost_allocation", "bifrost_effects", "bifrost_server" };
                await using (var schedCheck = new NpgsqlCommand("SELECT to_regclass('bifrost_schedule.migration') IS NOT NULL", snapConn))
                {
                    if (await schedCheck.ExecuteScalarAsync(ct) is true)
                    {
                        enrolledSchemas.Add("bifrost_schedule");
                    }
                }

                uint timeline = uint.Parse(timelineHex, System.Globalization.NumberStyles.AllowHexSpecifier, System.Globalization.CultureInfo.InvariantCulture);
                var targetPos = new RecoveryPosition(sysId, timeline, lsn);
                var target = new RecoveryAssemblyTarget("backup-1", Digest("manifest"), targetPos, null, DateTimeOffset.UtcNow);
                var enrollment = new RecoverySnapshotEnrollment(
                    schema + "doc",
                    [.. enrolledSchemas],
                    ImmutableArray.Create("kernel-test-domain"));
                var witness = new RecoverySnapshotWitness(
                    target,
                    RecoverySnapshotRole.Protected,
                    clusterName,
                    "kernel-snap-1",
                    targetPos,
                    DateTimeOffset.UtcNow.AddDays(1),
                    enrollment,
                    WorkloadWritesSettled: true,
                    SourceDenied: false);
                var snapshot = await RecoveryPostgresSnapshot.ReadAsync(dataSource, witness, new AllowAllSnapshotAuthority(), ct);

                await Assert.That(snapshot.Components.Any(d => d.Kind == RecoveryReferenceKind.ActivationManifest && d.Scope == run.Tenant))
                    .IsTrue()
                    .Because("RecoveryPostgresSnapshot reads pinned activations from bifrost_server.workflow_run");
                var migrationManifest = snapshot.Components.Single(d => d.Kind == RecoveryReferenceKind.MigrationManifest);
                await Assert.That(migrationManifest.CanonicalJson).Contains("20261204000001_WorkflowKernel");
                await Assert.That(migrationManifest.CanonicalJson).Contains("workflow_run");
            }

            releaseStep2.TrySetResult(true);
            var settled = await WaitForSettledRunAsync(host, run, useWorkflowKernel: true, ct);
            await Assert.That(settled.TerminalOutcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(settled.State.GetInt32()).IsEqualTo(35);
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }

    private static Task<Fixture> StartKernelReadersHostAsync(
        CompiledService compiled,
        string schema,
        Func<int, JobAttemptContext, CancellationToken, ValueTask<int>> worker) =>
        Fixture.StartAsync(
            service: compiled,
            providerSchema: schema,
            physicalPool: Pool + schema,
            supervisedLimits: NewSupervisorLimits(),
            polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(15), MaxOwned = 8, ScanBatch = 16 },
            effects: true,
            effectPlan: new FixtureRerunEffectPlan(),
            inProcessWorker: worker,
            productionFastPath: true,
            operatorParity: true,
            searchAccess: new AllowAllKernelSearchAccess(),
            poolSearchAccess: new AllowAllKernelPoolSearchAccess(),
            rerunAccess: new AllowAllKernelRerunAccess(),
            useWorkflowKernel: true,
            configureHost: options =>
            {
                options.Services.AddBifrostWorkflowRunCensus<AllowAllKernelCensusAccess>();
            });

    private static CompiledService CompileNamedThreeStepWorkflow(string serviceName)
    {
        var definition = Service.Create(serviceName);
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical");
        var job = definition.Job("execute", 1, number, number).In(pool);
        job.Handler("durable.execute");
        definition.Workflow("flow", 1, number)
            .Dispatch("first", job, d => d.Request("durable.request", Project).Deadline("durable.deadline", Deadline).OnSuccess("durable.reduce", Reduce, "second"))
            .Dispatch("second", job, d => d.Request("durable.request", Project).Deadline("durable.deadline", Deadline).OnSuccess("durable.reduce", Reduce, "third"))
            .Dispatch("third", job, d => d.Request("durable.request", Project).Deadline("durable.deadline", Deadline).OnSuccess("durable.reduce", Reduce, "done"))
            .End("done");

        var compiler = ServiceCompiler.Compile(definition.Build());
        return compiler.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiler.Diagnostics));
    }

    private sealed class AllowAllKernelSearchAccess : IRemoteWorkflowSearchAccess
    {
        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, JobKeyV1 job, string scope, long generation, CancellationToken cancellationToken) =>
            ValueTask.FromResult(true);
    }

    private sealed class AllowAllKernelPoolSearchAccess : IRemoteWorkflowPoolSearchAccess
    {
        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, JobKeyV1 job, string physicalPool, CancellationToken cancellationToken) =>
            ValueTask.FromResult(true);
    }

    private sealed class AllowAllKernelRerunAccess : IWorkflowWorkRerunAccess
    {
        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, DispatchIntent intent, WorkflowWorkRerun rerun, CancellationToken cancellationToken) =>
            ValueTask.FromResult(true);
    }

    private sealed class AllowAllKernelCensusAccess : IWorkflowRunCensusAccess
    {
        public ValueTask<bool> AllowsAsync(RemoteJobPrincipal principal, string service, string? tenant, CancellationToken cancellationToken) =>
            ValueTask.FromResult(true);
    }

    private sealed class AllowAllSnapshotAuthority : IRecoveryInventoryAssemblyAuthority
    {
        public ValueTask<RecoverySnapshotWitness?> VerifySnapshotAsync(
            RecoveryAssemblyTarget target,
            RecoverySnapshotRole role,
            CancellationToken cancellationToken) =>
            ValueTask.FromResult<RecoverySnapshotWitness?>(null);

        public ValueTask<RecoveryRetainedReference?> ResolveComponentAsync(
            RecoveryComponentRequirement component,
            CancellationToken cancellationToken) =>
            ValueTask.FromResult<RecoveryRetainedReference?>(null);

        public ValueTask<RecoveryApplicationReferenceEvidence?> EnumerateApplicationReferencesAsync(
            string domain,
            RecoveryApplicationReferenceContext context,
            CancellationToken cancellationToken) =>
            ValueTask.FromResult<RecoveryApplicationReferenceEvidence?>(new RecoveryApplicationReferenceEvidence(
                domain,
                context.Witness.Target,
                context.Witness.Role,
                "evidence-1",
                ImmutableArray<RecoveryArtifactRegistration>.Empty,
                ImmutableArray.Create(Schema)));
    }
}
