// =============================================================================
// <copyright file="WorkflowCoordinatorTests.StaticDataCompaction.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using Bifrost.Builders;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task KernelRunsPinOneActivationAndPreserveDistinctInitialStates()
    {
        await using var fixture = await Fixture.StartAsync();
        var run1 = fixture.NewRun();
        var run2 = fixture.NewRun();
        var inputs = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));

        _ = await fixture.Coordinator.StartAsync(run1, Json(42), inputs);
        _ = await fixture.Coordinator.StartAsync(run2, Json(99), inputs);

        _ = await fixture.Coordinator.StartAsync(run1, Json(42), inputs);
        await Assert.ThrowsAsync<WorkflowStartConflictException>(
            () => fixture.Coordinator.StartAsync(run1, Json(43), inputs));

        var doc1 = (await fixture.ReadRunAsync(run1))!;
        var doc2 = (await fixture.ReadRunAsync(run2))!;
        await Assert.That(doc1.InitialState).IsEqualTo("42");
        await Assert.That(doc2.InitialState).IsEqualTo("99");
        await Assert.That(doc2.ActivationManifest).IsEqualTo(string.Empty);
        var catalog = fixture.Services.GetRequiredService<WorkflowActivationCatalog>();
        await Assert.That(catalog.Activations.Count()).IsEqualTo(1);
        await Assert.That(catalog.Current.Manifest.Identity).IsEqualTo(doc1.Run.ActivationId);
        await Assert.That(catalog.Current.Manifest.CanonicalJson.Length).IsGreaterThan(50);
        await Assert.That(doc2.Run.ActivationId).IsEqualTo(doc1.Run.ActivationId);
        await Assert.That((await fixture.ReadRunsAsync()).Count).IsEqualTo(2);
    }

    [Test]
    public async Task WorkflowResultDocumentStoresNativeJsonbPayloadAndVerifiesAuthenticDigest()
    {
        await using var fixture = await Fixture.StartAsync();
        var run = fixture.NewRun();
        var intent = (await fixture.Coordinator.StartAsync(run, Json(0), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        var receipt = (await fixture.Dispatcher.AdmitAsync(new(intent.Address))).Receipt!;
        var lease = (await fixture.ClaimAsync(run.Tenant, receipt.WorkId))!;
        var completed = await fixture.Writer.CompleteAsync(
            intent.Address,
            receipt.WorkId,
            lease.LeaseId,
            new AllocationOutcome(AllocationOutcomeKind.Succeeded),
            new DurableTypedResult(Schema, Json(77)));

        await Assert.That(completed.Status).IsEqualTo(OutcomeStatus.Applied);
        string resultKey = $"{receipt.WorkId:N}:{completed.Receipt!.Revision}";
        string docSchema = fixture.Documents.Options.DatabaseSchemaName;
        var kindObj = await fixture.ExecuteEffectFixtureSqlAsync(
            "SELECT jsonb_typeof(payload->'Payload') FROM bifrost_allocation.work_result WHERE service_schema = $2 AND result_id = $1",
            resultKey,
            docSchema);
        var legacyJsonText = await fixture.ExecuteEffectFixtureSqlAsync(
            "SELECT payload->>'Json' FROM bifrost_allocation.work_result WHERE service_schema = $2 AND result_id = $1",
            resultKey,
            docSchema);

        await Assert.That(kindObj as string).IsEqualTo("number");
        await Assert.That(legacyJsonText as string).IsEqualTo(string.Empty);

        var notice = new OutcomeNotification(intent.Address, receipt.WorkId, completed.Receipt.Revision);
        var resumed = await fixture.Coordinator.ResumeAsync(notice);
        await Assert.That(resumed.Disposition).IsEqualTo(ContinuationDisposition.Selected);
    }

    [Test]
    public async Task DirectFusedWorkflowCheckpointsEachDispatchOnceAndPassesInspection()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;

        var step2Entered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseStep2 = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var fixture = await Fixture.StartAsync(
            supervisedLimits: NewSupervisorLimits(),
            polling: new SupervisorPollingPolicy
            {
                Interval = TimeSpan.FromMilliseconds(15),
                MaxOwned = 8,
                ScanBatch = 16,
            },
            effects: true,
            effectPlan: new FixtureRerunEffectPlan(),
            inProcessWorker: async (input, _, token) =>
            {
                if (input == 15)
                {
                    step2Entered.TrySetResult(true);
                    await releaseStep2.Task.WaitAsync(token);
                }

                return input + 10;
            },
            productionFastPath: true);

        try
        {
            var run = fixture.NewRun();
            var started = await fixture.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct);
            await Assert.That(started).IsNotNull();

            await step2Entered.Task.WaitAsync(ct);

            var openRun = await fixture.ReadRunAsync(run);
            await Assert.That(openRun).IsNotNull();
            await Assert.That(openRun!.NextNode).IsEqualTo("second");
            await Assert.That(openRun.TerminalOutcome).IsNull();

            var inspection = fixture.Services.GetRequiredService<IWorkflowInspectionSource>();
            var inFlightRuns = await inspection.ReadWorkflowRunsAsync(run.Workflow, 10, ct);
            await Assert.That(inFlightRuns.Count).IsEqualTo(1);
            await Assert.That(inFlightRuns[0].NextNode).IsEqualTo("second");
            await Assert.That(inFlightRuns[0].TerminalOutcome).IsNull();

            releaseStep2.TrySetResult(true);

            await fixture.WaitForAsync("two-step direct workflow completion", async () =>
            {
                var doc = await fixture.ReadRunAsync(run);
                return doc?.TerminalOutcome == EdgeKind.Success ? doc.LastTerminalInvocation : null;
            });

            string docSchema = fixture.Documents.Options.DatabaseSchemaName;
            var visitCount = await fixture.ExecuteEffectFixtureSqlAsync(
                "SELECT count(*) FROM bifrost_allocation.visit_record WHERE service_schema = $1",
                docSchema);
            var updatedVisitCount = await fixture.ExecuteEffectFixtureSqlAsync(
                "SELECT count(*) FROM bifrost_allocation.visit_record WHERE service_schema = $1 AND xmax <> 0",
                docSchema);
            var cursorCount = await fixture.ExecuteEffectFixtureSqlAsync(
                "SELECT count(*) FROM bifrost_server.workflow_run WHERE service_schema = $1",
                docSchema);

            await Assert.That((long)visitCount!).IsEqualTo(0L);
            await Assert.That(await fixture.CountDispatchedStepsAsync()).IsEqualTo(2L);
            await Assert.That(updatedVisitCount).IsEqualTo(0L);
            await Assert.That(cursorCount).IsEqualTo(1L);

            var inspectedRuns = await inspection.ReadWorkflowRunsAsync(run.Workflow, 10, ct);
            await Assert.That(inspectedRuns.Count).IsEqualTo(1);
            await Assert.That(inspectedRuns[0].TerminalOutcome).IsEqualTo(EdgeKind.Success);
            await Assert.That(inspectedRuns[0].NextNode).IsNull();
        }
        finally
        {
            releaseStep2.TrySetResult(true);
        }
    }

    [Test]
    [NotInParallel]
    public async Task ThreeStepInProcessWorkflowCommitsOnlyCheckpointsAndTerminalState()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;

        var step1Entered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseStep1 = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var fixture = await Fixture.StartAsync(
            service: CompileThreeStepWorkflow(),
            supervisedLimits: NewSupervisorLimits(),
            polling: new SupervisorPollingPolicy
            {
                Interval = TimeSpan.FromMilliseconds(15),
                MaxOwned = 8,
                ScanBatch = 16,
            },
            effects: true,
            effectPlan: new FixtureRerunEffectPlan(),
            inProcessWorker: async (input, _, token) =>
            {
                if (input == 5)
                {
                    step1Entered.TrySetResult(true);
                    await releaseStep1.Task.WaitAsync(token);
                }

                return input + 10;
            },
            productionFastPath: true);

        var run = fixture.NewRun();
        var started = await fixture.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct);
        await Assert.That(started).IsNotNull();

        await step1Entered.Task.WaitAsync(ct);
        releaseStep1.TrySetResult(true);

        await fixture.WaitForAsync("three-step direct workflow completion", async () =>
        {
            var doc = await fixture.ReadRunAsync(run);
            return doc?.TerminalOutcome == EdgeKind.Success ? doc.LastTerminalInvocation : null;
        });

        await Assert.That(await fixture.CountDispatchedStepsAsync()).IsEqualTo(3L);

        string docSchema = fixture.Documents.Options.DatabaseSchemaName;
        var visitCount = await fixture.ExecuteEffectFixtureSqlAsync(
            "SELECT count(*) FROM bifrost_allocation.visit_record WHERE service_schema = $1",
            docSchema);
        var updatedVisitCount = await fixture.ExecuteEffectFixtureSqlAsync(
            "SELECT count(*) FROM bifrost_allocation.visit_record WHERE service_schema = $1 AND xmax <> 0",
            docSchema);
        var resultCount = await fixture.ExecuteEffectFixtureSqlAsync(
            "SELECT count(*) FROM bifrost_allocation.work_result WHERE service_schema = $1",
            docSchema);

        await Assert.That((long)visitCount!).IsEqualTo(0L);
        await Assert.That(updatedVisitCount).IsEqualTo(0L);
        await Assert.That((long)resultCount!).IsEqualTo(0L);
        var settledRun = await fixture.ReadRunAsync(run);
        await Assert.That(settledRun).IsNotNull();
        await Assert.That(settledRun!.TerminalOutcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(settledRun.Revision).IsEqualTo(4L);
        await Assert.That(settledRun.State.GetInt32()).IsEqualTo(35);
    }

    [Test]
    [NotInParallel]
    public async Task ConcurrentCancellationAdvancesTheRevisionAndFencesTheResidentSnapshot()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;

        var step1Entered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseStep1 = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        int step1Executions = 0;

        await using var fixture = await Fixture.StartAsync(
            service: CompileThreeStepWorkflow(),
            supervisedLimits: NewSupervisorLimits(),
            polling: new SupervisorPollingPolicy
            {
                Interval = TimeSpan.FromMilliseconds(15),
                MaxOwned = 8,
                ScanBatch = 16,
            },
            effects: true,
            effectPlan: new FixtureRerunEffectPlan(),
            inProcessWorker: async (input, _, token) =>
            {
                if (input == 5)
                {
                    Interlocked.Increment(ref step1Executions);
                    step1Entered.TrySetResult(true);
                    await releaseStep1.Task.WaitAsync(token);
                }

                return input + 10;
            },
            productionFastPath: true);

        var run = fixture.NewRun();
        var started = await fixture.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct);
        await Assert.That(started).IsNotNull();

        await step1Entered.Task.WaitAsync(ct);
        var active = (await fixture.ReadRunAsync(run))!;
        await Assert.That(active.Revision).IsEqualTo(1L);
        await fixture.Coordinator.CancelRunAsync(active.Run, "owner", false, ct);
        releaseStep1.TrySetResult(true);
        var replacement = run with { Generation = run.Generation + 1 };
        await fixture.Coordinator.StartAsync(replacement, Json(6), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct);
        var settled = await WaitForSettledRunAsync(fixture, replacement, ct);
        var fenced = (await fixture.ReadRunAsync(run))!;
        await Assert.That(Volatile.Read(ref step1Executions)).IsEqualTo(1);
        await Assert.That(fenced.Revision).IsEqualTo(2L);
        await Assert.That(fenced.TerminalOutcome).IsEqualTo(EdgeKind.Cancelled);
        await Assert.That(fenced.State.GetInt32()).IsEqualTo(5);
        await Assert.That(settled.TerminalOutcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(settled.Revision).IsEqualTo(4L);
        await Assert.That(settled.State.GetInt32()).IsEqualTo(36);
    }

    [Test]
    public async Task MidRunHostRestartAfterFastPathStepOneRecoversFromCursorAndResumesStepTwoWithoutRerunningStepOne()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var ct = timeout.Token;

        string sharedSchema = "p" + Guid.NewGuid().ToString("N");
        string sharedPool = Pool + sharedSchema;
        var compiled = CompileThreeStepWorkflow();
        int step1Completions = 0;
        var host2Inputs = new ConcurrentQueue<int>();
        var step2EnteredOnHost1 = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var holdStep2OnHost1 = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        string baseConn = Environment.GetEnvironmentVariable(ConnectionVariable)!;
        try
        {
            WorkflowRunIdentity run;
            await using (var host1 = await Fixture.StartAsync(
                service: compiled,
                providerSchema: sharedSchema,
                physicalPool: sharedPool,
                supervisedLimits: NewSupervisorLimits(),
                polling: new SupervisorPollingPolicy
                {
                    Interval = TimeSpan.FromMilliseconds(15),
                    MaxOwned = 8,
                    ScanBatch = 16,
                },
                effects: true,
                effectPlan: new FixtureRerunEffectPlan(),
                inProcessWorker: async (input, _, token) =>
                {
                    if (input == 5)
                    {
                        Interlocked.Increment(ref step1Completions);
                        return input + 10;
                    }

                    step2EnteredOnHost1.TrySetResult(true);
                    await holdStep2OnHost1.Task.WaitAsync(token);
                    return input + 10;
                },
                productionFastPath: true))
            {
                run = host1.NewRun();
                var started = await host1.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct);
                await Assert.That(started).IsNotNull();

                await step2EnteredOnHost1.Task.WaitAsync(ct);

                await Assert.That(await host1.CountDispatchedStepsAsync()).IsEqualTo(2L);
                await Assert.That((await host1.ReadRunAsync(run))!.NextNode).IsEqualTo("second");
            }

            await using (var host2 = await Fixture.StartAsync(
                service: compiled,
                providerSchema: sharedSchema,
                physicalPool: sharedPool,
                supervisedLimits: NewSupervisorLimits(),
                polling: new SupervisorPollingPolicy
                {
                    Interval = TimeSpan.FromMilliseconds(15),
                    MaxOwned = 8,
                    ScanBatch = 16,
                },
                effects: true,
                effectPlan: new FixtureRerunEffectPlan(),
                inProcessWorker: (input, _, _) =>
                {
                    if (input == 5)
                    {
                        Interlocked.Increment(ref step1Completions);
                    }

                    host2Inputs.Enqueue(input);
                    return ValueTask.FromResult(input + 10);
                },
                productionFastPath: true))
            {
                await host2.WaitForAsync("recovered three-step workflow completion on host2", async () =>
                {
                    var doc = await host2.ReadRunAsync(run);
                    return doc?.TerminalOutcome == EdgeKind.Success ? doc.LastTerminalInvocation : null;
                });

                await Assert.That(Volatile.Read(ref step1Completions)).IsEqualTo(1);
                await Assert.That(host2Inputs.ToArray().SequenceEqual([15, 25])).IsTrue();

                string docSchema = host2.Documents.Options.DatabaseSchemaName;
                var finalVisitCount = await host2.ExecuteEffectFixtureSqlAsync(
                    "SELECT count(*) FROM bifrost_allocation.visit_record WHERE service_schema = $1",
                    docSchema);
                var updatedVisitCount = await host2.ExecuteEffectFixtureSqlAsync(
                    "SELECT count(*) FROM bifrost_allocation.visit_record WHERE service_schema = $1 AND xmax <> 0",
                    docSchema);
                var finalResultCount = await host2.ExecuteEffectFixtureSqlAsync(
                    "SELECT count(*) FROM bifrost_allocation.work_result WHERE service_schema = $1",
                    docSchema);

                await Assert.That(await host2.CountDispatchedStepsAsync()).IsEqualTo(3L);
                await Assert.That((long)finalVisitCount!).IsEqualTo(0L);
                await Assert.That(updatedVisitCount).IsEqualTo(0L);
                await Assert.That((long)finalResultCount!).IsEqualTo(0L);
                var settledRun = await host2.ReadRunAsync(run);
                await Assert.That(settledRun).IsNotNull();
                await Assert.That(settledRun!.TerminalOutcome).IsEqualTo(EdgeKind.Success);
                await Assert.That(settledRun.Revision).IsEqualTo(4L);
                await Assert.That(settledRun.State.GetInt32()).IsEqualTo(35);
            }
        }
        finally
        {
            await using var cleanupConn = new NpgsqlConnection(baseConn);
            await cleanupConn.OpenAsync(CancellationToken.None);
            await using var dropCmd = new NpgsqlCommand(
                $"DROP SCHEMA IF EXISTS \"{sharedSchema}doc\", \"{sharedSchema}msg\", \"{sharedSchema}queue\" CASCADE",
                cleanupConn);
            await dropCmd.ExecuteNonQueryAsync(CancellationToken.None);
        }
    }

    private static CompiledService CompileThreeStepWorkflow(bool fifo = false)
    {
        var definition = Service.Create("durable-proof");
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical");
        if (fifo)
        {
            pool.OrderBy(PoolOrdering.FirstInFirstOut);
        }

        var job = definition.Job("execute", 1, number, number).In(pool);
        job.Handler("durable.execute");
        definition.Workflow("flow", 1, number)
            .Dispatch("first", job, dispatch => dispatch
                .Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "second"))
            .Dispatch("second", job, dispatch => dispatch
                .Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "third"))
            .Dispatch("third", job, dispatch => dispatch
                .Request("durable.request", Project)
                .Deadline("durable.deadline", Deadline)
                .OnSuccess("durable.reduce", Reduce, "done"))
            .End("done");

        var compiler = ServiceCompiler.Compile(definition.Build());
        return compiler.Service ?? throw new InvalidOperationException(string.Join(Environment.NewLine, compiler.Diagnostics));
    }
}
