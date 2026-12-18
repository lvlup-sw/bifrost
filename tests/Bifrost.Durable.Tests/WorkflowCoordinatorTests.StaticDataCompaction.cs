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
    public async Task WorkflowActivationDocumentIsWrittenOnceAndRunDocumentOffloadsStaticPayloads()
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
        await Assert.That(doc1.ActivationManifest).IsEqualTo(string.Empty);
        await Assert.That(doc1.InitialState).IsEqualTo(string.Empty);
        await Assert.That(doc2.ActivationManifest).IsEqualTo(string.Empty);
        await Assert.That(doc2.InitialState).IsEqualTo(string.Empty);

        using var query = fixture.Documents.QuerySession();
        var activations = await query.Query<WorkflowActivationDocument>().ToListAsync();
        await Assert.That(activations.Count).IsEqualTo(1);
        await Assert.That(activations[0].Id).IsEqualTo(doc1.Run.ActivationId);
        await Assert.That(activations[0].CanonicalJson.Length).IsGreaterThan(50);

        var seed1 = await query.LoadAsync<WorkflowRunSeedDocument>(doc1.Id);
        var seed2 = await query.LoadAsync<WorkflowRunSeedDocument>(doc2.Id);
        await Assert.That(seed1).IsNotNull();
        await Assert.That(seed2).IsNotNull();
        await Assert.That(seed1!.InitialState.GetInt32()).IsEqualTo(42);
        await Assert.That(seed2!.InitialState.GetInt32()).IsEqualTo(99);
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
    public async Task DirectFusedWorkflowWritesVisitDocumentOncePerTransitionAndPassesInspection()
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
            Guid runDocId = WorkflowRunDocument.Key(run);
            var started = await fixture.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct);
            await Assert.That(started).IsNotNull();

            await step2Entered.Task.WaitAsync(ct);

            await using (var midRunQuery = fixture.Documents.QuerySession())
            {
                var rawOpenDoc = await midRunQuery.LoadAsync<WorkflowRunDocument>(runDocId, ct);
                await Assert.That(rawOpenDoc).IsNotNull();
                await Assert.That(rawOpenDoc!.NextNode).IsEqualTo("second");
                await Assert.That(rawOpenDoc.TerminalOutcome).IsNull();
            }

            var inspection = fixture.Services.GetRequiredService<IWorkflowInspectionSource>();
            var inFlightRuns = await inspection.ReadWorkflowRunsAsync(run.Workflow, 10, ct);
            await Assert.That(inFlightRuns.Count).IsEqualTo(1);
            await Assert.That(inFlightRuns[0].NextNode).IsEqualTo("second");
            await Assert.That(inFlightRuns[0].TerminalOutcome).IsNull();

            releaseStep2.TrySetResult(true);

            await fixture.WaitForAsync("two-step direct workflow completion", async () =>
            {
                await using var query = fixture.Documents.QuerySession();
                var doc = await query.LoadAsync<WorkflowRunDocument>(runDocId, ct);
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
                "SELECT count(*) FROM bifrost_allocation.coordinator_record WHERE service_schema = $1 AND record_kind = 'run'",
                docSchema);

            await Assert.That((long)visitCount!).IsLessThanOrEqualTo(2L);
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
    public async Task ThreeStepInProcessWorkflowExecutesZeroIntermediateVisitOrRunSelectsAndMaterializesTerminalDocuments()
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
        long visitSelectsBefore = WorkflowActivationStore.LoadVisitsSelectCount;
        long runSelectsBefore = WorkflowActivationStore.LoadRunsWithCursorSelectCount;
        releaseStep1.TrySetResult(true);

        await fixture.WaitForAsync("three-step direct workflow completion", async () =>
        {
            await using var query = fixture.Documents.QuerySession();
            var doc = await query.LoadAsync<WorkflowRunDocument>(WorkflowRunDocument.Key(run), ct);
            return doc?.TerminalOutcome == EdgeKind.Success ? doc.LastTerminalInvocation : null;
        });

        long visitSelectsDelta = WorkflowActivationStore.LoadVisitsSelectCount - visitSelectsBefore;
        long runSelectsDelta = WorkflowActivationStore.LoadRunsWithCursorSelectCount - runSelectsBefore;
        await Assert.That(visitSelectsDelta).IsEqualTo(0L);
        await Assert.That(runSelectsDelta).IsEqualTo(0L);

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

        await Assert.That((long)visitCount!).IsEqualTo(3L);
        await Assert.That(updatedVisitCount).IsEqualTo(0L);
        await Assert.That((long)resultCount!).IsEqualTo(3L);

        await using var verifyQuery = fixture.Documents.QuerySession();
        var settledRun = await verifyQuery.LoadAsync<WorkflowRunDocument>(WorkflowRunDocument.Key(run), ct);
        await Assert.That(settledRun).IsNotNull();
        await Assert.That(settledRun!.TerminalOutcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(settledRun.Revision).IsEqualTo(4L);
        await Assert.That(settledRun.State.GetInt32()).IsEqualTo(35);
    }

    [Test]
    [NotInParallel]
    public async Task ConcurrentCursorRevisionAdvanceMidStepInvalidatesResidentSnapshotViaCasAndFallsBackToAuthoritativeReload()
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
        Guid runDocId = WorkflowRunDocument.Key(run);
        var started = await fixture.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct);
        await Assert.That(started).IsNotNull();

        await step1Entered.Task.WaitAsync(ct);
        long casMissBefore = WorkflowActivationStore.CursorCasMissFallbackCount;
        long runSelectsBefore = WorkflowActivationStore.LoadRunsWithCursorSelectCount;

        string docSchema = fixture.Documents.Options.DatabaseSchemaName;
        var updatedRows = await fixture.ExecuteEffectFixtureSqlAsync(
            """
            UPDATE bifrost_allocation.coordinator_record
            SET sequence = sequence + 1,
                payload = jsonb_set(payload, '{Revision}', to_jsonb(sequence + 1))
            WHERE service_schema = $1 AND record_kind = 'run' AND run_id = $2
            RETURNING sequence
            """,
            docSchema,
            runDocId);
        await Assert.That((long)updatedRows!).IsEqualTo(2L);

        releaseStep1.TrySetResult(true);

        await fixture.WaitForAsync("three-step workflow completion after CAS fallback", async () =>
        {
            await using var query = fixture.Documents.QuerySession();
            var doc = await query.LoadAsync<WorkflowRunDocument>(runDocId, ct);
            return doc?.TerminalOutcome == EdgeKind.Success ? doc.LastTerminalInvocation : null;
        });

        await Assert.That(WorkflowActivationStore.CursorCasMissFallbackCount).IsGreaterThan(casMissBefore);
        await Assert.That(WorkflowActivationStore.LoadRunsWithCursorSelectCount).IsGreaterThan(runSelectsBefore);
        await Assert.That(Volatile.Read(ref step1Executions)).IsEqualTo(1);

        await using var verifyQuery = fixture.Documents.QuerySession();
        var settledRun = await verifyQuery.LoadAsync<WorkflowRunDocument>(runDocId, ct);
        await Assert.That(settledRun).IsNotNull();
        await Assert.That(settledRun!.TerminalOutcome).IsEqualTo(EdgeKind.Success);
        await Assert.That(settledRun.Revision).IsEqualTo(5L);
        await Assert.That(settledRun.State.GetInt32()).IsEqualTo(35);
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
            Guid runDocId;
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
                runDocId = WorkflowRunDocument.Key(run);
                var started = await host1.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct);
                await Assert.That(started).IsNotNull();

                await step2EnteredOnHost1.Task.WaitAsync(ct);

                string docSchema = host1.Documents.Options.DatabaseSchemaName;
                var midRunVisitCount = await host1.ExecuteEffectFixtureSqlAsync(
                    "SELECT count(*) FROM bifrost_allocation.visit_record WHERE service_schema = $1",
                    docSchema);
                await Assert.That((long)midRunVisitCount!).IsEqualTo(1L);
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
                    await using var query = host2.Documents.QuerySession();
                    var doc = await query.LoadAsync<WorkflowRunDocument>(runDocId, ct);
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

                await Assert.That((long)finalVisitCount!).IsEqualTo(3L);
                await Assert.That(updatedVisitCount).IsEqualTo(0L);
                await Assert.That((long)finalResultCount!).IsEqualTo(3L);

                await using var verifyQuery = host2.Documents.QuerySession();
                var settledRun = await verifyQuery.LoadAsync<WorkflowRunDocument>(runDocId, ct);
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

    private static CompiledService CompileThreeStepWorkflow()
    {
        var definition = Service.Create("durable-proof");
        var number = new Schema<int>(Schema);
        var pool = definition.Pool("logical");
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
