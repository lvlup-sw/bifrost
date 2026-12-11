// =============================================================================
// <copyright file="WorkflowCoordinatorTests.StaticDataCompaction.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Bifrost.Services;
using Marten;
using Microsoft.Extensions.DependencyInjection;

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
            $"SELECT jsonb_typeof(data->'Payload') FROM {docSchema}.mt_doc_workflowresultdocument WHERE id = $1",
            resultKey);
        var legacyJsonText = await fixture.ExecuteEffectFixtureSqlAsync(
            $"SELECT data->>'Json' FROM {docSchema}.mt_doc_workflowresultdocument WHERE id = $1",
            resultKey);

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
            inProcessWorker: (input, _, _) => ValueTask.FromResult(input + 10),
            productionFastPath: true);

        var run = fixture.NewRun();
        var started = await fixture.Coordinator.StartAsync(run, Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct);
        await Assert.That(started).IsNotNull();

        await fixture.WaitForAsync("two-step direct workflow completion", async () =>
        {
            await using var query = fixture.Documents.QuerySession();
            var doc = await query.LoadAsync<WorkflowRunDocument>(WorkflowRunDocument.Key(run), ct);
            return doc?.TerminalOutcome == EdgeKind.Success ? doc.LastTerminalInvocation : null;
        });

        string docSchema = fixture.Documents.Options.DatabaseSchemaName;
        var visitCount = await fixture.ExecuteEffectFixtureSqlAsync(
            $"SELECT count(*) FROM {docSchema}.mt_doc_workflowvisitdocument");
        var updatedVisitCount = await fixture.ExecuteEffectFixtureSqlAsync(
            $"SELECT count(*) FROM {docSchema}.mt_doc_workflowvisitdocument WHERE xmax <> 0");
        var cursorCount = await fixture.ExecuteEffectFixtureSqlAsync(
            $"SELECT count(*) FROM {docSchema}.workflow_run_cursor");

        await Assert.That((long)visitCount!).IsLessThanOrEqualTo(2L);
        await Assert.That(updatedVisitCount).IsEqualTo(0L);
        await Assert.That(cursorCount).IsEqualTo(1L);

        var inspection = fixture.Services.GetRequiredService<IWorkflowInspectionSource>();
        var inspectedRuns = await inspection.ReadWorkflowRunsAsync(run.Workflow, 10, ct);
        await Assert.That(inspectedRuns.Count).IsEqualTo(1);
        await Assert.That(inspectedRuns[0].TerminalOutcome).IsEqualTo(EdgeKind.Success);
    }
}
