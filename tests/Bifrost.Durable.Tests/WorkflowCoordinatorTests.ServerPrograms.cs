// =============================================================================
// <copyright file="WorkflowCoordinatorTests.ServerPrograms.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Registry;

namespace Bifrost.Durable.Tests;

/// <summary>
/// The planner of published programs on the server host (task 5.1). It runs the planning functions of the embedded
/// host on an activation that it makes from the bytes of a program, so a failed decision of a published program has
/// the same evidence and the same move to review on both hosts (DR-5).
/// </summary>
public sealed partial class WorkflowCoordinatorTests
{
    /// <summary>
    /// The success expression of a published program evaluates more nodes than one transition may. The server planner
    /// moves the run to review with the limit as its evidence, and keeps the state of the step. Publication and the
    /// resolver refuse such a program, so the host meets it only from bytes stored under other limits; the test builds
    /// it past the cost check. The control is the failure outcome of the same step, whose route is cheap: it ends the
    /// run as failed and records no evidence.
    /// </summary>
    [Test]
    public async Task TheServerPlannerMovesAStepOverTheNodeLimitToReviewWithTheLimitAsEvidence()
    {
        var compiled = EmitPastTheCostCheck(OverLimitDocument().ToJsonString());
        await Assert.That(ProgramRegistry.CompileProgram(System.Text.Encoding.UTF8.GetBytes(compiled.PortableJson))).IsNull();
        var program = ServerProgram.Create(new ResolvedProgram.Published("tenant-limit", compiled));
        var run = program.Run("limit-scope", 1, "over-limit", 1);
        var state = Parse("""{"count":3}""");

        var review = program.PlanStepOutcome(
            run, 1, "work", state, ImmutableDictionary<string, int>.Empty, Guid.CreateVersion7(), Guid.CreateVersion7(),
            new AllocationOutcome(AllocationOutcomeKind.Succeeded), new DurableTypedResult(Schema, Parse("6")), DateTimeOffset.UtcNow, out _);
        await Assert.That(review!.Status).IsEqualTo("ReviewRequired");
        await Assert.That(review.Failure!.Reason).Contains("more than 16384 nodes");
        await Assert.That(review.StateElement.GetProperty("count").GetInt32()).IsEqualTo(3);
        await Assert.That(review.SideRecords!.Count).IsEqualTo(1);

        var failed = program.PlanStepOutcome(
            run, 1, "work", state, ImmutableDictionary<string, int>.Empty, Guid.CreateVersion7(), Guid.CreateVersion7(),
            new AllocationOutcome(AllocationOutcomeKind.Failed, Reason: "boom"), null, DateTimeOffset.UtcNow, out _);
        await Assert.That(failed!.Status).IsEqualTo("Failed");
        await Assert.That(failed.Failure).IsNull();
    }

    /// <summary>
    /// A result that does not fit the result schema of the job is evidence, and the outcome becomes a final failure
    /// (DR-5): the run takes its failure route and records why. The control is a result that fits.
    /// </summary>
    [Test]
    public async Task TheServerPlannerTurnsAResultThatDoesNotFitIntoAFailureWithEvidence()
    {
        var compiled = EmitPastTheCostCheck(OverLimitDocument().ToJsonString());
        var program = ServerProgram.Create(new ResolvedProgram.Published("tenant-unfit", compiled));
        var run = program.Run("unfit-scope", 1, "over-limit", 1);

        var unfit = program.PlanStepOutcome(
            run, 1, "work", Parse("""{"count":3}"""), ImmutableDictionary<string, int>.Empty, Guid.CreateVersion7(), Guid.CreateVersion7(),
            new AllocationOutcome(AllocationOutcomeKind.Succeeded), new DurableTypedResult(Schema, Parse("\"six\"")), DateTimeOffset.UtcNow, out _);
        await Assert.That(unfit!.Status).IsEqualTo("Failed");
        await Assert.That(unfit.SideRecords!.Count).IsEqualTo(1);
    }
}
