using Strategos.Abstractions;
using Strategos.Attributes;
using Strategos.Steps;
using Strategos.Steps.Declarations;

namespace Strategos.Generators.Behavioral.Tests.PlanValues;

/// <summary>Checks that generated runtime definitions observe values from the authored plan.</summary>
public sealed class StepPlanValueTests
{
    [Test]
    public async Task DefinitionUsesAlreadyInitializedApprovalMetadata()
    {
        var review = (StepReview<SnapshotState, Auditor>)SnapshotWorkflowDefinition.Plan.Steps[1];
        var marker = review.Metadata.Single().Value;
        var first = SnapshotWorkflowDefinition.Definition.ApprovalPoints.Single().Configuration.StaticMetadata["marker"];
        var second = SnapshotWorkflowDefinition.Definition.ApprovalPoints.Single().Configuration.StaticMetadata["marker"];
        await Assert.That(ReferenceEquals(marker, first)).IsTrue();
        await Assert.That(ReferenceEquals(marker, second)).IsTrue();
        await Assert.That(SnapshotWorkflowDefinition.FactoryCalls).IsEqualTo(1);
    }
}

[WorkflowState]
public sealed record SnapshotState : IWorkflowState
{
    public Guid WorkflowId { get; init; }
}

public class OpenSnapshot : IWorkflowStep<SnapshotState>
{
    public Task<StepResult<SnapshotState>> ExecuteAsync(SnapshotState state, StepContext context, CancellationToken cancellationToken) =>
        Task.FromResult(StepResult<SnapshotState>.FromState(state));
}

public sealed class CloseSnapshot : OpenSnapshot;

public sealed class Auditor;

[Workflow("snapshot")]
public static partial class SnapshotWorkflowDefinition
{
    internal static int FactoryCalls { get; private set; }

    internal static StepPlan<SnapshotState> Plan { get; } = new()
    {
        Steps =
        [
            new RunStep<SnapshotState, OpenSnapshot>(),
            new StepReview<SnapshotState, Auditor>
            {
                Prompt = "Review the snapshot.",
                Metadata = [new() { Key = "marker", Value = NewMarker() }],
            },
            new RunStep<SnapshotState, CloseSnapshot>(),
        ],
    };

    private static object NewMarker()
    {
        FactoryCalls++;
        return new object();
    }
}
