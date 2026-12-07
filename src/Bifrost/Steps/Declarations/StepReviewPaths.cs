using System.Collections.Immutable;

namespace Strategos.Steps.Declarations;

/// <summary>A standalone approval rejection path with its configured step occurrences and completion flag.</summary>
public sealed class StepRejectionPath<TState> where TState : class, IWorkflowState
{
    /// <summary>Lists the steps to run after a rejection. Use Complete to mark the path as terminal.</summary>
    public required ImmutableArray<StepPlanNode<TState>> Steps { get; init; }

    /// <summary>Builds the rejection definition for inspection or composition.</summary>
    public ApprovalRejectionDefinition Compile()
    {
        var builder = new ApprovalRejectionBuilder<TState>();
        new StepPlanCompiler<TState>().Path(Steps, builder);
        return builder.Build();
    }
}

/// <summary>A standalone approval timeout path, including any reviews to which the request escalates.</summary>
public sealed class StepEscalationPath<TState> where TState : class, IWorkflowState
{
    /// <summary>Lists the steps and nested reviews in the escalation.</summary>
    public required ImmutableArray<StepPlanNode<TState>> Steps { get; init; }

    /// <summary>Builds the escalation definition for inspection or composition.</summary>
    public ApprovalEscalationDefinition Compile()
    {
        var builder = new ApprovalEscalationBuilder<TState>();
        new StepPlanCompiler<TState>().Path(Steps, builder);
        return builder.Build();
    }
}
