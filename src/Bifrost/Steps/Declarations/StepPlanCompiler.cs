using System.Collections.Immutable;

namespace Strategos.Steps.Declarations;

internal interface IRunStep<TState> where TState : class, IWorkflowState
{
    StepDefinition Build(StepPlanCompiler<TState> compiler);

    string? InstanceName { get; }
}

internal enum StepPathKind
{
    Workflow,
    Loop,
    Branch,
    ForkArm,
    Failure,
    Rejection,
    Escalation,
}

/// <summary>Holds the definitions produced while visiting one lexical path.</summary>
internal sealed class StepPlanPath<TState>(StepPathKind kind) where TState : class, IWorkflowState
{
    internal StepPathKind Kind { get; } = kind;

    internal List<StepDefinition> Steps { get; } = [];

    internal List<ApprovalDefinition> Reviews { get; } = [];

    internal FailureHandlerDefinition? Failure { get; set; }

    internal bool IsTerminal { get; set; }

    internal bool Rejoins { get; set; }

    // Nested loops and forks belong to their enclosing loop until it is attached to the graph.
    internal string? LoopId { get; } = kind == StepPathKind.Loop ? Guid.NewGuid().ToString("N") : null;

    internal List<LoopDefinition> Loops { get; } = [];

    internal List<ForkPointDefinition> Forks { get; } = [];

    internal void AddStep(StepDefinition step) => Steps.Add(LoopId is null ? step : step.AsLoopBodyStep(LoopId));
}

internal sealed class StepPlanCompiler<TState> where TState : class, IWorkflowState
{
    private readonly HashSet<StepPlanNode<TState>> ancestors = new(ReferenceEqualityComparer.Instance);

    internal TypedWorkflowGraph<TState> Graph { get; private set; } = null!;

    internal string WorkflowName { get; private set; } = string.Empty;

    internal WorkflowDefinition<TState> Compile(string name, ImmutableArray<StepPlanNode<TState>> steps)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        if (steps.IsDefaultOrEmpty || steps.Length < 2
            || steps[0] is not IRunStep<TState> start || steps[^1] is not IRunStep<TState> finish)
        {
            throw new InvalidOperationException("Declare an entry and a terminal RunStep.");
        }

        WorkflowName = name;
        Graph = new(name);
        Graph.Start(start.Build(this));
        var path = new StepPlanPath<TState>(StepPathKind.Workflow);
        for (var index = 1; index < steps.Length - 1; index++)
        {
            Apply(steps[index], path);
        }

        if (finish.InstanceName is not null)
        {
            throw new InvalidOperationException("The terminal step cannot declare an instance name.");
        }

        return Graph.Finish(finish.Build(this).AsTerminal());
    }

    internal StepPlanPath<TState> Path(ImmutableArray<StepPlanNode<TState>> steps, StepPathKind kind)
    {
        var path = new StepPlanPath<TState>(kind);
        foreach (var step in steps)
        {
            Apply(step, path);
        }

        return path;
    }

    internal ApprovalRejectionDefinition Rejection(ImmutableArray<StepPlanNode<TState>> nodes)
    {
        var path = Path(nodes, StepPathKind.Rejection);
        return ApprovalRejectionDefinition.Create(path.Steps, path.IsTerminal);
    }

    internal ApprovalEscalationDefinition Escalation(ImmutableArray<StepPlanNode<TState>> nodes)
    {
        var path = Path(nodes, StepPathKind.Escalation);
        return ApprovalEscalationDefinition.Create(path.Steps, path.Reviews, path.IsTerminal);
    }

    private void Apply(StepPlanNode<TState> step, StepPlanPath<TState> path)
    {
        ArgumentNullException.ThrowIfNull(step);
        if (!ancestors.Add(step))
        {
            throw new InvalidOperationException("A workflow descriptor recursively references itself.");
        }

        try
        {
            step.Apply(path, this);
        }
        finally
        {
            ancestors.Remove(step);
        }
    }
}

public sealed partial class RunStep<TState, TStep> : IRunStep<TState>
{
    StepDefinition IRunStep<TState>.Build(StepPlanCompiler<TState> compiler) => Build(compiler);

    private StepDefinition Build(StepPlanCompiler<TState> compiler)
    {
        var step = StepDefinition.Create(typeof(TStep), instanceName: InstanceName);
        return Options?.Apply(step, compiler) ?? step;
    }

    internal override void Apply(StepPlanPath<TState> path, StepPlanCompiler<TState> compiler)
    {
        if (InstanceName is not null && (Options is not null || path.Kind is StepPathKind.Rejection or StepPathKind.Escalation))
        {
            throw new InvalidOperationException("This step cannot combine the declared path, instance name and options.");
        }

        var step = Build(compiler);
        if (path.Kind == StepPathKind.Workflow)
        {
            compiler.Graph.Append(step);
        }
        else
        {
            path.AddStep(step);
        }
    }
}
