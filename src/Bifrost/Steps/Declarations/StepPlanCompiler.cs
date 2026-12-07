using System.Collections.Immutable;

namespace Strategos.Steps.Declarations;

internal interface IRunStep<TState> where TState : class, IWorkflowState
{
    void Start(IWorkflowBuilder<TState> builder, StepPlanCompiler<TState> compiler);

    WorkflowDefinition<TState> Finish(IWorkflowBuilder<TState> builder, StepPlanCompiler<TState> compiler);
}

internal sealed class StepPlanCompiler<TState> where TState : class, IWorkflowState
{
    private readonly HashSet<StepPlanNode<TState>> ancestors = new(ReferenceEqualityComparer.Instance);

    internal WorkflowDefinition<TState> Compile(string name, ImmutableArray<StepPlanNode<TState>> steps)
    {
        var builder = Workflow<TState>.Create(name);
        if (steps.IsDefaultOrEmpty || steps.Length < 2
            || steps[0] is not IRunStep<TState> start || steps[^1] is not IRunStep<TState> finish)
        {
            throw new InvalidOperationException("Declare an entry and a terminal RunStep.");
        }

        start.Start(builder, this);
        for (var index = 1; index < steps.Length - 1; index++)
        {
            Apply(steps[index], builder);
        }

        return finish.Finish(builder, this);
    }

    internal void Path(ImmutableArray<StepPlanNode<TState>> steps, object builder)
    {
        foreach (var step in steps)
        {
            Apply(step, builder);
        }
    }

    private void Apply(StepPlanNode<TState> step, object builder)
    {
        ArgumentNullException.ThrowIfNull(step);
        if (!ancestors.Add(step))
        {
            throw new InvalidOperationException("A workflow descriptor recursively references itself.");
        }

        try
        {
            step.Apply(builder, this);
        }
        finally
        {
            ancestors.Remove(step);
        }
    }
}

public sealed partial class RunStep<TState, TStep> : IRunStep<TState>
{
    void IRunStep<TState>.Start(IWorkflowBuilder<TState> builder, StepPlanCompiler<TState> compiler)
    {
        if (InstanceName is not null && Options is not null)
        {
            builder.StartWith<TStep>(InstanceName, options => Options.Apply(options, compiler));
        }
        else
        {
            Append(builder.StartWith<TStep>, builder.StartWith<TStep>, builder.StartWith<TStep>, compiler);
        }
    }

    WorkflowDefinition<TState> IRunStep<TState>.Finish(IWorkflowBuilder<TState> builder, StepPlanCompiler<TState> compiler)
    {
        if (InstanceName is not null)
        {
            throw new InvalidOperationException("The terminal step cannot declare an instance name.");
        }

        return Options is null ? builder.Finally<TStep>() : builder.Finally<TStep>(options => Options.Apply(options, compiler));
    }

    internal override void Apply(object builder, StepPlanCompiler<TState> compiler)
    {
        switch (builder)
        {
            case IWorkflowBuilder<TState> path:
                Append(path.Then<TStep>, path.Then<TStep>, path.Then<TStep>, compiler);
                break;
            case ILoopBuilder<TState> path:
                Append(path.Then<TStep>, path.Then<TStep>, path.Then<TStep>, compiler);
                break;
            case IBranchBuilder<TState> path:
                Append(path.Then<TStep>, path.Then<TStep>, path.Then<TStep>, compiler);
                break;
            case IForkPathBuilder<TState> path:
                Append(path.Then<TStep>, path.Then<TStep>, path.Then<TStep>, compiler);
                break;
            case IFailureBuilder<TState> path:
                Append(path.Then<TStep>, path.Then<TStep>, path.Then<TStep>, compiler);
                break;
            case IApprovalRejectionBuilder<TState> path:
                Append(path.Then<TStep>, null, path.Then<TStep>, compiler);
                break;
            case IApprovalEscalationBuilder<TState> path:
                Append(path.Then<TStep>, null, path.Then<TStep>, compiler);
                break;
            default:
                throw UnsupportedScope(builder);
        }
    }

    private void Append<TPath>(Func<TPath> plain, Func<string, TPath>? named, Func<Action<IStepConfiguration<TState>>, TPath> configured,
        StepPlanCompiler<TState> compiler)
    {
        if (InstanceName is not null)
        {
            if (named is null || Options is not null)
            {
                throw new InvalidOperationException("This step cannot combine the declared path, instance name and options.");
            }

            named(InstanceName);
        }
        else if (Options is not null)
        {
            configured(options => Options.Apply(options, compiler));
        }
        else
        {
            plain();
        }
    }
}
