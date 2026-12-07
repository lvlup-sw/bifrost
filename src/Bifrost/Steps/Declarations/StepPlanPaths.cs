namespace Strategos.Steps.Declarations;

public sealed partial class InlineStep<TState>
{
    internal override void Apply(object builder, StepPlanCompiler<TState> compiler)
    {
        if (builder is not IWorkflowBuilder<TState> main)
        {
            throw UnsupportedScope(builder);
        }

        main.Then(Name, Run);
    }
}

public sealed partial class Repeat<TState>
{
    internal override void Apply(object builder, StepPlanCompiler<TState> compiler)
    {
        if (Body.IsDefault)
        {
            throw new InvalidOperationException("Supply a loop body.");
        }

        void BuildBody(ILoopBuilder<TState> path) => compiler.Path(Body, path);

        switch (builder)
        {
            case IWorkflowBuilder<TState> main:
                main.RepeatUntil(Until, Name, BuildBody, MaxIterations);
                break;
            case ILoopBuilder<TState> loop:
                loop.RepeatUntil(Until, Name, BuildBody, MaxIterations);
                break;
            default:
                throw UnsupportedScope(builder);
        }
    }
}

public sealed partial class Choose<TState, TValue>
{
    internal override void Apply(object builder, StepPlanCompiler<TState> compiler)
    {
        if (Cases.IsDefault)
        {
            throw new InvalidOperationException("Supply the ordered branch cases.");
        }

        var cases = Cases.Select(choice =>
        {
            if (choice is null || choice.Steps.IsDefault)
            {
                throw new InvalidOperationException("Supply a path for every branch case.");
            }

            void BuildCase(IBranchBuilder<TState> path) => compiler.Path(choice.Steps, path);
            return choice.HasValue ? BranchCase<TState, TValue>.When(choice.Value!, BuildCase)
                : BranchCase<TState, TValue>.Otherwise(BuildCase);
        }).ToArray();

        switch (builder)
        {
            case IWorkflowBuilder<TState> main:
                main.Branch(Select, cases);
                break;
            case ILoopBuilder<TState> loop:
                loop.Branch(Select, cases);
                break;
            default:
                throw UnsupportedScope(builder);
        }
    }
}

public sealed partial class ParallelPaths<TState, TJoin>
{
    internal override void Apply(object builder, StepPlanCompiler<TState> compiler)
    {
        if (Paths.IsDefault || Paths.Any(arm => arm.IsDefault))
        {
            throw new InvalidOperationException("Supply each fork arm as an ordered path.");
        }

        var paths = Paths.Select(steps => new Action<IForkPathBuilder<TState>>(path => compiler.Path(steps, path))).ToArray();
        switch (builder)
        {
            case IWorkflowBuilder<TState> main:
                var fork = main.Fork(paths);
                if (Options is null)
                {
                    fork.Join<TJoin>();
                }
                else
                {
                    fork.Join<TJoin>(options => Options.Apply(options, compiler));
                }

                break;
            case ILoopBuilder<TState> loop:
                var loopFork = loop.Fork(paths);
                if (Options is null)
                {
                    loopFork.Join<TJoin>();
                }
                else
                {
                    loopFork.Join<TJoin>(options => Options.Apply(options, compiler));
                }

                break;
            default:
                throw UnsupportedScope(builder);
        }
    }
}

public sealed partial class OnFailure<TState>
{
    internal override void Apply(object builder, StepPlanCompiler<TState> compiler)
    {
        if (Steps.IsDefault)
        {
            throw new InvalidOperationException("Supply the failure handler path.");
        }

        void BuildFailure(IFailureBuilder<TState> path) => compiler.Path(Steps, path);
        switch (builder)
        {
            case IWorkflowBuilder<TState> main:
                main.OnFailure(BuildFailure);
                break;
            case IForkPathBuilder<TState> arm:
                arm.OnFailure(BuildFailure);
                break;
            default:
                throw UnsupportedScope(builder);
        }
    }
}

public sealed partial class Complete<TState>
{
    internal override void Apply(object builder, StepPlanCompiler<TState> compiler)
    {
        switch (builder)
        {
            case IBranchBuilder<TState> branch:
                branch.Complete();
                break;
            case IFailureBuilder<TState> failure:
                failure.Complete();
                break;
            case IApprovalRejectionBuilder<TState> rejection:
                rejection.Complete();
                break;
            case IApprovalEscalationBuilder<TState> timeout:
                timeout.Complete();
                break;
            default:
                throw UnsupportedScope(builder);
        }
    }
}

public sealed partial class Rejoin<TState>
{
    internal override void Apply(object builder, StepPlanCompiler<TState> compiler)
    {
        if (builder is not IBranchBuilder<TState> branch)
        {
            throw UnsupportedScope(builder);
        }

        branch.RejoinMainFlow();
    }
}

public sealed partial class DiagnosticFork<TState>
{
    internal override void Apply(object builder, StepPlanCompiler<TState> compiler)
    {
        if (builder is not IWorkflowBuilder<TState> main)
        {
            throw UnsupportedScope(builder);
        }

        if (Anchors.IsDefaultOrEmpty || Triggers.IsDefaultOrEmpty || Triggers.Any(trigger => trigger is null || trigger.Evidence.IsDefaultOrEmpty))
        {
            throw new InvalidOperationException("A diagnostic fork requires an anchor and a permitted trigger with evidence.");
        }

        main.AllowDiagnosticFork(fork =>
        {
            var triggers = fork.Anchor(Anchors[0], Anchors[1..].ToArray());
            var first = Triggers[0];
            var closure = triggers.PermitTrigger(first.Trigger, first.Evidence[0], first.Evidence[1..].ToArray());
            foreach (var trigger in Triggers.Skip(1))
            {
                closure.PermitTrigger(trigger.Trigger, trigger.Evidence[0], trigger.Evidence[1..].ToArray());
            }

            return closure.WithCompensationSeed(CompensationSeed).MaxForks(MaxForks);
        });
    }
}
