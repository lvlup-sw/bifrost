namespace Strategos.Steps.Declarations;

public sealed partial class InlineStep<TState>
{
    internal override void Apply(StepPlanPath<TState> path, StepPlanCompiler<TState> compiler)
    {
        if (path.Kind != StepPathKind.Workflow)
        {
            throw UnsupportedScope(path);
        }

        compiler.Graph.Append(StepDefinition.CreateFromLambda(Name, Run));
    }
}

public sealed partial class Repeat<TState>
{
    internal override void Apply(StepPlanPath<TState> path, StepPlanCompiler<TState> compiler)
    {
        if (path.Kind is not (StepPathKind.Workflow or StepPathKind.Loop))
        {
            throw UnsupportedScope(path);
        }

        if (Body.IsDefault)
        {
            throw new InvalidOperationException("Supply a loop body.");
        }

        ArgumentNullException.ThrowIfNull(Until);
        ArgumentNullException.ThrowIfNull(Name);
        ArgumentOutOfRangeException.ThrowIfLessThan(MaxIterations, 1);
        var main = path.Kind == StepPathKind.Workflow;
        if (main)
        {
            WorkflowConditionRegistry.Register($"{compiler.WorkflowName}-{Name}", Until);
        }

        var body = compiler.Path(Body, StepPathKind.Loop);
        var from = main ? compiler.Graph.Last!.StepId : path.Steps.LastOrDefault()?.StepId ?? path.LoopId!;
        var loop = LoopDefinition.CreateWithBoundBody(Name, from, MaxIterations, body.Steps);
        if (main)
        {
            compiler.Graph.Loop(loop, body.Loops, body.Forks);
        }
        else
        {
            path.Steps.AddRange(loop.BodySteps);
            path.Loops.Add(loop);
            path.Loops.AddRange(body.Loops);
            path.Forks.AddRange(body.Forks);
        }
    }
}

public sealed partial class Choose<TState, TValue>
{
    internal override void Apply(StepPlanPath<TState> path, StepPlanCompiler<TState> compiler)
    {
        if (path.Kind is not (StepPathKind.Workflow or StepPathKind.Loop))
        {
            throw UnsupportedScope(path);
        }

        if (Cases.IsDefault)
        {
            throw new InvalidOperationException("Supply the ordered branch cases.");
        }

        ArgumentNullException.ThrowIfNull(Select);
        if (Cases.Length == 0)
        {
            throw new ArgumentException("At least one branch case is required.");
        }

        var paths = new List<BranchPathDefinition>();
        foreach (var choice in Cases)
        {
            if (choice is null || choice.Steps.IsDefault)
            {
                throw new InvalidOperationException("Supply a path for every branch case.");
            }

            var branch = compiler.Path(choice.Steps, StepPathKind.Branch);
            if (path.Kind == StepPathKind.Loop)
            {
                foreach (var step in branch.Steps)
                {
                    path.AddStep(step);
                }
            }
            else
            {
                var description = choice.HasValue ? $"When {choice.Value}" : "Otherwise";
                paths.Add(BranchPathDefinition.Create(description, branch.Steps, branch.IsTerminal, branch.Reviews.LastOrDefault()));
            }
        }

        if (path.Kind == StepPathKind.Workflow)
        {
            compiler.Graph.Branch(paths);
        }
    }
}

public sealed partial class ParallelPaths<TState, TJoin>
{
    internal override void Apply(StepPlanPath<TState> path, StepPlanCompiler<TState> compiler)
    {
        if (path.Kind is not (StepPathKind.Workflow or StepPathKind.Loop))
        {
            throw UnsupportedScope(path);
        }

        if (Paths.IsDefault || Paths.Any(arm => arm.IsDefault))
        {
            throw new InvalidOperationException("Supply each fork arm as an ordered path.");
        }

        if (Paths.Length < 2)
        {
            throw new ArgumentException("Fork must have at least two paths.");
        }

        var arms = new List<ForkPathDefinition>();
        foreach (var nodes in Paths)
        {
            var arm = compiler.Path(nodes, StepPathKind.ForkArm);
            var definition = ForkPathDefinition.Create(arms.Count, arm.Steps, arm.Failure);
            arms.Add(definition);
            if (path.Kind == StepPathKind.Workflow)
            {
                compiler.Graph.ForkArm(definition);
            }
            else
            {
                foreach (var step in arm.Steps)
                {
                    path.AddStep(step);
                }

                if (arm.Failure is { } handler)
                {
                    foreach (var step in handler.Steps)
                    {
                        path.AddStep(step);
                    }
                }
            }
        }

        var join = StepDefinition.Create(typeof(TJoin));
        join = Options?.Apply(join, compiler) ?? join;
        if (path.Kind == StepPathKind.Workflow)
        {
            compiler.Graph.Join(ForkPointDefinition.Create(compiler.Graph.Last!.StepId, arms, join.StepId), join);
        }
        else
        {
            // The loop graph anchors a fork to the last occurrence collected from its arms.
            path.Forks.Add(ForkPointDefinition.Create(path.Steps[^1].StepId, arms, join.StepId));
            path.AddStep(join);
        }
    }
}

public sealed partial class OnFailure<TState>
{
    internal override void Apply(StepPlanPath<TState> path, StepPlanCompiler<TState> compiler)
    {
        if (path.Kind is not (StepPathKind.Workflow or StepPathKind.ForkArm))
        {
            throw UnsupportedScope(path);
        }

        if (Steps.IsDefault)
        {
            throw new InvalidOperationException("Supply the failure handler path.");
        }

        var main = path.Kind == StepPathKind.Workflow;
        if (main && compiler.Graph.HasFailure)
        {
            throw new InvalidOperationException("OnFailure has already been called for this workflow.");
        }

        var handler = compiler.Path(Steps, StepPathKind.Failure);
        var scope = main ? FailureHandlerScope.Workflow : FailureHandlerScope.ForkPath;
        var definition = FailureHandlerDefinition.Create(scope, handler.Steps, handler.IsTerminal);
        if (main)
        {
            compiler.Graph.Failure(definition);
        }
        else
        {
            path.Failure = definition;
        }
    }
}

public sealed partial class Complete<TState>
{
    internal override void Apply(StepPlanPath<TState> path, StepPlanCompiler<TState> compiler)
    {
        if (path.Kind is not (StepPathKind.Branch or StepPathKind.Failure or StepPathKind.Rejection or StepPathKind.Escalation))
        {
            throw UnsupportedScope(path);
        }

        if (path.Rejoins)
        {
            throw new InvalidOperationException("A branch path cannot both complete and rejoin.");
        }

        path.IsTerminal = true;
    }
}

public sealed partial class Rejoin<TState>
{
    internal override void Apply(StepPlanPath<TState> path, StepPlanCompiler<TState> compiler)
    {
        if (path.Kind != StepPathKind.Branch)
        {
            throw UnsupportedScope(path);
        }

        if (path.IsTerminal)
        {
            throw new InvalidOperationException("A branch path cannot both complete and rejoin.");
        }

        path.Rejoins = true;
    }
}

public sealed partial class DiagnosticFork<TState>
{
    internal override void Apply(StepPlanPath<TState> path, StepPlanCompiler<TState> compiler)
    {
        if (path.Kind != StepPathKind.Workflow)
        {
            throw UnsupportedScope(path);
        }

        if (Anchors.IsDefaultOrEmpty || Triggers.IsDefaultOrEmpty || Triggers.Any(trigger => trigger is null || trigger.Evidence.IsDefaultOrEmpty))
        {
            throw new InvalidOperationException("A diagnostic fork requires an anchor and a permitted trigger with evidence.");
        }

        if (Triggers.DistinctBy(trigger => trigger.Trigger).Count() != Triggers.Length)
        {
            throw new InvalidOperationException("Declare each diagnostic fork trigger at most once.");
        }

        var permitted = Triggers.Select(trigger => PermittedForkTriggerDefinition.Create(trigger.Trigger, trigger.Evidence)).ToArray();
        compiler.Graph.Diagnostic(DiagnosticForkDefinition.Create(Anchors, permitted, CompensationSeed, MaxForks));
    }
}
