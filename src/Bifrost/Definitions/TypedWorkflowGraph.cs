namespace Strategos.Definitions;

/// <summary>Assembles the top-level graph from step and path definitions in declaration order.</summary>
internal sealed class TypedWorkflowGraph<TState>(string name) where TState : class, IWorkflowState
{
    private readonly List<StepDefinition> steps = [];
    private readonly List<TransitionDefinition> transitions = [];
    private readonly List<BranchPointDefinition> branches = [];
    private readonly List<(int Index, List<string> Exits)> pendingRejoins = [];
    private readonly List<LoopDefinition> loops = [];
    private readonly List<FailureHandlerDefinition> failures = [];
    private readonly List<ApprovalDefinition> approvals = [];
    private readonly List<ForkPointDefinition> forks = [];
    private readonly List<DiagnosticForkDefinition> diagnostics = [];

    internal StepDefinition? Entry { get; private set; }

    internal StepDefinition? Last { get; private set; }

    internal bool HasFailure => failures.Count > 0;

    internal void Start(StepDefinition step)
    {
        Entry = Last = step;
        steps.Add(step);
    }

    internal void Append(StepDefinition step)
    {
        Connect(step);
        steps.Add(step);
        Last = step;
    }

    private void Connect(StepDefinition next)
    {
        if (pendingRejoins.Count == 0)
        {
            transitions.Add(TransitionDefinition.Create(Last!.StepId, next.StepId));
            return;
        }

        foreach (var (index, exits) in pendingRejoins)
        {
            var point = branches[index];
            foreach (var exit in exits)
            {
                transitions.Add(TransitionDefinition.Create(exit, next.StepId));
            }

            branches[index] = point with { RejoinStepId = next.StepId };
        }

        pendingRejoins.Clear();
    }

    internal void Branch(IEnumerable<BranchPathDefinition> definitions)
    {
        var paths = new List<BranchPathDefinition>();
        var exits = new List<string>();
        foreach (var path in definitions)
        {
            paths.Add(path);
            steps.AddRange(path.Steps);
            if (path.Approval is { } approval)
            {
                approvals.Add(approval);
            }

            if (!path.IsTerminal && path.Steps.Count > 0)
            {
                exits.Add(path.Steps[^1].StepId);
            }
        }

        if (exits.Count > 0)
        {
            pendingRejoins.Add((branches.Count, exits));
        }

        branches.Add(BranchPointDefinition.Create(Last!.StepId, paths));
    }

    internal void Loop(LoopDefinition loop, IEnumerable<LoopDefinition> nested, IEnumerable<ForkPointDefinition> loopForks)
    {
        loops.Add(loop);
        loops.AddRange(nested);
        forks.AddRange(loopForks);
        steps.AddRange(loop.BodySteps);
        Last = loop.BodySteps[^1];
    }

    internal void Failure(FailureHandlerDefinition failure)
    {
        failures.Add(failure);
        var offset = steps.Count;
        steps.AddRange(failure.Steps);
        if (failure.IsTerminal && steps.Count > offset)
        {
            steps[^1] = steps[^1].AsTerminal();
        }
    }

    internal void Approval(ApprovalDefinition approval)
    {
        approvals.Add(approval);
        if (approval.EscalationHandler is { } escalation)
        {
            steps.AddRange(escalation.Steps);
        }

        if (approval.RejectionHandler is { } rejection)
        {
            steps.AddRange(rejection.Steps);
        }
    }

    internal void ForkArm(ForkPathDefinition arm)
    {
        steps.AddRange(arm.Steps);
        if (arm.FailureHandler is { } failure)
        {
            steps.AddRange(failure.Steps);
        }
    }

    internal void Join(ForkPointDefinition fork, StepDefinition step)
    {
        forks.Add(fork);
        steps.Add(step);
        Last = step;
    }

    internal void Diagnostic(DiagnosticForkDefinition fork) => diagnostics.Add(fork);

    internal WorkflowDefinition<TState> Finish(StepDefinition terminal)
    {
        Connect(terminal);
        steps.Add(terminal);
        return WorkflowDefinition<TState>.Create(name) with
        {
            Steps = steps.ToList(),
            EntryStep = Entry,
            TerminalStep = terminal,
            Transitions = transitions.ToList(),
            BranchPoints = branches.ToList(),
            Loops = loops.ToList(),
            FailureHandlers = failures.ToList(),
            ApprovalPoints = approvals.ToList(),
            ForkPoints = forks.ToList(),
            DiagnosticForks = diagnostics.ToList(),
        };
    }
}
