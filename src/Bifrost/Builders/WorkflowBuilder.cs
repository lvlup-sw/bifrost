// =============================================================================
// <copyright file="WorkflowBuilder.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

namespace Strategos.Builders;

/// <summary>
/// Internal implementation of the workflow builder.
/// </summary>
/// <typeparam name="TState">The workflow state type.</typeparam>
internal sealed class WorkflowBuilder<TState> : IWorkflowBuilder<TState>
    where TState : class, IWorkflowState
{
    private readonly string _name;
    private readonly TypedWorkflowGraph<TState> _graph;

    /// <summary>
    /// Initializes a new instance of the <see cref="WorkflowBuilder{TState}"/> class.
    /// </summary>
    /// <param name="name">The workflow name.</param>
    internal WorkflowBuilder(string name)
    {
        _name = name;
        _graph = new(name);
    }

    /// <inheritdoc/>
    public IWorkflowBuilder<TState> StartWith<TStep>()
        where TStep : class, IWorkflowStep<TState>
    {
        return StartWithInternal<TStep>(instanceName: null, configure: null);
    }

    /// <inheritdoc/>
    public IWorkflowBuilder<TState> StartWith<TStep>(string instanceName)
        where TStep : class, IWorkflowStep<TState>
    {
        ArgumentNullException.ThrowIfNull(instanceName, nameof(instanceName));

        return StartWithInternal<TStep>(instanceName, configure: null);
    }

    /// <inheritdoc/>
    public IWorkflowBuilder<TState> StartWith<TStep>(Action<IStepConfiguration<TState>> configure)
        where TStep : class, IWorkflowStep<TState>
    {
        ArgumentNullException.ThrowIfNull(configure, nameof(configure));

        return StartWithInternal<TStep>(instanceName: null, configure);
    }

    /// <inheritdoc/>
    public IWorkflowBuilder<TState> StartWith<TStep>(string instanceName, Action<IStepConfiguration<TState>> configure)
        where TStep : class, IWorkflowStep<TState>
    {
        ArgumentNullException.ThrowIfNull(instanceName, nameof(instanceName));
        ArgumentNullException.ThrowIfNull(configure, nameof(configure));

        return StartWithInternal<TStep>(instanceName, configure);
    }

    private IWorkflowBuilder<TState> StartWithInternal<TStep>(
        string? instanceName,
        Action<IStepConfiguration<TState>>? configure)
        where TStep : class, IWorkflowStep<TState>
    {
        if (_graph.Entry is not null)
        {
            throw new InvalidOperationException("StartWith has already been called.");
        }

        var step = StepDefinition.Create(typeof(TStep), customName: null, instanceName: instanceName);

        if (configure is not null)
        {
            var configBuilder = new StepConfigurationBuilder<TState>();
            configure(configBuilder);
            step = configBuilder.ApplyTo(step);
        }

        _graph.Start(step);
        return this;
    }

    /// <inheritdoc/>
    public IWorkflowBuilder<TState> Then<TStep>()
        where TStep : class, IWorkflowStep<TState>
    {
        return ThenInternal<TStep>(instanceName: null);
    }

    /// <inheritdoc/>
    public IWorkflowBuilder<TState> Then<TStep>(string instanceName)
        where TStep : class, IWorkflowStep<TState>
    {
        ArgumentNullException.ThrowIfNull(instanceName, nameof(instanceName));

        return ThenInternal<TStep>(instanceName);
    }

    private IWorkflowBuilder<TState> ThenInternal<TStep>(string? instanceName)
        where TStep : class, IWorkflowStep<TState>
    {
        if (_graph.Entry is null)
        {
            throw new InvalidOperationException("StartWith must be called before Then.");
        }

        var step = StepDefinition.Create(typeof(TStep), customName: null, instanceName: instanceName);
        _graph.Append(step);
        return this;
    }

    /// <inheritdoc/>
    public IWorkflowBuilder<TState> Then<TStep>(Action<IStepConfiguration<TState>> configure)
        where TStep : class, IWorkflowStep<TState>
    {
        ArgumentNullException.ThrowIfNull(configure, nameof(configure));

        if (_graph.Entry is null)
        {
            throw new InvalidOperationException("StartWith must be called before Then.");
        }

        var configBuilder = new StepConfigurationBuilder<TState>();
        configure(configBuilder);

        var step = configBuilder.ApplyTo(StepDefinition.Create(typeof(TStep)));

        _graph.Append(step);
        return this;
    }

    /// <inheritdoc/>
    public IWorkflowBuilder<TState> Then(string stepName, StepDelegate<TState> stepDelegate)
    {
        ArgumentNullException.ThrowIfNull(stepName, nameof(stepName));
        ArgumentException.ThrowIfNullOrWhiteSpace(stepName, nameof(stepName));
        ArgumentNullException.ThrowIfNull(stepDelegate, nameof(stepDelegate));

        if (_graph.Entry is null)
        {
            throw new InvalidOperationException("StartWith must be called before Then.");
        }

        var step = StepDefinition.CreateFromLambda(stepName, stepDelegate);
        _graph.Append(step);
        return this;
    }

    /// <inheritdoc/>
    public WorkflowDefinition<TState> Finally<TStep>()
        where TStep : class, IWorkflowStep<TState>
    {
        return FinallyInternal<TStep>(configure: null);
    }

    /// <inheritdoc/>
    public WorkflowDefinition<TState> Finally<TStep>(Action<IStepConfiguration<TState>> configure)
        where TStep : class, IWorkflowStep<TState>
    {
        ArgumentNullException.ThrowIfNull(configure, nameof(configure));

        return FinallyInternal<TStep>(configure);
    }

    private WorkflowDefinition<TState> FinallyInternal<TStep>(Action<IStepConfiguration<TState>>? configure)
        where TStep : class, IWorkflowStep<TState>
    {
        if (_graph.Entry is null)
        {
            throw new InvalidOperationException("StartWith must be called before Finally.");
        }

        var terminalStep = StepDefinition.Create(typeof(TStep)).AsTerminal();

        if (configure is not null)
        {
            var configBuilder = new StepConfigurationBuilder<TState>();
            configure(configBuilder);
            terminalStep = configBuilder.ApplyTo(terminalStep);
        }

        return _graph.Finish(terminalStep);
    }

    /// <inheritdoc/>
    public IWorkflowBuilder<TState> Branch<TDiscriminator>(
        Func<TState, TDiscriminator> discriminator,
        params BranchCase<TState, TDiscriminator>[] cases)
    {
        ArgumentNullException.ThrowIfNull(discriminator, nameof(discriminator));

        if (cases.Length == 0)
        {
            throw new ArgumentException("At least one branch case is required.", nameof(cases));
        }

        if (_graph.Entry is null)
        {
            throw new InvalidOperationException("StartWith must be called before Branch.");
        }

        _graph.Branch(cases.Select(branchCase =>
        {
            var branch = new BranchBuilder<TState>();
            branchCase.PathBuilder(branch);
            var description = branchCase.IsDefault ? "Otherwise" : $"When {branchCase.Value}";
            return BranchPathDefinition.Create(description, branch.Steps, branch.IsTerminal, branch.Approval);
        }));

        return this;
    }

    /// <inheritdoc/>
    public IWorkflowBuilder<TState> RepeatUntil(
        Func<TState, bool> condition,
        string loopName,
        Action<ILoopBuilder<TState>> body,
        int maxIterations = 100)
    {
        ArgumentNullException.ThrowIfNull(condition, nameof(condition));
        ArgumentNullException.ThrowIfNull(loopName, nameof(loopName));
        ArgumentNullException.ThrowIfNull(body, nameof(body));
        ArgumentOutOfRangeException.ThrowIfLessThan(maxIterations, 1, nameof(maxIterations));

        if (_graph.Entry is null)
        {
            throw new InvalidOperationException("StartWith must be called before RepeatUntil.");
        }

        var conditionId = $"{_name}-{loopName}";
        Services.WorkflowConditionRegistry.Register(conditionId, condition);

        var placeholderLoopId = Guid.NewGuid().ToString("N");
        var loopBuilder = new LoopBuilder<TState>(placeholderLoopId, loopName, parentLoopPrefix: null);
        body(loopBuilder);

        if (loopBuilder.Steps.Count == 0)
        {
            throw new ArgumentException("Loop body must contain at least one step.", nameof(body));
        }

        var loop = LoopDefinition.CreateWithBoundBody(loopName, _graph.Last!.StepId, maxIterations, loopBuilder.Steps);
        _graph.Loop(loop, loopBuilder.NestedLoops, loopBuilder.ForkPoints);
        return this;
    }

    /// <inheritdoc/>
    public IWorkflowBuilder<TState> OnFailure(Action<IFailureBuilder<TState>> handler)
    {
        ArgumentNullException.ThrowIfNull(handler, nameof(handler));

        if (_graph.Entry is null)
        {
            throw new InvalidOperationException("StartWith must be called before OnFailure.");
        }

        if (_graph.HasFailure)
        {
            throw new InvalidOperationException("OnFailure has already been called for this workflow.");
        }

        var failureBuilder = new FailureBuilder<TState>();
        handler(failureBuilder);

        var failureHandler = FailureHandlerDefinition.Create(
            FailureHandlerScope.Workflow,
            failureBuilder.Steps,
            failureBuilder.IsTerminal);

        _graph.Failure(failureHandler);
        return this;
    }

    /// <inheritdoc/>
    public IWorkflowBuilder<TState> AwaitApproval<TApprover>(
        Action<IApprovalBuilder<TState, TApprover>> configure)
        where TApprover : class
    {
        ArgumentNullException.ThrowIfNull(configure, nameof(configure));

        if (_graph.Entry is null)
        {
            throw new InvalidOperationException("StartWith must be called before AwaitApproval.");
        }

        var approvalBuilder = new ApprovalBuilder<TState, TApprover>(_graph.Last!.StepId);
        configure(approvalBuilder);
        var approvalDefinition = approvalBuilder.Build();

        _graph.Approval(approvalDefinition);
        return this;
    }

    /// <inheritdoc/>
    public IForkJoinBuilder<TState> Fork(params Action<IForkPathBuilder<TState>>[] paths)
    {
        if (paths.Length < 2)
        {
            throw new ArgumentException("Fork must have at least two paths.", nameof(paths));
        }

        if (_graph.Entry is null)
        {
            throw new InvalidOperationException("StartWith must be called before Fork.");
        }

        var forkPaths = new List<ForkPathDefinition>();

        for (var i = 0; i < paths.Length; i++)
        {
            var pathBuilder = new ForkPathBuilder<TState>();
            paths[i](pathBuilder);

            if (pathBuilder.Steps.Count == 0)
            {
                throw new ArgumentException($"Fork path {i} must have at least one step.", nameof(paths));
            }

            var forkPath = ForkPathDefinition.Create(
                i,
                pathBuilder.Steps,
                pathBuilder.FailureHandler);

            forkPaths.Add(forkPath);

            _graph.ForkArm(forkPath);
        }

        var pendingForkPoint = new ForkPointDefinition
        {
            ForkPointId = Guid.NewGuid().ToString("N"),
            FromStepId = _graph.Last!.StepId,
            Paths = forkPaths,
            JoinStepId = string.Empty,
        };

        return new ForkJoinBuilder<TState>(this, pendingForkPoint);
    }

    /// <summary>
    /// Completes a fork/join by registering the fork point and join step.
    /// </summary>
    /// <param name="forkPoint">The completed fork point definition.</param>
    /// <param name="joinStep">The join step definition.</param>
    internal void CompleteForkJoin(ForkPointDefinition forkPoint, StepDefinition joinStep)
    {
        _graph.Join(forkPoint, joinStep);
    }

    /// <summary>
    /// Registers a diagnostic-fork edge (DR-7, #151) on the workflow. Invoked by the
    /// <c>AllowDiagnosticFork</c> fluent extension once its staged builder has produced
    /// a validated definition.
    /// </summary>
    /// <param name="diagnosticFork">The validated diagnostic-fork edge definition.</param>
    /// <exception cref="InvalidOperationException">Thrown when StartWith has not been called.</exception>
    internal void AddDiagnosticFork(DiagnosticForkDefinition diagnosticFork)
    {
        ArgumentNullException.ThrowIfNull(diagnosticFork, nameof(diagnosticFork));

        if (_graph.Entry is null)
        {
            throw new InvalidOperationException("StartWith must be called before AllowDiagnosticFork.");
        }

        _graph.Diagnostic(diagnosticFork);
    }
}
