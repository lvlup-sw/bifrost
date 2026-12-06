using System.Collections.Immutable;

namespace Strategos.Steps.Declarations;

/// <summary>An approval gate with independent rejection and timeout continuations.</summary>
public sealed class StepReview<TState, TApprover> : StepPlanNode<TState>
    where TState : class, IWorkflowState where TApprover : class
{
    /// <summary>Provides the static review context in the workflow definition.</summary>
    public string? Prompt { get; init; }

    /// <summary>Derives the review context from the current state.</summary>
    public Func<TState, string>? PromptFrom { get; init; }

    /// <summary>Specifies the timeout recorded in the approval definition.</summary>
    public TimeSpan? Timeout { get; init; }

    /// <summary>Lists the options in presentation order.</summary>
    public ImmutableArray<StepReviewOption> Options { get; init; } = [];

    /// <summary>Lists fixed and state-derived metadata.</summary>
    public ImmutableArray<StepReviewMetadata<TState>> Metadata { get; init; } = [];

    /// <summary>Defines the path taken after rejection.</summary>
    public ImmutableArray<StepPlanNode<TState>> OnRejection { get; init; }

    /// <summary>Defines the escalation path after a timeout, including nested reviews.</summary>
    public ImmutableArray<StepPlanNode<TState>> OnTimeout { get; init; }

    /// <summary>Builds an independent approval definition anchored to the supplied step occurrence.</summary>
    public ApprovalDefinition Compile(string precedingStepId)
    {
        var builder = new ApprovalBuilder<TState, TApprover>(precedingStepId);
        Configure(builder, new StepPlanCompiler<TState>());
        return builder.Build();
    }

    internal override void Apply(object builder, StepPlanCompiler<TState> compiler)
    {
        void ApplyReview(IApprovalBuilder<TState, TApprover> review) => Configure(review, compiler);

        switch (builder)
        {
            case IWorkflowBuilder<TState> workflow:
                workflow.AwaitApproval<TApprover>(ApplyReview);
                break;
            case IBranchBuilder<TState> branch:
                branch.AwaitApproval<TApprover>(ApplyReview);
                break;
            case IApprovalEscalationBuilder<TState> escalation:
                escalation.EscalateTo<TApprover>(ApplyReview);
                break;
            default:
                throw UnsupportedScope(builder);
        }
    }

    private void Configure(IApprovalBuilder<TState, TApprover> review, StepPlanCompiler<TState> compiler)
    {
        if (Prompt is { } prompt)
        {
            review.WithContext(prompt);
        }

        if (PromptFrom is { } factory)
        {
            review.WithContextFrom(factory);
        }

        if (Timeout is { } timeout)
        {
            review.WithTimeout(timeout);
        }

        foreach (var option in Options)
        {
            review.WithOption(option.Id, option.Label, option.Description, option.IsDefault);
        }

        foreach (var metadata in Metadata)
        {
            if (metadata.ValueFrom is { } valueFactory && !metadata.HasValue)
            {
                review.WithMetadataFrom(metadata.Key, valueFactory);
            }
            else if (metadata.HasValue && metadata.ValueFrom is null)
            {
                review.WithMetadata(metadata.Key, metadata.Value!);
            }
            else
            {
                throw new InvalidOperationException("Review metadata requires one of Value or ValueFrom.");
            }
        }

        if (!OnTimeout.IsDefault)
        {
            review.OnTimeout(path => compiler.Path(OnTimeout, path));
        }

        if (!OnRejection.IsDefault)
        {
            review.OnRejection(path => compiler.Path(OnRejection, path));
        }
    }
}

/// <summary>A named choice offered at a typed step approval gate.</summary>
public sealed class StepReviewOption
{
    /// <summary>Identifies this choice.</summary>
    public required string Id { get; init; }

    /// <summary>Provides the display label.</summary>
    public required string Label { get; init; }

    /// <summary>Explains the choice.</summary>
    public required string Description { get; init; }

    /// <summary>Indicates whether the choice is preselected.</summary>
    public bool IsDefault { get; init; }
}

/// <summary>A review metadata entry with either a fixed value or a factory.</summary>
public sealed class StepReviewMetadata<TState> where TState : class, IWorkflowState
{
    private readonly object? value;

    /// <summary>Names the metadata entry.</summary>
    public required string Key { get; init; }

    /// <summary>Supplies the fixed value, including an explicitly supplied null.</summary>
    public object? Value
    {
        get => value;
        init
        {
            this.value = value;
            HasValue = true;
        }
    }

    internal bool HasValue { get; private init; }

    /// <summary>Derives a value from the state when presenting the review.</summary>
    public Func<TState, object>? ValueFrom { get; init; }
}
