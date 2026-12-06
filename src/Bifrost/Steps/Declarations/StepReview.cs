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
    public ApprovalDefinition Compile(string precedingStepId) => Build(precedingStepId, new StepPlanCompiler<TState>());

    internal override void Apply(StepPlanPath<TState> path, StepPlanCompiler<TState> compiler)
    {
        switch (path.Kind)
        {
            case StepPathKind.Workflow:
                compiler.Graph.Approval(Build(compiler.Graph.Last!.StepId, compiler));
                break;
            case StepPathKind.Branch:
                var preceding = path.Steps.LastOrDefault()?.StepId ?? $"branch-entry-{Guid.NewGuid():N}";
                path.Reviews.Add(Build(preceding, compiler));
                break;
            case StepPathKind.Escalation:
                path.Reviews.Add(Build("escalation-nested", compiler));
                break;
            default:
                throw UnsupportedScope(path);
        }
    }

    private ApprovalDefinition Build(string precedingStepId, StepPlanCompiler<TState> compiler)
    {
        ArgumentNullException.ThrowIfNull(precedingStepId);
        var fixedMetadata = new Dictionary<string, object>();
        var dynamicMetadata = new Dictionary<string, string>();
        foreach (var metadata in Metadata)
        {
            if (metadata.ValueFrom is { } factory && !metadata.HasValue)
            {
                dynamicMetadata[metadata.Key] = factory.ToString() ?? "state => [dynamic]";
            }
            else if (metadata.HasValue && metadata.ValueFrom is null)
            {
                fixedMetadata[metadata.Key] = metadata.Value!;
            }
            else
            {
                throw new InvalidOperationException("Review metadata requires one of Value or ValueFrom.");
            }
        }

        var configuration = new ApprovalConfiguration
        {
            StaticContext = Prompt,
            ContextFactoryExpression = PromptFrom is { } prompt ? prompt.ToString() ?? "state => [dynamic]" : null,
            Timeout = Timeout ?? ApprovalConfiguration.Default.Timeout,
            Options = Options.Select(option => new ApprovalOptionDefinition(option.Id, option.Label, option.Description, option.IsDefault)).ToArray(),
            StaticMetadata = fixedMetadata,
            DynamicMetadataExpressions = dynamicMetadata,
        };
        var approval = ApprovalDefinition.Create(typeof(TApprover), configuration, precedingStepId);
        return approval with
        {
            EscalationHandler = OnTimeout.IsDefault ? null : compiler.Escalation(OnTimeout),
            RejectionHandler = OnRejection.IsDefault ? null : compiler.Rejection(OnRejection),
        };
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
