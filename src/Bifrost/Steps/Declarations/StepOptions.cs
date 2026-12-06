using System.Collections.Immutable;
using System.Linq.Expressions;

namespace Strategos.Steps.Declarations;

/// <summary>Configuration attached to one occurrence of a typed workflow step.</summary>
public sealed class StepOptions<TState> where TState : class, IWorkflowState
{
    /// <summary>Identifies the ontology action performed by this occurrence.</summary>
    public WorkflowActionReference? Action { get; init; }

    /// <summary>Specifies the minimum confidence returned by this step.</summary>
    public double? RequiredConfidence { get; init; }

    /// <summary>Lists the alternate steps for results below the required confidence.</summary>
    public ImmutableArray<StepPlanNode<TState>> OnLowConfidence { get; init; }

    /// <summary>Specifies the inverse operation for a completed occurrence.</summary>
    public StepCompensation<TState>? Compensation { get; init; }

    /// <summary>Sets the retry policy.</summary>
    public StepRetry? Retry { get; init; }

    /// <summary>Sets the execution timeout.</summary>
    public TimeSpan? Timeout { get; init; }

    /// <summary>Supplies the state guard evaluated before dispatch.</summary>
    public StepValidation<TState>? Validation { get; init; }

    /// <summary>Lists the context sources in assembly order.</summary>
    public ImmutableArray<StepContextSource<TState>> Context { get; init; }

    internal StepDefinition Apply(StepDefinition step, StepPlanCompiler<TState> compiler)
    {
        var configuration = RequiredConfidence is { } confidence
            ? StepConfigurationDefinition.WithConfidence(confidence)
            : StepConfigurationDefinition.Empty;
        if (!OnLowConfidence.IsDefault)
        {
            var path = compiler.Path(OnLowConfidence, StepPathKind.Branch);
            configuration = configuration.WithLowConfidenceHandler(LowConfidenceHandlerDefinition.Create(path.Steps));
        }

        if (Compensation is { } compensation)
        {
            configuration = configuration.WithCompensation(compensation.Compile());
        }

        if (Retry is { } retry)
        {
            configuration = configuration.WithRetry(retry.InitialDelay is { } delay
                ? RetryConfiguration.WithExponentialBackoff(retry.MaxAttempts, delay)
                : RetryConfiguration.Create(retry.MaxAttempts));
        }

        if (Timeout is { } timeout)
        {
            configuration = configuration.WithTimeout(timeout);
        }

        if (Validation is { } guard)
        {
            ArgumentNullException.ThrowIfNull(guard.Predicate);
            configuration = configuration.WithValidation(ValidationDefinition.Create(guard.Predicate.Body.ToString(), guard.ErrorMessage));
        }

        if (!Context.IsDefault)
        {
            configuration = configuration.WithContext(new ContextDefinition { Sources = Context.Select(source => source.Compile()).ToArray() });
        }

        return step with { Action = Action, Configuration = configuration };
    }
}

/// <summary>Configuration shared by typed compensation steps.</summary>
public abstract class StepCompensation<TState> where TState : class, IWorkflowState
{
    /// <summary>Identifies the inverse ontology action.</summary>
    public WorkflowActionReference? InverseAction { get; init; }

    /// <summary>Sets the execution timeout.</summary>
    public TimeSpan? Timeout { get; init; }

    internal abstract CompensationConfiguration Compile();
}

/// <summary>Runs a typed compensation step, optionally with an inverse action and a deadline.</summary>
public sealed class StepCompensation<TState, TStep> : StepCompensation<TState>
    where TState : class, IWorkflowState where TStep : class, IWorkflowStep<TState>
{
    internal override CompensationConfiguration Compile()
    {
        var configuration = InverseAction is { } action
            ? CompensationConfiguration.Create<TStep>(action)
            : CompensationConfiguration.Create<TStep>();
        return Timeout is { } timeout ? configuration.WithTimeout(timeout) : configuration;
    }
}

/// <summary>Retry count and optional initial delay.</summary>
public sealed class StepRetry
{
    /// <summary>Specifies the maximum number of attempts.</summary>
    public required int MaxAttempts { get; init; }

    /// <summary>Overrides the initial delay between attempts.</summary>
    public TimeSpan? InitialDelay { get; init; }
}

/// <summary>Predicate and error message for a state guard.</summary>
public sealed class StepValidation<TState> where TState : class, IWorkflowState
{
    /// <summary>Selects states in which this occurrence may execute.</summary>
    public required Expression<Func<TState, bool>> Predicate { get; init; }

    /// <summary>Describes a rejected state.</summary>
    public required string ErrorMessage { get; init; }
}

/// <summary>One source of context for a workflow step.</summary>
public abstract class StepContextSource<TState> where TState : class, IWorkflowState
{
    internal abstract ContextSourceDefinition Compile();
}

/// <summary>Contributes fixed text to the assembled context.</summary>
public sealed class LiteralContext<TState> : StepContextSource<TState> where TState : class, IWorkflowState
{
    /// <summary>Provides the text.</summary>
    public required string Text { get; init; }

    internal override ContextSourceDefinition Compile() => LiteralContextSource.Create(Text);
}

/// <summary>Projects a typed value from the current state.</summary>
public sealed class StateContext<TState, TValue> : StepContextSource<TState> where TState : class, IWorkflowState
{
    /// <summary>Selects the state value.</summary>
    public required Expression<Func<TState, TValue>> Selector { get; init; }

    internal override ContextSourceDefinition Compile()
    {
        ArgumentNullException.ThrowIfNull(Selector);
        return new StateContextSource { PropertyPath = Selector.Body.ToString(), Selector = Selector.Compile(), ValueType = typeof(TValue) };
    }
}

/// <summary>Queries a typed collection using a fixed or state-derived query.</summary>
public sealed class RetrievalContext<TState, TCollection> : StepContextSource<TState> where TState : class, IWorkflowState
{
    /// <summary>Specifies fixed query text.</summary>
    public string? Query { get; init; }

    /// <summary>Derives query text from state.</summary>
    public Func<TState, string>? QueryFrom { get; init; }

    /// <summary>Limits the number of results.</summary>
    public int? TopK { get; init; }

    /// <summary>Specifies the minimum relevance score.</summary>
    public decimal? MinRelevance { get; init; }

    /// <summary>Lists query filters in application order.</summary>
    public ImmutableArray<RetrievalFilter<TState>> Filters { get; init; } = [];

    internal override ContextSourceDefinition Compile()
    {
        if (Query is not null && QueryFrom is not null)
        {
            throw new InvalidOperationException("Use one of Query and QueryFrom for a retrieval source.");
        }

        var retrieval = new RetrievalDefinition
        {
            LiteralQuery = Query,
            QueryFactory = QueryFrom,
            Filters = Filters.Select(filter => filter.Compile()).ToArray(),
        };

        if (TopK is { } count)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(count, 1);
            retrieval = retrieval with { TopK = count };
        }

        if (MinRelevance is { } threshold)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(threshold, 0m);
            ArgumentOutOfRangeException.ThrowIfGreaterThan(threshold, 1m);
            retrieval = retrieval with { MinRelevance = threshold };
        }

        return new RetrievalContextSource { CollectionType = typeof(TCollection), Retrieval = retrieval };
    }
}

/// <summary>A named filter applied to a retrieval query.</summary>
public abstract class RetrievalFilter<TState> where TState : class, IWorkflowState
{
    /// <summary>Identifies the filter field.</summary>
    public required string Key { get; init; }

    internal abstract Definitions.RetrievalFilter Compile();
}

/// <summary>Filters a collection by a fixed value.</summary>
public sealed class FixedFilter<TState> : RetrievalFilter<TState> where TState : class, IWorkflowState
{
    /// <summary>Supplies the fixed comparison value.</summary>
    public required object Value { get; init; }

    internal override Definitions.RetrievalFilter Compile() => Definitions.RetrievalFilter.Static(Key, Value);
}

/// <summary>Filters a collection by a value selected from state.</summary>
public sealed class StateFilter<TState, TValue> : RetrievalFilter<TState> where TState : class, IWorkflowState
{
    /// <summary>Selects the comparison value when the query runs.</summary>
    public required Func<TState, TValue> Selector { get; init; }

    internal override Definitions.RetrievalFilter Compile() => Definitions.RetrievalFilter.Dynamic(Key, Selector);
}
