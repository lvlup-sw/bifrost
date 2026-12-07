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

    internal void Apply(IStepConfiguration<TState> configuration, StepPlanCompiler<TState> compiler)
    {
        if (Action is { } action)
        {
            configuration.Performs(action);
        }

        if (RequiredConfidence is { } confidence)
        {
            configuration.RequireConfidence(confidence);
        }

        if (!OnLowConfidence.IsDefault)
        {
            configuration.OnLowConfidence(path => compiler.Path(OnLowConfidence, path));
        }

        Compensation?.Apply(configuration);

        if (Retry is { InitialDelay: { } delay } retry)
        {
            configuration.WithRetry(retry.MaxAttempts, delay);
        }
        else if (Retry is { } immediate)
        {
            configuration.WithRetry(immediate.MaxAttempts);
        }

        if (Timeout is { } timeout)
        {
            configuration.WithTimeout(timeout);
        }

        if (Validation is { } guard)
        {
            configuration.ValidateState(guard.Predicate, guard.ErrorMessage);
        }

        if (!Context.IsDefault)
        {
            configuration.WithContext(context =>
            {
                foreach (var source in Context)
                {
                    source.Apply(context);
                }
            });
        }
    }
}

/// <summary>Configuration shared by typed compensation steps.</summary>
public abstract class StepCompensation<TState> where TState : class, IWorkflowState
{
    /// <summary>Identifies the inverse ontology action.</summary>
    public WorkflowActionReference? InverseAction { get; init; }

    /// <summary>Sets the execution timeout.</summary>
    public TimeSpan? Timeout { get; init; }

    internal abstract void Apply(IStepConfiguration<TState> configuration);
}

/// <summary>Runs a typed compensation step, optionally with an inverse action and a deadline.</summary>
public sealed class StepCompensation<TState, TStep> : StepCompensation<TState>
    where TState : class, IWorkflowState where TStep : class, IWorkflowStep<TState>
{
    internal override void Apply(IStepConfiguration<TState> configuration)
    {
        if (InverseAction is { } action)
        {
            if (Timeout is { } timeout)
            {
                configuration.Compensate<TStep>(action, timeout);
            }
            else
            {
                configuration.Compensate<TStep>(action);
            }
        }
        else if (Timeout is { } limit)
        {
            configuration.Compensate<TStep>(limit);
        }
        else
        {
            configuration.Compensate<TStep>();
        }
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
    internal abstract void Apply(IContextBuilder<TState> context);
}

/// <summary>Contributes fixed text to the assembled context.</summary>
public sealed class LiteralContext<TState> : StepContextSource<TState> where TState : class, IWorkflowState
{
    /// <summary>Provides the text.</summary>
    public required string Text { get; init; }

    internal override void Apply(IContextBuilder<TState> context) => context.FromLiteral(Text);
}

/// <summary>Projects a typed value from the current state.</summary>
public sealed class StateContext<TState, TValue> : StepContextSource<TState> where TState : class, IWorkflowState
{
    /// <summary>Selects the state value.</summary>
    public required Expression<Func<TState, TValue>> Selector { get; init; }

    internal override void Apply(IContextBuilder<TState> context) => context.FromState(Selector);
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

    internal override void Apply(IContextBuilder<TState> context) => context.FromRetrieval<TCollection>(retrieval =>
    {
        if (Query is not null && QueryFrom is not null)
        {
            throw new InvalidOperationException("Use one of Query and QueryFrom for a retrieval source.");
        }

        if (Query is { } query)
        {
            retrieval.Query(query);
        }

        if (QueryFrom is { } factory)
        {
            retrieval.Query(factory);
        }

        if (TopK is { } count)
        {
            retrieval.TopK(count);
        }

        if (MinRelevance is { } threshold)
        {
            retrieval.MinRelevance(threshold);
        }

        foreach (var filter in Filters)
        {
            filter.Apply(retrieval);
        }
    });
}

/// <summary>A named filter applied to a retrieval query.</summary>
public abstract class RetrievalFilter<TState> where TState : class, IWorkflowState
{
    /// <summary>Identifies the filter field.</summary>
    public required string Key { get; init; }

    internal abstract void Apply<TCollection>(IRetrievalBuilder<TState, TCollection> retrieval);
}

/// <summary>Filters a collection by a fixed value.</summary>
public sealed class FixedFilter<TState> : RetrievalFilter<TState> where TState : class, IWorkflowState
{
    /// <summary>Supplies the fixed comparison value.</summary>
    public required object Value { get; init; }

    internal override void Apply<TCollection>(IRetrievalBuilder<TState, TCollection> retrieval) => retrieval.Filter(Key, Value);
}

/// <summary>Filters a collection by a value selected from state.</summary>
public sealed class StateFilter<TState, TValue> : RetrievalFilter<TState> where TState : class, IWorkflowState
{
    /// <summary>Selects the comparison value when the query runs.</summary>
    public required Func<TState, TValue> Selector { get; init; }

    internal override void Apply<TCollection>(IRetrievalBuilder<TState, TCollection> retrieval) => retrieval.Filter(Key, Selector);
}
