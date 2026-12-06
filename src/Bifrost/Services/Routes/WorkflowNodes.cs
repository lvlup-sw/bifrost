using System.Collections.Immutable;

namespace Strategos.Services.Routes;

/// <summary>A property-backed workflow node and its optional visit policies.</summary>
public abstract class WorkflowNode
{
    /// <summary>Gets the visit's attempt budget and delay.</summary>
    public RetryPolicy? Retry { get; init; }
    /// <summary>Gets the visit's time limit.</summary>
    public TimeSpan? Timeout { get; init; }
    /// <summary>Gets the named context policy.</summary>
    public string? Context { get; init; }
    /// <summary>Gets the named diagnostic policy.</summary>
    public string? Diagnostic { get; init; }
}

/// <summary>A node with a statically typed compensation reducer.</summary>
public abstract class WorkflowNode<TState> : WorkflowNode
{
    /// <summary>Gets the visit's compensation declaration.</summary>
    public Compensation<TState>? Compensation { get; init; }
}

/// <summary>Associates a stable compensation key with a named reducer.</summary>
public sealed record Compensation<TState>(string Key, Func<TState, CompensationContext, TState> Run);

/// <summary>Applies a named reducer to the workflow state.</summary>
public sealed class Step<TState> : WorkflowNode<TState>
{
    /// <summary>Gets the named state reducer.</summary>
    public required Func<TState, TState> Run { get; init; }
}

/// <summary>Starts the declared arms in order.</summary>
public class Fork : WorkflowNode;

/// <summary>A fork with a typed compensation policy.</summary>
public sealed class Fork<TState> : Fork
{
    /// <summary>Gets the visit's compensation declaration.</summary>
    public Compensation<TState>? Compensation { get; init; }
}

/// <summary>Names a fork arm independently of its target node.</summary>
public sealed record ForkArm(string Label, WorkflowNode Target);

/// <summary>Waits for arrivals from the declared predecessors.</summary>
public class Join : WorkflowNode;

/// <summary>A join that optionally folds all terminal arms into their original fork state.</summary>
public sealed class Join<TState> : Join
{
    /// <summary>Gets the ordered all-terminal merge. Omission selects an ordinary join.</summary>
    public Func<TState, ImmutableArray<JoinedWorkflowArm<TState>>, TState>? Merge { get; init; }
    /// <summary>Gets the visit's compensation declaration.</summary>
    public Compensation<TState>? Compensation { get; init; }
}

/// <summary>Evaluates ordered guards and a fallback destination.</summary>
public class Branch : WorkflowNode;

/// <summary>A branch with a typed compensation policy.</summary>
public sealed class Branch<TState> : Branch
{
    /// <summary>Gets the visit's compensation declaration.</summary>
    public Compensation<TState>? Compensation { get; init; }
}

/// <summary>Checks a named guard before each bounded iteration.</summary>
public sealed class Loop<TState> : WorkflowNode<TState>
{
    /// <summary>Gets the maximum number of iterations.</summary>
    public required int MaxIterations { get; init; }
    /// <summary>Gets the named loop guard.</summary>
    public required Func<TState, bool> While { get; init; }
}

/// <summary>An approval with a typed compensation policy.</summary>
public sealed class Approval<TState> : Approval
{
    /// <summary>Gets the visit's compensation declaration.</summary>
    public Compensation<TState>? Compensation { get; init; }
}

/// <summary>Calls the included child workflow and folds its completed state into the parent.</summary>
public sealed class Subworkflow<TState, TChild, TWorkflow> : WorkflowNode<TState> where TWorkflow : WorkflowDefinition<TChild>
{
    /// <summary>Gets the child input projection.</summary>
    public required Func<TState, TChild> Input { get; init; }
    /// <summary>Gets the parent state reducer on child completion.</summary>
    public required Func<TState, TChild, TState> OnCompleted { get; init; }
}

/// <summary>The optional reducers for non-success dispatch outcomes.</summary>
public sealed partial class Dispatch<TState, TRequest, TResult>
{
    /// <summary>Gets the failure reducer.</summary>
    public Func<TState, DispatchFailure, TState>? OnFailure { get; init; }
    /// <summary>Gets the cancellation reducer.</summary>
    public Func<TState, DispatchCancellation, TState>? OnCancelled { get; init; }
    /// <summary>Gets the supersession reducer.</summary>
    public Func<TState, DispatchSupersession, TState>? OnSuperseded { get; init; }
    /// <summary>Gets the reconciliation reducer.</summary>
    public Func<TState, DispatchReviewRequired, TState>? OnReviewRequired { get; init; }
}
