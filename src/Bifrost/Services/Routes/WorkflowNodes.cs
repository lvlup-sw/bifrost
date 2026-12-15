using System.Collections.Immutable;
using Bifrost.Definitions;

namespace Bifrost.Services.Routes;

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
    /// <summary>Gets the optional ontology action reference bound to this node occurrence.</summary>
    public WorkflowActionReference? Action { get; init; }
}

/// <summary>A node with a statically typed compensation reducer or compensating job.</summary>
public abstract class WorkflowNode<TState> : WorkflowNode
{
    /// <summary>Gets the visit's compensation declaration.</summary>
    public Compensation<TState>? Compensation { get; init; }
}

/// <summary>Associates a stable compensation key with either a pure state reducer or an asynchronous compensating job.</summary>
public sealed record Compensation<TState>
{
    /// <summary>Initializes a new pure state-reducer <see cref="Compensation{TState}"/> instance.</summary>
    /// <param name="Key">The stable compensation key.</param>
    /// <param name="Run">The static state reducer.</param>
    /// <param name="InverseAction">The optional ontology inverse action reference.</param>
    public Compensation(
        string Key,
        Func<TState, CompensationContext, TState> Run,
        WorkflowActionReference? InverseAction = null)
    {
        this.Key = PortableIdentity.RequireIdentifier(Key);
        this.Run = Run ?? throw new ArgumentNullException(nameof(Run));
        this.InverseAction = InverseAction;
    }

    private Compensation(
        string key,
        string jobKey,
        int jobVersion,
        string jobInputSchema,
        string jobResultSchema,
        object job,
        Delegate request,
        Delegate? onSuccess,
        Delegate? operationKey,
        Delegate? admissionDeadline,
        RetryPolicy? retry,
        WorkflowActionReference? inverseAction)
    {
        Key = PortableIdentity.RequireIdentifier(key);
        JobKey = jobKey;
        JobVersion = jobVersion;
        JobInputSchema = jobInputSchema;
        JobResultSchema = jobResultSchema;
        Job = job;
        JobRequest = request;
        JobOnSuccess = onSuccess;
        JobOperationKey = operationKey;
        JobAdmissionDeadline = admissionDeadline;
        JobRetry = retry;
        InverseAction = inverseAction;
    }

    /// <summary>Gets the stable compensation key.</summary>
    public string Key { get; }

    /// <summary>Gets the pure synchronous compensation reducer when pure compensation is configured.</summary>
    public Func<TState, CompensationContext, TState>? Run { get; }

    /// <summary>Gets the optional ontology inverse action reference.</summary>
    public WorkflowActionReference? InverseAction { get; init; }

    /// <summary>Gets the compensating catalog job key when job-backed compensation is configured.</summary>
    public string? JobKey { get; }

    /// <summary>Gets the compensating catalog job version when job-backed compensation is configured.</summary>
    public int? JobVersion { get; }

    /// <summary>Gets the compensating job input schema when job-backed compensation is configured.</summary>
    public string? JobInputSchema { get; }

    /// <summary>Gets the compensating job result schema when job-backed compensation is configured.</summary>
    public string? JobResultSchema { get; }

    /// <summary>Gets the compensating catalog job declaration when job-backed compensation is configured.</summary>
    public object? Job { get; }

    /// <summary>Gets the compensating job request projection delegate when job-backed compensation is configured.</summary>
    public Delegate? JobRequest { get; }

    /// <summary>Gets the optional compensating job result state reducer delegate.</summary>
    public Delegate? JobOnSuccess { get; }

    /// <summary>Gets the optional compensating job operation-key projection delegate.</summary>
    public Delegate? JobOperationKey { get; }

    /// <summary>Gets the optional compensating job admission-deadline projection delegate.</summary>
    public Delegate? JobAdmissionDeadline { get; }

    /// <summary>Gets the optional compensating job retry policy.</summary>
    public RetryPolicy? JobRetry { get; }

    /// <summary>Creates an asynchronous job-backed compensation declaration.</summary>
    public static Compensation<TState> FromJob<TRequest, TResult>(
        string key,
        Job<TRequest, TResult> job,
        Func<TState, CompensationContext, TRequest> request,
        Func<TState, TResult, TState>? onSuccess = null,
        Func<TState, CompensationContext, OperationKey>? operationKey = null,
        Func<TState, CompensationContext, DateTimeOffset>? admissionDeadline = null,
        RetryPolicy? retry = null,
        WorkflowActionReference? inverseAction = null)
    {
        ArgumentNullException.ThrowIfNull(job);
        ArgumentNullException.ThrowIfNull(request);
        return new(
            key,
            job.Key,
            job.Version,
            job.InputSchema,
            job.ResultSchema,
            job,
            request,
            onSuccess,
            operationKey,
            admissionDeadline,
            retry,
            inverseAction);
    }
}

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

/// <summary>Suspends workflow execution for a fixed or state-projected duration.</summary>
public sealed class Sleep<TState> : WorkflowNode<TState>
{
    /// <summary>Gets the fixed sleep duration when a constant delay is configured.</summary>
    public TimeSpan? Duration { get; init; }

    /// <summary>Gets the static duration selector when a state-projected delay is configured.</summary>
    public Func<TState, TimeSpan>? SelectDuration { get; init; }
}

/// <summary>Suspends until a named external signal with a typed payload arrives or an optional timeout elapses.</summary>
public sealed class Signal<TState, TPayload>(string signalName, string payloadSchema) : WorkflowNode<TState>
{
    /// <summary>Creates a signal node using the contract shared with external producers.</summary>
    public Signal(string signalName, MessageContract<TPayload> contract)
        : this(signalName, (contract ?? throw new ArgumentNullException(nameof(contract))).Schema)
    {
    }

    /// <summary>Gets the portable external signal name.</summary>
    public string SignalName { get; } = signalName;

    /// <summary>Gets the portable payload schema identifier.</summary>
    public string PayloadSchema { get; } = payloadSchema;

    /// <summary>Gets the state reducer applied when the signal payload is delivered.</summary>
    public required Func<TState, TPayload, TState> OnSignaled { get; init; }

    /// <summary>Gets the optional state reducer applied when the signal wait times out.</summary>
    public Func<TState, TState>? OnTimedOut { get; init; }
}

/// <summary>Starts bounded children of an included definition, folds one eligible outcome and selects again until drained.</summary>
public sealed class AwaitFirstChild<TState, TChild, TWorkflow> : WorkflowNode<TState> where TWorkflow : WorkflowDefinition<TChild>
{
    /// <summary>Maximum number of unconsumed children, from 1 through 128.</summary>
    public required int MaxOutstanding { get; init; }

    /// <summary>Computes starts and eligible keys from immutable parent state. Cancellation stops new starts and drains existing children.</summary>
    public required Func<TState, ChildSelection<TChild>> Select { get; init; }

    /// <summary>Folds a terminal child into parent state without cancelling siblings.</summary>
    public required Func<TState, ChildCompletion<TChild>, TState> OnFirst { get; init; }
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
