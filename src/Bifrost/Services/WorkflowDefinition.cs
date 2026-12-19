// =============================================================================
// <copyright file="WorkflowDefinition.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Text.Json.Serialization;
#if !BIFROST_ANALYZER
using Bifrost.Definitions;
#endif

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel;
#else
namespace Bifrost.Services;
#endif

/// <summary>A versioned workflow state and its named node graph.</summary>
public sealed record WorkflowDefinition(VersionedKey Key, string StateSchema, string? Entry, ImmutableArray<NodeDefinition> Nodes)
{
    /// <summary>The run migrations that this workflow accepts. Only a format 4 declaration has them.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public ImmutableArray<WorkflowMigration> Migrations { get; init; }
}

/// <summary>
/// A run migration into a workflow: an operator moves a run of the source program to the target node, with a new
/// generation. A failure leaves the run unchanged.
/// </summary>
/// <param name="SourceGraphDigest">The digest of the source program.</param>
/// <param name="SourceWorkflow">The workflow version of the source program that the run belongs to.</param>
/// <param name="Target">The node where the moved run continues.</param>
/// <param name="State">
/// The RFC 8785 canonical text of the portable expression that reads <c>state</c> in the source state schema and gives
/// the state of this workflow.
/// </param>
public sealed record WorkflowMigration(string SourceGraphDigest, VersionedKey SourceWorkflow, string Target, string State);

/// <summary>A node and the portable data used by its transition and runtime policies.</summary>
public sealed record NodeDefinition(
    string Key,
    NodeKind Kind,
    ImmutableArray<EdgeDefinition> Edges,
    BindingReference? Function = null,
    DispatchDefinition? Dispatch = null,
    SubworkflowDefinition? Subworkflow = null,
    ImmutableArray<string> JoinSources = default,
    int? MaxIterations = null,
    string? ApprovalGrant = null,
    RetryPolicy? Retry = null,
    TimeSpan? Timeout = null,
    CompensationDefinition? Compensation = null,
    string? Context = null,
    string? Diagnostic = null)
{
    /// <summary>The optional application message projected at this explicit End.</summary>
    public TerminalEmission? Emit { get; init; }

    /// <summary>The optional ontology action reference performed by this node occurrence.</summary>
    public WorkflowActionReference? Action { get; init; }

    /// <summary>The external signal contract awaited by a signal node.</summary>
    public SignalDefinition? Signal { get; init; }

    /// <summary>The join inputs, empty for nodes that do not use joins.</summary>
    public ImmutableArray<string> JoinSources { get; init; } = JoinSources.IsDefault ? [] : JoinSources;
}

/// <summary>Identifies a named external signal and the portable schema of its payload.</summary>
public sealed record SignalDefinition(string SignalName, string PayloadSchema);

/// <summary>The kind of transition a node performs.</summary>
public enum NodeKind
{
    /// <summary>Applies a local state transition.</summary>
    Step,

    /// <summary>Dispatches a typed job and waits for an outcome.</summary>
    Dispatch,

    /// <summary>Routes by ordered guards and a fallback edge.</summary>
    Branch,

    /// <summary>Starts all outbound branches.</summary>
    Fork,

    /// <summary>Waits for its declared branch arrivals.</summary>
    Join,

    /// <summary>Evaluates a bounded iteration and exit.</summary>
    Loop,

    /// <summary>Suspends for an authorized decision.</summary>
    Approval,

    /// <summary>Runs a versioned child workflow.</summary>
    Subworkflow,

    /// <summary>Completes this workflow.</summary>
    End,

    /// <summary>Suspends until a fixed or state-projected duration elapses.</summary>
    Sleep,

    /// <summary>Suspends until a named external signal arrives or an optional deadline elapses.</summary>
    Signal,
}

/// <summary>Labels a transition and optionally associates it with a named function.</summary>
/// <remarks>A null target terminates the selected path unless it represents a suspended review.</remarks>
public sealed record EdgeDefinition(EdgeKind Kind, string Label, string? Target = null, BindingReference? Function = null);

/// <summary>A fork arm whose stable label can differ from its entry node.</summary>
public sealed record ForkArm(string Label, string Target);

/// <summary>Portable dispatch results, control-flow edges, and approval dispositions.</summary>
public enum EdgeKind
{
    /// <summary>An unconditional next step or fork branch.</summary>
    Next,

    /// <summary>A conditional branch in declaration order.</summary>
    Case,

    /// <summary>A branch fallback.</summary>
    Otherwise,

    /// <summary>The bounded portion of a loop.</summary>
    Iterate,

    /// <summary>The loop's exit.</summary>
    Exit,

    /// <summary>A successful job and its result.</summary>
    Success,

    /// <summary>A failed job and its failure details.</summary>
    Failure,

    /// <summary>A cancelled job.</summary>
    Cancelled,

    /// <summary>A job superseded by another generation.</summary>
    Superseded,

    /// <summary>A suspension requiring reconciliation, even with no explicit successor.</summary>
    ReviewRequired,

    /// <summary>A positive authorized approval decision.</summary>
    Approved,

    /// <summary>A negative authorized approval decision.</summary>
    Rejected,

    /// <summary>An external named signal and its typed payload.</summary>
    Signaled,

    /// <summary>An elapsed signal wait deadline.</summary>
    TimedOut,
}

/// <summary>Portable bindings associated with one typed job dispatch.</summary>
public sealed record DispatchDefinition(
    VersionedKey Job,
    BindingReference? Request,
    BindingReference? Operation,
    BindingReference? Deadline);

/// <summary>A typed child workflow and its input and completion projections.</summary>
public sealed record SubworkflowDefinition(
    VersionedKey Workflow,
    BindingReference Input,
    BindingReference Completion)
{
    /// <summary>Coordinator support for bounded child sets and ordered outcome selection.</summary>
    public const string Capability = "first-child.v1";

    /// <summary>Maximum live handles for first-child waits. A null limit denotes an ordinary single child call.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public int? MaxOutstanding { get; init; }

    internal static string SelectionSchema(string state) => "child-selection.v1." + state;
    internal static string CompletionSchema(string state) => "child-completion.v1." + state;
}

/// <summary>A visit-scoped retry policy.</summary>
public sealed record RetryPolicy(int MaxAttempts, TimeSpan Delay);

/// <summary>Portable bindings associated with an asynchronous compensating job dispatch.</summary>
public sealed record CompensationDispatchDefinition(
    VersionedKey Job,
    BindingReference? Request,
    BindingReference? Operation = null,
    BindingReference? Deadline = null,
    BindingReference? OnSuccess = null,
    RetryPolicy? Retry = null);

/// <summary>A named compensation step scoped to the service, workflow version, and node.</summary>
public sealed record CompensationDefinition(string Key, BindingReference? Function = null)
{
    /// <summary>The optional asynchronous compensating job dispatch.</summary>
    public CompensationDispatchDefinition? Dispatch { get; init; }

    /// <summary>The optional ontology inverse action reference performed by this compensation.</summary>
    public WorkflowActionReference? InverseAction { get; init; }
}

/// <summary>Details passed to a typed failure reducer.</summary>
public sealed record DispatchFailure(string Code, string? Detail = null);

/// <summary>Details passed to a cancellation reducer.</summary>
public sealed record DispatchCancellation(string? Reason = null);

/// <summary>Details passed to a supersession reducer.</summary>
public sealed record DispatchSupersession(long Generation);

/// <summary>Details passed to a reducer when reconciliation is required.</summary>
public sealed record DispatchReviewRequired(string Code, string? Detail = null);

/// <summary>Identifies the original visit, effect, and rollback sequence when compensating.</summary>
public sealed record CompensationContext(
    string InvocationId,
    string EffectId,
    Guid RollbackId = default,
    long Sequence = 0,
    string? Node = null);

/// <summary>A terminal arm and its independent state at an ordered all-terminal join.</summary>
public sealed record JoinedWorkflowArm<TState>(string Arm, string Outcome, TState State);

#if !BIFROST_ANALYZER
/// <summary>The outcome of one dispatch. A successful result can itself be a business decline.</summary>
/// <typeparam name="TResult">The declared job result type.</typeparam>
#if NET11_0_OR_GREATER
public closed record DispatchOutcome<TResult>
#else
public abstract record DispatchOutcome<TResult>
#endif
{
    private DispatchOutcome() { }

    /// <summary>The job committed a result.</summary>
    /// <param name="Result">The business result.</param>
    public sealed record Succeeded(TResult Result) : DispatchOutcome<TResult>;

    /// <summary>The attempt failed after its retry budget.</summary>
    /// <param name="Failure">The recorded failure.</param>
    public sealed record Failed(DispatchFailure Failure) : DispatchOutcome<TResult>;

    /// <summary>The dispatch was cancelled.</summary>
    /// <param name="Cancellation">The recorded cancellation.</param>
    public sealed record Cancelled(DispatchCancellation Cancellation) : DispatchOutcome<TResult>;

    /// <summary>A later generation replaced the work.</summary>
    /// <param name="Supersession">The replacing generation.</param>
    public sealed record Superseded(DispatchSupersession Supersession) : DispatchOutcome<TResult>;

    /// <summary>The effect needs reconciliation. Without a review route the run stays suspended.</summary>
    /// <param name="Review">The recorded ambiguity.</param>
    public sealed record ReviewRequired(DispatchReviewRequired Review) : DispatchOutcome<TResult>;
}
#endif
