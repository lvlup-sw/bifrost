// =============================================================================
// <copyright file="ConventionMarkers.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

#if BIFROST_SCHEMA_LOCAL
namespace Bifrost.Schema.Conventions;
#elif BIFROST_WIRE_CONTRACTS
namespace Bifrost.Contracts.Conventions;
#else
namespace Bifrost.Conventions;
#endif

/// <summary>
/// Marks a type as a closed outcome (U-19). BFI009 rejects a discard, <c>default</c> or
/// catch-all arm that consumes it, so an added case fails the build at each consumer.
/// The scope file can also name a closed outcome; removing this attribute from a type
/// that the scope file names does not remove the obligation.
/// </summary>
/// <remarks>
/// The project that owns the declarations links this file in. The analyzer matches the
/// attributes by fully qualified name, so each assembly keeps its own internal copy.
/// </remarks>
[System.AttributeUsage(System.AttributeTargets.Class | System.AttributeTargets.Struct | System.AttributeTargets.Enum | System.AttributeTargets.Interface, Inherited = false)]
internal sealed class ClosedOutcomeAttribute : System.Attribute
{
}

/// <summary>
/// Marks an enum or abstract outcome type as intentionally open-ended on wire or protocol
/// boundaries, exempting it from BFI015's <c>[ClosedOutcome]</c> requirement.
/// </summary>
[System.AttributeUsage(System.AttributeTargets.Class | System.AttributeTargets.Struct | System.AttributeTargets.Enum | System.AttributeTargets.Interface, Inherited = false)]
internal sealed class OpenProtocolValueAttribute : System.Attribute
{
    /// <summary>Gets or sets the documented reason the protocol value is intentionally open.</summary>
    public string Reason { get; set; } = string.Empty;
}

/// <summary>
/// Marks a transition record as canonical (DR-25, BFI015): every routing, limit, side-record,
/// and failure-evidence field must be a required primary-constructor parameter without optional
/// <c>{ init; }</c> side-channels or default values.
/// </summary>
[System.AttributeUsage(System.AttributeTargets.Class | System.AttributeTargets.Struct, Inherited = false)]
internal sealed class CanonicalTransitionAttribute : System.Attribute
{
}

/// <summary>
/// Marks a resource type (such as <c>SlotReservation</c> or <c>FencedReader</c>) as requiring
/// lexical <c>using</c>/<c>await using</c> scoping or immediate ownership transfer (DR-26, BFI011).
/// </summary>
[System.AttributeUsage(System.AttributeTargets.Class | System.AttributeTargets.Struct, Inherited = false)]
internal sealed class MustScopeResourceAttribute : System.Attribute
{
}

/// <summary>
/// Marks a zero-allocation RAII struct or canonical resource wrapper that is permitted to encapsulate
/// paired setup/teardown <c>try / finally</c> ceremony on behalf of domain callers (BFI026).
/// </summary>
[System.AttributeUsage(System.AttributeTargets.Class | System.AttributeTargets.Struct, Inherited = false)]
internal sealed class ResourcePrimitiveAttribute : System.Attribute
{
}

/// <summary>
/// Marks a canonical retry policy struct or driver that owns transient fault classification and
/// <see cref="System.TimeProvider"/>-driven backoff (BFI020, BFI026).
/// </summary>
[System.AttributeUsage(System.AttributeTargets.Class | System.AttributeTargets.Struct, Inherited = false)]
internal sealed class RetryPolicyAttribute : System.Attribute
{
}

/// <summary>
/// Marks a method or type where a specific transient exception is intentionally handled without
/// emitting a warning log (DR-27, BFI008).
/// </summary>
[System.AttributeUsage(System.AttributeTargets.Method | System.AttributeTargets.Class | System.AttributeTargets.Struct, Inherited = false)]
internal sealed class ExpectedTransientExceptionAttribute : System.Attribute
{
    /// <summary>Gets or sets the reason the transient exception is expected.</summary>
    public string Reason { get; set; } = string.Empty;
}

/// <summary>
/// Declares a provider capability binding checked by BFI010 (U-15).
/// </summary>
[System.AttributeUsage(System.AttributeTargets.Class | System.AttributeTargets.Struct, AllowMultiple = true, Inherited = false)]
internal sealed class ProviderCapabilityAttribute : System.Attribute
{
    /// <summary>Initializes a new instance of the <see cref="ProviderCapabilityAttribute"/> class.</summary>
    /// <param name="capability">The capability identifier.</param>
    public ProviderCapabilityAttribute(string capability)
    {
        this.Capability = capability;
    }

    /// <summary>Gets the capability identifier.</summary>
    public string Capability { get; }

    /// <summary>Gets or sets the required member name on the declaring type.</summary>
    public string? RequiredMember { get; set; }

    /// <summary>Gets or sets the test adapter type verifying this capability against the oracle.</summary>
    public string? TestBinding { get; set; }
}

/// <summary>
/// Declares a workflow verb binding checked by BFI010 across <c>RunArtifactOrigin x RunScopeKind x LeaseForm</c> (DR-25).
/// </summary>
[System.AttributeUsage(System.AttributeTargets.Class | System.AttributeTargets.Struct, AllowMultiple = true, Inherited = false)]
internal sealed class WorkflowVerbAttribute : System.Attribute
{
    /// <summary>Initializes a new instance of the <see cref="WorkflowVerbAttribute"/> class.</summary>
    /// <param name="verb">The workflow verb name.</param>
    public WorkflowVerbAttribute(string verb)
    {
        this.Verb = verb;
    }

    /// <summary>Gets the workflow verb name.</summary>
    public string Verb { get; }

    /// <summary>Gets or sets the required handler member name.</summary>
    public string? RequiredMember { get; set; }

    /// <summary>Gets or sets the conformance test binding verifying this verb.</summary>
    public string? TestBinding { get; set; }
}

/// <summary>
/// Marks a store type or method as a content-checked replay boundary (DR-23, BFI016).
/// </summary>
[System.AttributeUsage(System.AttributeTargets.Class | System.AttributeTargets.Struct | System.AttributeTargets.Method, Inherited = false)]
internal sealed class ReplayBoundaryAttribute : System.Attribute
{
}

/// <summary>
/// Marks a test helper method or class that intentionally controls lock-wait timing probes (DR-31, BFI013).
/// </summary>
[System.AttributeUsage(System.AttributeTargets.Class | System.AttributeTargets.Method, AllowMultiple = true, Inherited = false)]
internal sealed class LockWaitTimingControlAttribute : System.Attribute
{
}

/// <summary>
/// Marks a SQL function definition as intentionally exempt from <c>SET plan_cache_mode = force_custom_plan</c> (PG006).
/// </summary>
[System.AttributeUsage(System.AttributeTargets.Class | System.AttributeTargets.Method | System.AttributeTargets.Field, Inherited = false)]
internal sealed class StaticGenericPlanSafeAttribute : System.Attribute
{
    /// <summary>Gets or sets the reason generic plans are safe for this function.</summary>
    public string Reason { get; set; } = string.Empty;
}

/// <summary>
/// Marks an enum as the one declaration of durable positions (U-12). Every member must
/// carry <see cref="DurablePositionAttribute"/>; BFI007 checks the bindings against
/// <see cref="Bindings"/>.
/// </summary>
[System.AttributeUsage(System.AttributeTargets.Enum, Inherited = false)]
internal sealed class DurablePositionCatalogAttribute : System.Attribute
{
    /// <summary>Initializes a new instance of the <see cref="DurablePositionCatalogAttribute"/> class.</summary>
    /// <param name="bindings">The type whose methods discover and recover each position.</param>
    public DurablePositionCatalogAttribute(System.Type bindings)
    {
        this.Bindings = bindings;
    }

    /// <summary>Gets the type whose methods discover and recover each position.</summary>
    public System.Type Bindings { get; }
}

/// <summary>The binding that lets a deployment with no live host rediscover a position.</summary>
internal enum DurableWakeSource
{
    Unspecified,
    Queue,
    Lease,
    Allocator,
    InputOrTimeout,
    Participant,
    Operator,
    Relay,
}

/// <summary>
/// Declares one durable position: the evidence committed with it, the method that
/// discovers it on a fresh host and the method that recovers it (U-12, BFI007).
/// </summary>
[System.AttributeUsage(System.AttributeTargets.Field, Inherited = false)]
internal sealed class DurablePositionAttribute : System.Attribute
{
    /// <summary>Gets or sets the type of the evidence committed with the position.</summary>
    public System.Type? Evidence { get; set; }

    /// <summary>Gets or sets the name of the discovery method on the catalog's binding type.</summary>
    public string? Discovery { get; set; }

    /// <summary>Gets or sets the wake source that remains observable after all processes exit.</summary>
    public DurableWakeSource Wake { get; set; }

    /// <summary>Gets or sets the name of the recovery method on the catalog's binding type.</summary>
    public string? Recovery { get; set; }
}

/// <summary>
/// Marks an enum as the successor matrix of one position catalog (DR-8, U-12). Every member must carry
/// <see cref="DurableSuccessorAttribute"/>; BFI007 checks that each successor names positions of the catalog, and that
/// each position of the catalog is named by a successor.
/// </summary>
[System.AttributeUsage(System.AttributeTargets.Enum, Inherited = false)]
internal sealed class DurableSuccessorMatrixAttribute : System.Attribute
{
    /// <summary>Initializes a new instance of the <see cref="DurableSuccessorMatrixAttribute"/> class.</summary>
    /// <param name="positions">The enum that carries <see cref="DurablePositionCatalogAttribute"/>.</param>
    public DurableSuccessorMatrixAttribute(System.Type positions)
    {
        this.Positions = positions;
    }

    /// <summary>Gets the position catalog.</summary>
    public System.Type Positions { get; }
}

/// <summary>
/// Declares one successor of a transition: the positions of the catalog where it can leave the run, each of which has a
/// recovery binding. A successor that names no position must be terminal (BFI007).
/// </summary>
[System.AttributeUsage(System.AttributeTargets.Field, Inherited = false)]
internal sealed class DurableSuccessorAttribute : System.Attribute
{
    /// <summary>Initializes a new instance of the <see cref="DurableSuccessorAttribute"/> class.</summary>
    /// <param name="positions">The members of the position catalog where the successor can leave the run.</param>
    public DurableSuccessorAttribute(params object[] positions)
    {
        this.Positions = positions;
    }

    /// <summary>Gets the positions where the successor can leave the run.</summary>
    public System.Collections.Generic.IReadOnlyList<object> Positions { get; }

    /// <summary>Gets or sets a value indicating whether the successor ends the run.</summary>
    public bool Terminal { get; set; }
}

/// <summary>
/// Marks a worker or ingress hot-path callable or type that executes per-step, per-retry, per-memo,
/// or per-signal persistence and must amortize commits through <c>GroupCommitLane&lt;TIn, TOut&gt;</c> (U-21, BFI028).
/// </summary>
[System.AttributeUsage(System.AttributeTargets.Method | System.AttributeTargets.Class | System.AttributeTargets.Struct, Inherited = false)]
internal sealed class HotExecutionPathAttribute : System.Attribute
{
}

/// <summary>
/// Marks a single-row SQL store method that performs an unbatched commit and may not be invoked
/// directly from a <see cref="HotExecutionPathAttribute"/> callable outside <c>GroupCommitLane</c> (U-21, BFI028).
/// </summary>
[System.AttributeUsage(System.AttributeTargets.Method, Inherited = false)]
internal sealed class SingleRowStoreCommandAttribute : System.Attribute
{
}

/// <summary>
/// Marks a pure read-only inspection probe or diagnostic hook exposed exclusively to tests (U-23, BFI033).
/// Requires a non-empty <see cref="Reason"/> and is forbidden on SQL store commands, database persistence
/// wrappers, and <c>GroupCommitLane&lt;TIn, TOut&gt;</c> paths.
/// </summary>
[System.AttributeUsage(
    System.AttributeTargets.Method | System.AttributeTargets.Property | System.AttributeTargets.Field | System.AttributeTargets.Event,
    Inherited = false)]
internal sealed class TestSeamAttribute : System.Attribute
{
    /// <summary>Gets or sets the non-empty rationale explaining why this read-only test seam exists.</summary>
    public string? Reason { get; set; }
}
