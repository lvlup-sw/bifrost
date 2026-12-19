// =============================================================================
// <copyright file="ServiceDefinition.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Immutable;
using System.Text.Json.Serialization;

#if BIFROST_ANALYZER
namespace Bifrost.Generators.ServiceModel;
#else
namespace Bifrost.Services;
#endif

/// <summary>Marks a property-authored service catalog for compilation.</summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false)]
public sealed class ServiceAttribute : Attribute
{
    /// <summary>Marks a declaration for the specified service key.</summary>
    public ServiceAttribute(string serviceKey) => this.ServiceKey = PortableIdentity.RequireIdentifier(serviceKey);

    /// <summary>The stable service name.</summary>
    public string ServiceKey { get; }

    /// <summary>Gets or sets a value indicating whether the catalog is a portable program.</summary>
    /// <remarks>
    /// A portable catalog opts in as a whole: the generator lowers the function of each position to a portable
    /// expression, and a position that has no portable form fails the build at its span. The default is false.
    /// </remarks>
    public bool Portable { get; set; }
}

/// <summary>The immutable, portable input to service validation and lowering.</summary>
public sealed record ServiceDefinition(
    string ServiceKey,
    int FormatVersion,
    ImmutableArray<PoolDefinition> Pools,
    ImmutableArray<JobDefinition> Jobs,
    ImmutableArray<WorkflowDefinition> Workflows,
    ImmutableArray<ScheduleDefinition> Schedules,
    ImmutableArray<string> RequiredCapabilities,
    ImmutableArray<RoleContractDefinition> RoleContracts,
    ImmutableArray<ModuleReference> Imports)
{
    /// <summary>The explicitly selected normalization. Absent or 1 reads the historical graph contract.</summary>
    public int? NormalizationVersion { get; init; }

    /// <summary>The optional features that a reader must support. Only a format 4 declaration has them.</summary>
    /// <remarks>The list is in document order. An absent list and an empty list mean the same: no feature.</remarks>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public ImmutableArray<string> Features { get; init; }

    /// <summary>The pinned schemas of states, jobs, signals and messages. Only a format 4 declaration has them.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public ImmutableArray<SchemaDefinition> Schemas { get; init; }

    /// <summary>The RFC 8785 canonical text of the format 4 document that this declaration was read from.</summary>
    /// <remarks>
    /// The text is the identity of a format 4 declaration: its digest is the SHA-256 of these bytes. Only the
    /// declaration reader sets it, and it is not part of the serialized graph.
    /// </remarks>
    internal string? PortableSource { get; init; }
}

/// <summary>A pinned schema of a format 4 declaration: its identifier, the digest of its shape and the shape.</summary>
/// <param name="Id">The schema identifier.</param>
/// <param name="Digest">The lowercase SHA-256 of the RFC 8785 bytes of the shape.</param>
/// <param name="Shape">The RFC 8785 canonical text of the shape, in the closed schema profile.</param>
public sealed record SchemaDefinition(string Id, string Digest, string Shape);

/// <summary>A versioned dependency on a portable service module.</summary>
public sealed record ModuleReference(VersionedKey Key, string Digest);

/// <summary>Declares schema compatibility and required capabilities of a host role.</summary>
public sealed record RoleContractDefinition(ServiceRole Role, int SchemaVersion, ImmutableArray<string> RequiredCapabilities);

/// <summary>Identifies the independently deployed programs that consume a service graph.</summary>
public enum ServiceRole
{
    /// <summary>Resumes workflows and records dispatch intent.</summary>
    Coordinator,

    /// <summary>Allocates and dispatches work.</summary>
    Dispatcher,

    /// <summary>Executes a bound job.</summary>
    Worker,
}

/// <summary>A pool's ordering, routing source, and bounds on deployed capacity.</summary>
public sealed record PoolDefinition(
    string Key,
    PoolOrdering Ordering,
    int Capacity,
    int PerTenantConcurrency,
    int MinimumCapacity,
    int MaximumCapacity,
    BindingReference? Tenant = null,
    BindingReference? FairnessKey = null);

/// <summary>Portable pool selection policy.</summary>
public enum PoolOrdering
{
    /// <summary>Rotate eligible tenants and their ready fairness keys, then select by exact priority within the turn.</summary>
    TenantRotation,

    /// <summary>Select eligible items by admission order.</summary>
    FirstInFirstOut,

    /// <summary>Rotate eligible tenants and their ready fairness keys, then sample priority stripes within the turn.</summary>
    TenantRotationRelaxedPriority,

    /// <summary>Select the smallest virtual time across all eligible tenants and fairness keys.</summary>
    PoolWidePriority,
}

/// <summary>Authoritative formation limits for independent producers of one batch job.</summary>
public sealed record BatchPolicy
{
    /// <summary>Versioned identity of the host's pure item projection.</summary>
    public string KeySelector { get; init; } = string.Empty;

    /// <summary>Maximum members per dispatch.</summary>
    public int MaxItems { get; init; }

    /// <summary>Time from the oldest acceptance to eligibility.</summary>
    public TimeSpan MaxAge { get; init; }

    /// <summary>Time to reserve for dispatch before the earliest member deadline. Zero preserves age-only timers.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public TimeSpan FlushBeforeDeadline { get; init; }

    /// <summary>Maximum sum of serialized UTF-8 item payload sizes.</summary>
    public int MaxBytes { get; init; }

    /// <summary>Maximum sends per member including retries explicitly authorized by its outcome.</summary>
    public int MaxAttempts { get; init; }

    /// <summary>Capability required for the batch envelope and independent producer receipts.</summary>
    public const string Capability = "keyed-batch.v1";

    /// <summary>Capability for per-member deadline driven sealing.</summary>
    public const string DeadlineCapability = "batch-deadline.v1";

    internal bool IsValid => FlushBeforeDeadline >= TimeSpan.Zero && FlushBeforeDeadline <= TimeSpan.FromDays(365) &&
        FlushBeforeDeadline.Ticks % TimeSpan.TicksPerMillisecond == 0 && MaxItems is > 0 and <= 10000 && MaxBytes > 0 && MaxAttempts is > 0 and <= 1000 &&
        MaxAge >= TimeSpan.FromMilliseconds(1) && MaxAge <= TimeSpan.FromDays(365);
}

/// <summary>A typed job projected into portable schema and runtime requirements.</summary>
public sealed record JobDefinition(
    VersionedKey Key,
    string Pool,
    string InputSchema,
    string ResultSchema,
    JobRecovery Recovery,
    string? Dependency,
    TimeSpan? ReceiptRetention,
    BindingReference? Handler)
{
    internal const string OperationCapability = "operation-quota.v1";

    /// <summary>Gets the optional policy for grouping independent submissions into one handler call.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public BatchPolicy? Batch { get; init; }

    /// <summary>Logical resources charged per explicit metered operation, independently of launch.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    public ImmutableArray<string> OperationDependencies { get; init; }

    /// <summary>The authored retry policy for durable standalone invocations, when supplied.</summary>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public RetryPolicy? StandaloneRetry { get; init; }
}

/// <summary>Controls whether ambiguous attempts may be replayed.</summary>
public enum JobRecovery
{
    /// <summary>Reconcile an ambiguous outcome before considering another attempt.</summary>
    Reconcile,

    /// <summary>The declared effect supports safe repeated requests with the same effect identity.</summary>
    Idempotent,
}

/// <summary>Names a function and the ordered portable schemas of its parameters and result.</summary>
public sealed record BindingReference(string Id, ImmutableArray<string> InputSchemas, string OutputSchema)
{
    /// <summary>The RFC 8785 canonical text of the portable expression that this function position evaluates.</summary>
    /// <remarks>
    /// Only a format 4 declaration has expressions. The host evaluates the expression, so it registers no function
    /// for the position. A null value names a function that the host registers under <see cref="Id"/>.
    /// </remarks>
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Expression { get; init; }
}

/// <summary>Built-in schemas for platform-owned function parameters and results.</summary>
public static class PlatformSchemas
{
    /// <summary>Stable operation key returned by a dispatch projection.</summary>
    public const string OperationKey = "bifrost.operation-key.v1";

    /// <summary>A UTC instant.</summary>
    public const string Instant = "bifrost.instant.v1";

    /// <summary>A non-negative duration.</summary>
    public const string Duration = "bifrost.duration.v1";

    /// <summary>A Boolean decision.</summary>
    public const string Boolean = "bifrost.boolean.v1";

    /// <summary>A portable tenant identifier.</summary>
    public const string Tenant = "bifrost.tenant.v1";

    /// <summary>A portable fairness key.</summary>
    public const string FairnessKey = "bifrost.fairness-key.v1";

    /// <summary>Details accompanying a failed dispatch.</summary>
    public const string Failure = "bifrost.failure.v1";

    /// <summary>Details accompanying a cancelled dispatch.</summary>
    public const string Cancellation = "bifrost.cancellation.v1";

    /// <summary>Details accompanying a superseded dispatch.</summary>
    public const string Supersession = "bifrost.supersession.v1";

    /// <summary>Details accompanying a dispatch requiring review.</summary>
    public const string ReviewRequired = "bifrost.review-required.v1";

    /// <summary>Details accompanying compensation for one visit.</summary>
    public const string Compensation = "bifrost.compensation.v1";

    /// <summary>The ordered terminal arm states supplied to an all-terminal join.</summary>
    public const string JoinArms = "bifrost.join-arms.v1";

    /// <summary>Context of one scheduled occurrence.</summary>
    public const string Occurrence = "bifrost.occurrence.v1";
}
