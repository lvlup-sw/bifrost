using System.Text;
using System.Text.Unicode;

using Bifrost.Execution;

namespace Bifrost.Durable.Allocation;

/// <summary>An immutable dispatch request.</summary>
public sealed record AllocationRequest
{
    private string? payload;
    private ReadOnlyMemory<byte> payloadUtf8;

    /// <summary>Initializes an immutable dispatch request with a serialized UTF-16 payload.</summary>
    /// <param name="Tenant">Authorized tenant.</param>
    /// <param name="Scope">Scope of the dispatch generation.</param>
    /// <param name="Generation">Generation of the dispatch visit.</param>
    /// <param name="InvocationId">Stable identifier of the visit.</param>
    /// <param name="Pool">Execution pool.</param>
    /// <param name="OperationKey">Stable key of the requested operation.</param>
    /// <param name="Payload">Serialized request body.</param>
    /// <param name="Deadline">Original admission deadline.</param>
    public AllocationRequest(
        string Tenant,
        string Scope,
        long Generation,
        Guid InvocationId,
        string Pool,
        string OperationKey,
        string Payload,
        DateTimeOffset Deadline)
    {
        this.Tenant = Tenant;
        this.Scope = Scope;
        this.Generation = Generation;
        this.InvocationId = InvocationId;
        this.Pool = Pool;
        this.OperationKey = OperationKey;
        this.payload = Payload;
        this.Deadline = Deadline;
    }

    internal AllocationRequest(
        string tenant,
        string scope,
        long generation,
        Guid invocationId,
        string pool,
        string operationKey,
        ReadOnlyMemory<byte> payloadUtf8,
        DateTimeOffset deadline)
    {
        this.Tenant = tenant;
        this.Scope = scope;
        this.Generation = generation;
        this.InvocationId = invocationId;
        this.Pool = pool;
        this.OperationKey = operationKey;
        if (payloadUtf8.IsEmpty)
        {
            this.payload = string.Empty;
            this.payloadUtf8 = default;
        }
        else if (Utf8.IsValid(payloadUtf8.Span))
        {
            this.payloadUtf8 = payloadUtf8;
        }
        else
        {
            this.payload = Encoding.UTF8.GetString(payloadUtf8.Span);
            this.payloadUtf8 = default;
        }

        this.Deadline = deadline;
    }

    /// <summary>Authorized tenant.</summary>
    public string Tenant { get; init; }

    /// <summary>Scope of the dispatch generation.</summary>
    public string Scope { get; init; }

    /// <summary>Generation of the dispatch visit.</summary>
    public long Generation { get; init; }

    /// <summary>Stable identifier of the visit.</summary>
    public Guid InvocationId { get; init; }

    /// <summary>Execution pool.</summary>
    public string Pool { get; init; }

    /// <summary>Stable key of the requested operation.</summary>
    public string OperationKey { get; init; }

    /// <summary>Serialized request body.</summary>
    public string Payload
    {
        get => this.payload ??= this.payloadUtf8.IsEmpty
            ? this.payload!
            : Encoding.UTF8.GetString(this.payloadUtf8.Span);
        init
        {
            this.payload = value;
            this.payloadUtf8 = default;
        }
    }

    /// <summary>Original admission deadline.</summary>
    public DateTimeOffset Deadline { get; init; }

    internal ReadOnlyMemory<byte> PayloadUtf8 => this.payloadUtf8;

    /// <summary>The earliest trusted database time for the first execution grant, independent of admission.</summary>
    public DateTimeOffset? FirstGrantAfter { get; init; }

    // A persisted external deadline must fit the native DateTimeOffset and PostgreSQL timestamp carriers.
    internal DateTimeOffset LatestExternalAdmission { get; init; } = DateTimeOffset.MaxValue;

    /// <summary>The recorded route class for virtual-time pending selection.</summary>
    public PoolWorkClass WorkClass { get; init; } = PoolWorkClass.Default;

    /// <summary>Indicates that an existing workflow has already advanced to this reservation.</summary>
    [System.Text.Json.Serialization.JsonIgnore(Condition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingDefault)]
    public bool IsContinuation { get; init; }

    /// <summary>The trusted, immutable fairness key projected from the compiled job input.</summary>
    public string? FairnessKey { get; init; }

    /// <summary>Deconstructs the request into its positional components.</summary>
    public void Deconstruct(
        out string Tenant,
        out string Scope,
        out long Generation,
        out Guid InvocationId,
        out string Pool,
        out string OperationKey,
        out string Payload,
        out DateTimeOffset Deadline)
    {
        Tenant = this.Tenant;
        Scope = this.Scope;
        Generation = this.Generation;
        InvocationId = this.InvocationId;
        Pool = this.Pool;
        OperationKey = this.OperationKey;
        Payload = this.Payload;
        Deadline = this.Deadline;
    }

    /// <inheritdoc />
    public bool Equals(AllocationRequest? other)
    {
        if (ReferenceEquals(this, other))
        {
            return true;
        }

        if (other is null ||
            this.Generation != other.Generation ||
            this.InvocationId != other.InvocationId ||
            this.Deadline != other.Deadline ||
            this.FirstGrantAfter != other.FirstGrantAfter ||
            this.LatestExternalAdmission != other.LatestExternalAdmission ||
            this.IsContinuation != other.IsContinuation || this.WorkClass != other.WorkClass ||
            !string.Equals(this.Tenant, other.Tenant, StringComparison.Ordinal) ||
            !string.Equals(this.Scope, other.Scope, StringComparison.Ordinal) ||
            !string.Equals(this.Pool, other.Pool, StringComparison.Ordinal) ||
            !string.Equals(this.OperationKey, other.OperationKey, StringComparison.Ordinal) ||
            !string.Equals(this.FairnessKey, other.FairnessKey, StringComparison.Ordinal))
        {
            return false;
        }

        if (!this.payloadUtf8.IsEmpty && !other.payloadUtf8.IsEmpty)
        {
            return this.payloadUtf8.Span.SequenceEqual(other.payloadUtf8.Span);
        }

        return string.Equals(this.Payload, other.Payload, StringComparison.Ordinal);
    }

    /// <inheritdoc />
    public override int GetHashCode() =>
        HashCode.Combine(
            this.Tenant,
            this.Scope,
            this.Generation,
            this.InvocationId,
            this.Pool,
            this.OperationKey,
            this.Payload,
            this.Deadline);
}

/// <summary>Concurrent admission limits for a pool.</summary>
public readonly record struct AllocationLimits
{
    /// <summary>Gets the total active allocations in the pool.</summary>
    public required int Pool { get; init; }

    /// <summary>Gets the active allocations per tenant in the pool.</summary>
    public required int PerTenant { get; init; }

    /// <summary>Dispatch eligible reservations in database insertion order across the physical pool.</summary>
    public bool FirstInFirstOut { get; init; }

    internal bool RotatesFairnessKeys => FairnessKey is not null && !FirstInFirstOut && VirtualPriority?.PoolWide != true;

    /// <summary>Maximum consecutive continuation grants before an equal-priority start in the same tenant and key.
    /// Zero disables the preference. Positive values require exact capacity scheduling.</summary>
    [System.Text.Json.Serialization.JsonIgnore(Condition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingDefault)]
    public int ContinuationBurst { get; init; }

    /// <summary>Optional versioned tenant and key guarantees. Requires exact rotation and workflow reservations.</summary>
    public TenantCapacityPolicy? Capacity { get; init; }

    internal string OrderingIdentity
    {
        get
        {
            if (Capacity is not null)
            {
                return CapacityDeployment.Identity(this);
            }

            return FirstInFirstOut ? "fifo:1" : VirtualPriority?.Identity ?? string.Empty;
        }
    }

    /// <summary>Opt-in virtual time at reservation. Omit to retain the deployed absolute integer priorities.</summary>
    public DurableVirtualPriority? VirtualPriority { get; init; }

    /// <summary>Gets the receipt and payload replay period after admission. Omit to retain them indefinitely.</summary>
    public TimeSpan? ReceiptRetention { get; init; }

    /// <summary>Optional upper bound on a new request's remaining admission window. Established receipts replay first.</summary>
    public TimeSpan? MaximumAdmissionWindow { get; init; }

    /// <summary>The pending and active limits for one projected key within its tenant.</summary>
    public DurableFairnessLimits? FairnessKey { get; init; }

    /// <summary>The deployment-wide topology for a compiled relaxed priority pool.</summary>
    public DurableRelaxedPriority? RelaxedPriority { get; init; }
}

/// <summary>Offsets applied to the PostgreSQL reservation clock. Pool-wide order requires the matching compiled policy.</summary>
public sealed record DurableVirtualPriority(TimeSpan InteractiveBoost, TimeSpan BatchPenalty, bool PoolWide = false)
{
    internal long Offset(PoolWorkClass workClass) => DispatchRank.Create(0, 0, workClass, InteractiveBoost, BatchPenalty).VirtualTime;

    internal string Identity => FormattableString.Invariant($"v1:{InteractiveBoost.Ticks}:{BatchPenalty.Ticks}:{(PoolWide ? 1 : 0)}");
}

/// <summary>Stable sizing inputs shared by all PostgreSQL dispatchers of one physical pool.</summary>
public sealed record DurableRelaxedPriority(int SelectorCount, int? StripeCount = null)
{
    internal RelaxedDispatchTopology Bind() => new(this.SelectorCount, this.StripeCount);
}

/// <summary>Bounds pending reservations and active work for one key within a tenant.</summary>
public sealed record DurableFairnessLimits
{
    /// <summary>Gets the maximum pending reservations for one key.</summary>
    public required int Pending { get; init; }

    /// <summary>Gets the maximum active work for one key.</summary>
    public required int Concurrency { get; init; }
}

/// <summary>How the request to record an intent was resolved.</summary>
public enum IntentStatus
{
    /// <summary>The generation has yet to be registered.</summary>
    UnknownGeneration,

    /// <summary>A newer generation owns the scope.</summary>
    Superseded,

    /// <summary>The visit or operation already points to different immutable input or identity.</summary>
    Conflict,

    /// <summary>The matching visit already has an intent.</summary>
    Duplicate,

    /// <summary>The transaction recorded the intent.</summary>
    Recorded,

    /// <summary>The pending capacity budget refused the workflow intent.</summary>
    PendingOverloaded,
}

/// <summary>How the admission attempt was resolved.</summary>
public enum AdmissionStatus
{
    /// <summary>No intent exists for the visit.</summary>
    UnknownInvocation,

    /// <summary>The caller must wait for available capacity.</summary>
    Full,

    /// <summary>The deadline passed without an allocation.</summary>
    Expired,

    /// <summary>A newer generation owns the scope.</summary>
    Superseded,

    /// <summary>The existing visit or operation differs from the request.</summary>
    Conflict,

    /// <summary>The matching visit already has a receipt.</summary>
    Duplicate,

    /// <summary>The transaction allocated work and recorded its receipt.</summary>
    Accepted,

    /// <summary>The original receipt was pruned. Its operation identity still prevents another allocation.</summary>
    Pruned,

    /// <summary>The workflow's pending admission budget refused this intent.</summary>
    PendingOverloaded,

    /// <summary>The requested external lifetime cannot be represented at the database admission time.</summary>
    InvalidPolicy,

    /// <summary>The request extends past the pool's configured replay guarantee.</summary>
    ReplayWindowTooLong,
}

/// <summary>An immutable, retained reference to an allocation.</summary>
/// <param name="InvocationId">Visit that owns the allocation.</param>
/// <param name="WorkId">Stable allocated work identifier.</param>
/// <param name="AdmittedAt">Database time of the admission decision.</param>
public sealed record AllocationReceipt(Guid InvocationId, Guid WorkId, DateTimeOffset AdmittedAt);

internal sealed record AllocationStatusSnapshot(
    AllocationReceipt Receipt, long Revision, AllocationOutcomeKind? Outcome, bool HasLiveLease, long Attempts, bool? SupervisorWaiting, bool? RetryDue);

/// <summary>The result and optional receipt for an admission attempt.</summary>
/// <param name="Status">How the attempt was resolved.</param>
/// <param name="Receipt">The allocated or retained receipt.</param>
public readonly record struct AdmissionResult(AdmissionStatus Status, AllocationReceipt? Receipt = null);

/// <summary>The current allocation and outcome observed under the scope generation lock.</summary>
/// <param name="ActiveGeneration">Generation that currently owns the scope.</param>
/// <param name="VisitGeneration">Generation that created this visit.</param>
/// <param name="WorkId">Work identifier if the visit passed admission.</param>
/// <param name="CurrentOutcome">Current outcome revision if recorded.</param>
public sealed record AllocationVisitSnapshot(
    long ActiveGeneration, long VisitGeneration, Guid? WorkId, AllocationOutcomeReceipt? CurrentOutcome);

/// <summary>The worker's authority until expiry or completion.</summary>
/// <param name="WorkId">The work identifier.</param>
/// <param name="LeaseId">Fence token for this worker attempt.</param>
/// <param name="ExpiresAt">Database expiry for the attempt.</param>
/// <param name="Payload">Immutable serialized request body.</param>
public sealed record AllocationLease(Guid WorkId, Guid LeaseId, DateTimeOffset ExpiresAt, string Payload);

/// <summary>The effective disposition of an allocation.</summary>
public enum AllocationOutcomeKind : short
{
    /// <summary>No disposition. The default value; never stored.</summary>
    None = 0,

    /// <summary>The worker committed a result.</summary>
    Succeeded = 1,

    /// <summary>Execution failed.</summary>
    Failed,

    /// <summary>An authorized actor cancelled the allocation.</summary>
    Cancelled,

    /// <summary>The work needs an operator decision.</summary>
    ReviewRequired,

    /// <summary>A newer generation replaced the unfinished allocation.</summary>
    Superseded,
}

/// <summary>Data required to settle an allocation.</summary>
/// <param name="Kind">The effective disposition.</param>
/// <param name="ResultReference">Immutable result reference for success.</param>
/// <param name="Reason">Reason for a failure, cancellation or review.</param>
public sealed record AllocationOutcome(AllocationOutcomeKind Kind, string? ResultReference = null, string? Reason = null);

/// <summary>A revision checked, retryable operator decision.</summary>
/// <param name="DecisionId">Stable caller-supplied ID.</param>
/// <param name="ExpectedRevision">Revision the operator reviewed.</param>
/// <param name="Actor">Authorized decision maker.</param>
/// <param name="Reason">Reason for the operator decision.</param>
/// <param name="Outcome">Disposition to record.</param>
public sealed record AllocationDecision(
    Guid DecisionId, long ExpectedRevision, string Actor, string Reason, AllocationOutcome Outcome);

/// <summary>A stored outcome and its position in the work history.</summary>
/// <param name="Revision">Committed revision.</param>
/// <param name="Outcome">Committed outcome.</param>
/// <param name="RecordedAt">Database time of the decision.</param>
public sealed record AllocationOutcomeReceipt(long Revision, AllocationOutcome Outcome, DateTimeOffset RecordedAt);

/// <summary>How the outcome attempt was resolved.</summary>
public enum OutcomeStatus
{
    /// <summary>The work is absent in this tenant.</summary>
    UnknownWork,

    /// <summary>The lease or expected revision no longer authorizes a change.</summary>
    Stale,

    /// <summary>The request reuses a decision or lease for a different outcome.</summary>
    Conflict,

    /// <summary>The outcome was already committed with the same authority and facts.</summary>
    Duplicate,

    /// <summary>The transaction recorded the outcome.</summary>
    Applied,
}

/// <summary>The result and optional revision receipt for an outcome attempt.</summary>
/// <param name="Status">How the attempt was resolved.</param>
/// <param name="Receipt">The newly recorded or previously retained outcome.</param>
public readonly record struct OutcomeResult(OutcomeStatus Status, AllocationOutcomeReceipt? Receipt = null);

/// <summary>An allocation retired when its generation was superseded.</summary>
/// <param name="InvocationId">Visit that owned the work.</param>
/// <param name="WorkId">Allocated work identifier.</param>
/// <param name="Revision">Outcome revision to publish when the transaction commits.</param>
public sealed record SupersededAllocation(Guid InvocationId, Guid WorkId, long Revision);

/// <summary>The generation decision and any allocations retired by the staged write.</summary>
/// <param name="Active">Whether the requested generation is active.</param>
/// <param name="Superseded">The retired allocations and revisions.</param>
public sealed record GenerationAdvanceResult(bool Active, IReadOnlyList<SupersededAllocation> Superseded);
