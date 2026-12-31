// =============================================================================
// <copyright file="WorkflowKernel.Lanes.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Buffers;
using Bifrost.Conventions;
using Bifrost.Durable.Allocation;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow.Kernel;

/// <summary>
/// The pool that takes the successor of a cross-pool step: its name, its limits, and whether the host holds a
/// reserved place there. Only with a reserved place can the store grant the lease of the successor in the same commit.
/// </summary>
/// <remarks>
/// A target with a <see cref="Carrier"/> is a pool that needs a carrier (DR-8): supervised, isolated, quota, fairness,
/// FIFO, share, batch or external work, or a step with retry. Its successor gets the allocator intent row of
/// <see cref="Carrier"/> in the commit of the step, never a queue row or a kernel lease, and the allocator grants the
/// carrier lease after the commit. The same holds when the target is the source pool.
/// </remarks>
internal readonly record struct CrossPoolTarget(
    string Pool,
    WorkflowPendingLimits PendingLimits,
    AllocationLimits AllocationLimits,
    bool Reserved,
    CarrierIntent? Carrier = null);

/// <summary>
/// The allocator intent of a successor whose pool needs a carrier: the request that the allocator would record, bound
/// to the dispatch policy and the pending limits of its pool. The kernel writes it in the commit of the step (DR-8).
/// </summary>
/// <remarks>
/// <para>
/// The fields follow the pending reservation of the allocator: the first stripe of a FIFO, pool-wide virtual or
/// striped pool, the virtual-time offset of the work class, the capacity mark of a quota pool, and the fairness key.
/// The descriptor also carries what the allocator checks at its reservation: the pool configuration and the pending
/// ceilings of the pool, the tenant and the fairness key for the work class. The function refuses an item that fails
/// them and writes nothing (16 PoolMismatch, 17 PendingOverloaded).
/// </para>
/// <para>
/// No instant of the host is sent (U-16, DR-4). The admission window and the delay of the first grant are durations,
/// and the function adds them to its own clock sample, so the stored deadline is always after that sample. The absolute
/// <see cref="AllocationRequest.Deadline"/> and <see cref="AllocationRequest.FirstGrantAfter"/> of <see cref="Request"/>
/// are not stored. Construction is through <see cref="For"/> only.
/// </para>
/// </remarks>
internal sealed class CarrierIntent
{
    private CarrierIntent(AllocationRequest request, WorkflowPendingLimits pending, AllocationLimits limits, string json)
    {
        this.Request = request;
        this.Pending = pending;
        this.Limits = limits;
        this.Json = json;
    }

    /// <summary>Gets the request that the intent row records.</summary>
    internal AllocationRequest Request { get; }

    /// <summary>Gets the pending limits of the target pool that the descriptor was bound to.</summary>
    internal WorkflowPendingLimits Pending { get; }

    /// <summary>Gets the dispatch policy of the target pool that the descriptor was bound to.</summary>
    internal AllocationLimits Limits { get; }

    /// <summary>Gets the descriptor that <c>hand_off_cross_pool_v1</c> reads as one element of <c>p_carrier</c>.</summary>
    internal string Json { get; }

    /// <summary>
    /// Binds <paramref name="request"/> to the pending limits <paramref name="pending"/> and the dispatch policy
    /// <paramref name="limits"/> of its pool. It refuses a request and a pool that disagree on fairness keying, as the
    /// allocator does, an admission window that is not positive and a first-grant delay that is negative.
    /// </summary>
    /// <param name="request">The allocation request of the successor.</param>
    /// <param name="pending">The pending limits of the target pool.</param>
    /// <param name="limits">The limits and dispatch policy of the target pool.</param>
    /// <param name="admissionWindow">The time from the clock sample of the commit to the admission deadline.</param>
    /// <param name="firstGrantDelay">The time from the clock sample of the commit to the first grant, or null for none.</param>
    /// <param name="priority">The priority within a turn when the pool has no virtual rank.</param>
    /// <returns>The intent.</returns>
    internal static CarrierIntent For(
        AllocationRequest request,
        WorkflowPendingLimits pending,
        AllocationLimits limits,
        TimeSpan admissionWindow,
        TimeSpan? firstGrantDelay = null,
        int priority = 0)
    {
        ArgumentNullException.ThrowIfNull(request);
        if ((request.FairnessKey is null) != (limits.FairnessKey is null))
        {
            throw new ArgumentException("The request and its pool must agree on fairness keying.", nameof(request));
        }

        long windowMicroseconds = admissionWindow.Ticks / TimeSpan.TicksPerMicrosecond;
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(windowMicroseconds, nameof(admissionWindow));
        if (firstGrantDelay is { } delay)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(delay, TimeSpan.Zero, nameof(firstGrantDelay));
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(pending.Pool, nameof(pending));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(pending.PerTenant, nameof(pending));

        Span<byte> fingerprint = stackalloc byte[32];
        PostgresAllocator.WriteFingerprint(request, fingerprint);
        var topology = limits.RelaxedPriority?.Bind();
        int stripeCount = topology?.StripeCount ?? 0;
        int firstStripe = ResolveFirstStripe(limits, stripeCount);

        using var writerScope = PooledJsonWriterScope.RentValidatedRelaxed();
        var writer = writerScope.Writer;
        writer.WriteStartObject();
        writer.WriteString("s", request.Scope);
        writer.WriteString("o", request.OperationKey);
        writer.WriteString("f", Convert.ToHexStringLower(fingerprint));
        writer.WriteString("p", request.Payload ?? string.Empty);
        writer.WriteNumber("d", windowMicroseconds);
        writer.WriteNumber("r", priority);
        writer.WriteString("k", request.FairnessKey ?? string.Empty);
        writer.WriteNumber("t", firstStripe);
        if (limits.VirtualPriority is { } rank)
        {
            writer.WriteNumber("v", rank.Offset(request.WorkClass));
        }

        writer.WriteBoolean("c", limits.Capacity is not null);
        if (request.FairnessKey is { } fairnessKey)
        {
            writer.WriteString("q", fairnessKey);
        }

        if (firstGrantDelay is { } grantDelay)
        {
            writer.WriteNumber("a", grantDelay.Ticks / TimeSpan.TicksPerMicrosecond);
        }

        writer.WriteBoolean("n", request.IsContinuation && limits.ContinuationBurst > 0);
        writer.WriteNumber("cp", pending.PoolCeiling(request.WorkClass));
        writer.WriteNumber("ct", pending.TenantCeiling(request.WorkClass));
        writer.WriteNumber("fp", limits.FairnessKey?.Pending ?? 0);
        writer.WriteNumber("fc", limits.FairnessKey?.Concurrency ?? 0);
        writer.WriteString("vp", limits.OrderingIdentity);
        writer.WriteNumber("rv", topology is null ? 0 : Bifrost.Execution.RelaxedDispatchTopology.AlgorithmVersion);
        writer.WriteNumber("rs", topology?.SizingInput ?? 0);
        writer.WriteBoolean("re", topology?.ExplicitSizing ?? false);
        writer.WriteNumber("rn", stripeCount);
        writer.WriteNumber("wc", pending.Pool);
        writer.WriteNumber("tc", pending.PerTenant);
        writer.WriteNumber("lp", limits.Pool);
        writer.WriteNumber("lt", limits.PerTenant);
        writer.WriteEndObject();
        writer.Flush();

        return new CarrierIntent(request, pending, limits, System.Text.Encoding.UTF8.GetString(writerScope.WrittenSpan));
    }

    private static int ResolveFirstStripe(AllocationLimits limits, int stripeCount)
    {
        if (limits.FirstInFirstOut)
        {
            return -10002;
        }

        if (limits.VirtualPriority?.PoolWide == true)
        {
            return -10001;
        }

        return stripeCount > 1 ? -stripeCount : 0;
    }

    /// <summary>
    /// The first characters of the payload of an intent that carries a step of a kernel run. A document run never stores
    /// this form, so a pool kernel takes only these intents and the document path leaves them alone.
    /// </summary>
    internal const string KernelPayloadPrefix = "{\"bifrost.kernel.run\":";

    /// <summary>
    /// Writes the payload of an intent that carries a step of the kernel run <paramref name="run"/>. It names the run
    /// key only. The step itself is rebuilt from the run row when the pool kernel takes the grant, so the intent holds no
    /// copy of the state.
    /// </summary>
    /// <param name="run">The run whose step the intent carries.</param>
    /// <returns>The payload.</returns>
    internal static string KernelPayload(WorkflowKernel.Run run) => KernelPayload(run, PinnedSelection.None);

    /// <summary>
    /// Writes the payload of an intent that carries a step of the kernel run <paramref name="run"/>, with the choices that
    /// the step pinned at its admission (task 4.1 step (v-b)). The run key comes first, so the payload still starts with
    /// <see cref="KernelPayloadPrefix"/>. The choices follow in their own member, and only when there is one, so an intent
    /// with no pinned choice has the same payload as before.
    /// </summary>
    /// <param name="run">The run whose step the intent carries.</param>
    /// <param name="selection">The choices that the step pinned at its admission.</param>
    /// <returns>The payload.</returns>
    internal static string KernelPayload(WorkflowKernel.Run run, PinnedSelection selection)
    {
        ArgumentNullException.ThrowIfNull(selection);
        using var writerScope = PooledJsonWriterScope.RentDefaultEscaping();
        var writer = writerScope.Writer;
        writer.WriteStartObject();
        writer.WriteStartObject("bifrost.kernel.run");
        writer.WriteString("w", run.WorkflowName);
        writer.WriteNumber("v", run.WorkflowVersion);
        writer.WriteString("s", run.Scope);
        writer.WriteEndObject();
        if (!selection.IsEmpty)
        {
            writer.WritePropertyName(PinnedSelection.PropertyName);
            selection.Write(writer);
        }

        writer.WriteEndObject();
        writer.Flush();

        return System.Text.Encoding.UTF8.GetString(writerScope.WrittenSpan);
    }

    /// <summary>
    /// Reads the choices that a carried step pinned at its admission from the payload of its intent. It is false for a
    /// payload that is not a kernel payload. A kernel payload with no pinned choice gives <see cref="PinnedSelection.None"/>.
    /// </summary>
    /// <param name="payload">The payload of the intent row.</param>
    /// <param name="selection">The pinned choices.</param>
    /// <returns>True when the intent carries a step of a kernel run and its choices are well formed.</returns>
    internal static bool TryReadKernelSelection(string? payload, out PinnedSelection selection)
    {
        selection = PinnedSelection.None;
        if (!TryParseKernelRoot(payload, out var root, out _, out _, out _))
        {
            return false;
        }

        if (!root.TryGetProperty(PinnedSelection.PropertyName, out var pinned))
        {
            return true;
        }

        if (PinnedSelection.TryRead(pinned) is not { } read)
        {
            return false;
        }

        selection = read;
        return true;
    }

    /// <summary>
    /// Reads the run key from the payload of an intent. It is false for a payload that is not in the form of
    /// <see cref="KernelPayload"/>, such as the request of a document run.
    /// </summary>
    /// <param name="payload">The payload of the intent row.</param>
    /// <param name="workflowName">The workflow name of the run.</param>
    /// <param name="workflowVersion">The workflow version of the run.</param>
    /// <param name="scope">The scope of the run.</param>
    /// <returns>True when the intent carries a step of a kernel run.</returns>
    internal static bool TryReadKernelPayload(string? payload, out string workflowName, out int workflowVersion, out string scope) =>
        TryParseKernelRoot(payload, out _, out workflowName, out workflowVersion, out scope);

    private static bool TryParseKernelRoot(
        string? payload,
        out System.Text.Json.JsonElement root,
        out string workflowName,
        out int workflowVersion,
        out string scope)
    {
        root = default;
        workflowName = string.Empty;
        workflowVersion = 0;
        scope = string.Empty;
        if (payload is null
            || !payload.StartsWith(KernelPayloadPrefix, StringComparison.Ordinal)
            || !Bifrost.Buffers.DetachedJson.TryParseElement(payload, out root))
        {
            return false;
        }

        if (!root.TryGetProperty("bifrost.kernel.run", out var key)
            || key.ValueKind != System.Text.Json.JsonValueKind.Object
            || !key.TryGetProperty("w", out var name) || name.ValueKind != System.Text.Json.JsonValueKind.String
            || !key.TryGetProperty("v", out var version) || version.ValueKind != System.Text.Json.JsonValueKind.Number || !version.TryGetInt32(out workflowVersion)
            || !key.TryGetProperty("s", out var runScope) || runScope.ValueKind != System.Text.Json.JsonValueKind.String)
        {
            workflowVersion = 0;
            return false;
        }

        workflowName = name.GetString() ?? string.Empty;
        scope = runScope.GetString() ?? string.Empty;
        return workflowName.Length > 0 && scope.Length > 0;
    }
}

/// <summary>
/// The choices that the visit of a step pins at its admission, kept with a carried step of a kernel run (task 4.1 step
/// (v-b), DR-8). The document path keeps them on the visit document. A kernel run has no visit, so the kernel payload of
/// the carrier intent holds them, and each later reader takes them from the intent and never selects again: the selected
/// dependency resource, the resource of each named operation, the external-work choice, the submission policy, the
/// fairness key and the inherited effect id.
/// </summary>
/// <remarks>
/// <see cref="Bifrost.Durable.Workflow.DurableDispatchRoutes.PinKernelSelection"/> selects them as
/// <see cref="Bifrost.Durable.Workflow.DurableDispatchRoutes.CreateVisit"/> does for a new visit. The allocation request
/// of the step takes <see cref="LatestExternalAdmission"/> and <see cref="FirstGrantAfter"/> from them, as
/// <see cref="Bifrost.Durable.Workflow.DurableDispatchRoutes.Request"/> does from a visit.
/// </remarks>
internal sealed record PinnedSelection
{
    /// <summary>The name of the payload member that holds the choices.</summary>
    internal const string PropertyName = "bifrost.kernel.pin";

    /// <summary>Gets the selection with no pinned choice.</summary>
    internal static PinnedSelection None { get; } = new();

    /// <summary>Gets the dependency resource that the trusted resource selector chose, or null for none.</summary>
    internal string? DependencyKey { get; init; }

    /// <summary>Gets the resource that each named operation chose, in ordinal order of the operation name.</summary>
    internal IReadOnlyList<KeyValuePair<string, string>> Operations { get; init; } = [];

    /// <summary>Gets the trusted external-work policy that the step chose, or null for none.</summary>
    internal Bifrost.Core.DispatchExternalWorkOptions? ExternalWork { get; init; }

    /// <summary>Gets the immutable submission policy of the step, or null for none.</summary>
    internal StandaloneSubmissionPolicy? Submission { get; init; }

    /// <summary>Gets the fairness key that the route projected from the original input, or null for none.</summary>
    internal string? FairnessKey { get; init; }

    /// <summary>Gets the worker effect identity that the step inherits, or null for none.</summary>
    internal Guid? InheritedEffectId { get; init; }

    /// <summary>Gets a value indicating whether no choice is pinned.</summary>
    internal bool IsEmpty =>
        this.DependencyKey is null && this.Operations.Count == 0 && this.ExternalWork is null && this.Submission is null &&
        this.FairnessKey is null && this.InheritedEffectId is null;

    /// <summary>
    /// Gets the latest instant at which the allocator may still admit the step: the largest instant from which the
    /// external lifetime does not overflow, as the document path computes it from a visit.
    /// </summary>
    internal DateTimeOffset LatestExternalAdmission => this.ExternalWork is { } external
        ? new DateTimeOffset(Math.Max(0, DateTimeOffset.MaxValue.UtcTicks - external.Lifetime.Ticks), TimeSpan.Zero)
        : DateTimeOffset.MaxValue;

    /// <summary>Gets the first instant at which the allocator may grant the step, rounded up to a microsecond, or null.</summary>
    internal DateTimeOffset? FirstGrantAfter => this.Submission?.NotBefore is { } due
        ? Bifrost.Durable.Workflow.DurableDispatchRoutes.CeilingMicrosecond(due)
        : null;

    /// <summary>Compares two selections by their canonical JSON, so two equal lists of operations compare equal.</summary>
    /// <param name="other">The other selection.</param>
    /// <returns>True when both pin the same choices.</returns>
    public bool Equals(PinnedSelection? other) =>
        other is not null && string.Equals(this.Describe(), other.Describe(), StringComparison.Ordinal);

    /// <summary>Gets the hash code of the canonical JSON.</summary>
    /// <returns>The hash code.</returns>
    public override int GetHashCode() => this.Describe().GetHashCode(StringComparison.Ordinal);

    /// <summary>Gets the canonical JSON of the choices, the form that the payload stores.</summary>
    /// <returns>The JSON text.</returns>
    internal string Describe()
    {
        using var writerScope = PooledJsonWriterScope.RentDefaultEscaping();
        var writer = writerScope.Writer;
        this.Write(writer);
        writer.Flush();

        return System.Text.Encoding.UTF8.GetString(writerScope.WrittenSpan);
    }

    /// <summary>Writes the choices as one JSON object, with a member only for each choice that is pinned.</summary>
    /// <param name="writer">The writer.</param>
    internal void Write(System.Text.Json.Utf8JsonWriter writer)
    {
        writer.WriteStartObject();
        if (this.DependencyKey is { } dependency)
        {
            writer.WriteString("dk", dependency);
        }

        if (this.Operations.Count > 0)
        {
            writer.WriteStartObject("op");
            foreach (var (name, resource) in this.Operations)
            {
                writer.WriteString(name, resource);
            }

            writer.WriteEndObject();
        }

        if (this.ExternalWork is { } external)
        {
            writer.WriteNumber("xt", external.Lifetime.Ticks);
            writer.WriteBoolean("xr", external.RetainDependencyPermit);
        }

        if (this.Submission is { } submission)
        {
            writer.WriteStartObject("sb");
            if (submission.Deadline is { } cutoff)
            {
                writer.WriteNumber("d", cutoff.UtcTicks);
            }

            if (submission.NotBefore is { } notBefore)
            {
                writer.WriteNumber("n", notBefore.UtcTicks);
            }

            writer.WriteNumber("c", (int)submission.WorkClass);
            if (submission.MaximumFailures is { } failures)
            {
                writer.WriteNumber("m", failures);
            }

            writer.WriteBoolean("x", submission.ReplayExpiredClaims);
            writer.WriteEndObject();
        }

        if (this.FairnessKey is { } key)
        {
            writer.WriteString("fk", key);
        }

        if (this.InheritedEffectId is { } effect)
        {
            writer.WriteString("ie", effect);
        }

        writer.WriteEndObject();
    }

    /// <summary>Reads the choices that <see cref="Write"/> wrote, or null when the element is not in that form.</summary>
    /// <param name="element">The element.</param>
    /// <returns>The choices, or null.</returns>
    internal static PinnedSelection? TryRead(System.Text.Json.JsonElement element)
    {
        if (element.ValueKind != System.Text.Json.JsonValueKind.Object)
        {
            return null;
        }

        try
        {
            return new PinnedSelection
            {
                DependencyKey = element.TryGetProperty("dk", out var dk) ? dk.GetString() : null,
                Operations = ReadPinnedOperations(element),
                ExternalWork = element.TryGetProperty("xt", out var xt)
                    ? new Bifrost.Core.DispatchExternalWorkOptions(TimeSpan.FromTicks(xt.GetInt64()), element.GetProperty("xr").GetBoolean())
                    : null,
                Submission = ReadPinnedSubmission(element),
                FairnessKey = element.TryGetProperty("fk", out var fk) ? fk.GetString() : null,
                InheritedEffectId = element.TryGetProperty("ie", out var ie) ? ie.GetGuid() : null,
            };
        }
        catch (Exception error) when (error is InvalidOperationException or FormatException or KeyNotFoundException or ArgumentException)
        {
            return null;
        }
    }

    private static List<KeyValuePair<string, string>> ReadPinnedOperations(System.Text.Json.JsonElement element) =>
        element.TryGetProperty("op", out var named)
            ? CanonicalJson.ReadStringProperties(named, "Pinned operation resource must be a string.")
            : [];

    private static StandaloneSubmissionPolicy? ReadPinnedSubmission(System.Text.Json.JsonElement element)
    {
        if (!element.TryGetProperty("sb", out var sb))
        {
            return null;
        }

        return new StandaloneSubmissionPolicy(
            sb.TryGetProperty("d", out var d) ? new DateTimeOffset(d.GetInt64(), TimeSpan.Zero) : null,
            sb.TryGetProperty("n", out var n) ? new DateTimeOffset(n.GetInt64(), TimeSpan.Zero) : null,
            (Bifrost.Durable.Workflow.WorkflowWorkClass)sb.GetProperty("c").GetInt32(),
            sb.TryGetProperty("m", out var m) ? m.GetInt32() : null,
            sb.GetProperty("x").GetBoolean());
    }
}

internal interface IKernelWorkerPool
{
    int AvailableDirectSlots { get; }

    bool HasOverflowPendingWork { get; }

    long CompletedCount { get; }

    Task WaitForDirectSlotReleaseAsync(TimeSpan timeout, CancellationToken cancellationToken);

    int TryReserveDirectSlots(int requestedCount, [System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out object? runToken);

    void ReleaseReservedDirectSlots(object runToken, int count);

    bool TryAcquireAlreadyLeasedDirectSlot([System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out object? runToken);

    void RecordDirectCompletionTransferringSlot(object runToken);

    void RecordInlineDispatcherCompletion(object? directRunToken, bool fromDispatcherWorker);

    void RecordFusedCompletions(long count);

    bool TryDispatchReservedDirectGrant(object runToken, AllocatedWorkGrant grant);

    Task StartAndClaimOverflowAsync(
        IReadOnlyList<AllocationRequest> dispatches,
        WorkflowPendingLimits pendingLimits,
        CancellationToken cancellationToken);
}

internal sealed class DispatcherKernelWorkerPool(PostgresWorkDispatcher dispatcher) : IKernelWorkerPool
{
    public int AvailableDirectSlots => dispatcher.AvailableDirectSlots;

    public bool HasOverflowPendingWork => dispatcher.HasOverflowPendingWork;

    public long CompletedCount => dispatcher.CompletedCount;

    public Task WaitForDirectSlotReleaseAsync(TimeSpan timeout, CancellationToken cancellationToken) =>
        dispatcher.WaitForDirectSlotReleaseAsync(timeout, cancellationToken);

    public int TryReserveDirectSlots(int requestedCount, [System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out object? runToken) =>
        dispatcher.TryReserveDirectSlots(requestedCount, out runToken);

    public void ReleaseReservedDirectSlots(object runToken, int count) =>
        dispatcher.ReleaseReservedDirectSlots(runToken, count);

    public bool TryAcquireAlreadyLeasedDirectSlot([System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out object? runToken) =>
        dispatcher.TryAcquireAlreadyLeasedDirectSlot(out runToken);

    public void RecordDirectCompletionTransferringSlot(object runToken) =>
        dispatcher.RecordDirectCompletionTransferringSlot(runToken);

    public void RecordInlineDispatcherCompletion(object? directRunToken, bool fromDispatcherWorker) =>
        dispatcher.RecordInlineDispatcherCompletion(directRunToken, fromDispatcherWorker);

    public void RecordFusedCompletions(long count) =>
        dispatcher.RecordFusedCompletions(count);

    public bool TryDispatchReservedDirectGrant(object runToken, AllocatedWorkGrant grant) =>
        dispatcher.TryDispatchReservedDirectGrant(runToken, grant);

    public Task StartAndClaimOverflowAsync(
        IReadOnlyList<AllocationRequest> dispatches,
        WorkflowPendingLimits pendingLimits,
        CancellationToken cancellationToken) =>
        dispatcher.StartAndClaimAsync(dispatches, pendingLimits, cancellationToken);
}

/// <summary>
/// Batch transitions by run key. The host supplies the state codec and keeps its payloads and snapshots typed
/// across the commit. Only the serialized state, loop counts and dispatch data go to the store.
/// </summary>
internal abstract partial class WorkflowKernel<TPayload, TSnapshot> : WorkflowKernel
    where TPayload : class
    where TSnapshot : class
{
    protected abstract IKernelWorkerPool WorkerPool { get; }

    protected abstract WorkflowPendingLimits PendingLimits { get; }

    protected abstract AllocationLimits AllocationLimits { get; }

    protected abstract ValueTask<(NpgsqlConnection Connection, bool Rented)> OpenWorkflowBatchConnectionAsync();

    protected abstract ValueTask ReturnWorkflowBatchConnectionAsync(NpgsqlConnection connection, bool rented, bool faulted);

    /// <summary>
    /// Returns one lane connection after its commands have closed. Only a completed batch may retain
    /// the session. A failed return propagates to the caller without attempting another return.
    /// </summary>
    [MustScopeResource]
    [ResourcePrimitive]
    private struct BatchConnectionScope(
        WorkflowKernel<TPayload, TSnapshot> owner,
        (NpgsqlConnection Connection, bool Rented) opened) : IAsyncDisposable
    {
        private bool reusable;

        internal readonly NpgsqlConnection Connection => opened.Connection;

        internal void MarkReusable() => this.reusable = true;

        public readonly ValueTask DisposeAsync() =>
            owner.ReturnWorkflowBatchConnectionAsync(opened.Connection, opened.Rented, faulted: !this.reusable);
    }

    protected abstract void CacheResidentGrantPayload(Guid invocationId, TPayload payload);

    protected virtual void EvictResidentGrantPayload(Guid invocationId)
    {
    }

    protected abstract void RememberStart(string tenant, string workflowName, int workflowVersion, string scope, bool started);

    protected abstract void PulseAttachWaiters(string tenant, string workflowName, int workflowVersion, string scope);

    protected abstract ValueTask<TSnapshot?> QueryWorkflowStateAsync(
        string tenant, string workflowName, int workflowVersion, string scope, CancellationToken cancellationToken);

    /// <summary>
    /// Reads the run that a start found already stored for its scope. The default reads the run. A host whose starts
    /// carry an operation key overrides it to refuse a start whose key differs from the key of the stored run, so a
    /// changed request conflicts and is never answered with the run of another request (U-17).
    /// </summary>
    protected virtual ValueTask<TSnapshot?> QueryExistingStartAsync(
        string tenant, Run run, string? operationKey, CancellationToken cancellationToken) =>
        this.QueryWorkflowStateAsync(tenant, run.WorkflowName, run.WorkflowVersion, run.Scope, cancellationToken);

    protected abstract ValueTask<TSnapshot?> DrainBufferedSignalsAsync(
        string tenant, string workflowName, int workflowVersion, string scope, CancellationToken cancellationToken);

    protected virtual TPayload? TryHydrateQueuedStepPayload(RecoveredStep step) => null;

    /// <summary>
    /// Gives the resident payload of a run that the lane claimed from the queue: the payload of its step, or what the
    /// host needs to plan a run that rests at a position that is not a dispatch.
    /// </summary>
    protected virtual object? HydrateQueuedGrant(RecoveredStep step) => this.TryHydrateQueuedStepPayload(step);

    /// <summary>
    /// Project host state at flush time. The lanes bind JSON to SQL and return the host's typed payload with its grant.
    /// </summary>
    internal abstract class Transition
    {
        /// <summary>Gets or sets the parent to resume only after the lane confirms this settlement.</summary>
        internal InlineJoin? CommittedJoin { get; set; }

        internal abstract int ExpectedRunRevision { get; }

        internal abstract string? NextNode { get; }

        internal abstract bool HasDispatch { get; }

        internal abstract bool CanDirect { get; }

        internal abstract string? DeadlineUtc { get; }

        /// <summary>Gets the deadline that bounds admission only while keeping the workflow's execution deadline independent.</summary>
        internal DateTimeOffset? AdmissionDeadline { get; init; }

        internal abstract string Status { get; }

        internal abstract bool IsSettled { get; }

        internal abstract string StateJson { get; }

        internal abstract string LoopsJson { get; }

        internal abstract string VisitedJson { get; }

        internal abstract StagedDispatchEnvelope StagedDispatch { get; }

        internal virtual Guid? DeterministicRunId => null;

        internal virtual Guid? PreparedInvocationId => null;

        internal virtual string? RunOriginJson => null;

        internal virtual DateTimeOffset? WakeAtUtc => null;

        /// <summary>
        /// Gets the rows that must commit with this transition: the ledger entry of the job that it finishes, or the
        /// settlement of the child or the fork arm that it ends. Null when the transition has none.
        /// </summary>
        internal virtual IReadOnlyList<KernelSideRecord>? SideRecords => null;

        internal abstract TPayload CreatePayload(Run run, int revision, Guid invocationId, Guid effectId, string effectScope);

        internal abstract AllocationRequest BuildAllocation(string tenant, Run run, int revision, string effectScope);

        internal abstract TSnapshot Started(string tenant, Run run, Guid runId, DateTimeOffset startedAt);
    }

    private const int MaxGroupCommitBatchSize = 128;

    private TaskCompletionSource<bool>? slotRound;
    private TaskCompletionSource<bool>? handoffRound;
    private int lastStartBatchCount;

    /// <summary>
    /// Gets or sets a value indicating whether a start takes no kernel lease, so that its first step enters through the
    /// allocator and the run holds a carrier lease (#533 DR-10). Tests set it to run the carrier form of a scenario.
    /// </summary>
    internal bool AdmitThroughAllocatorOnly { get; set; }

    /// <summary>
    /// Gets or sets the clock of the broken control of the carrier deadline. When a carrier hand-off has no deadline of
    /// its plan, the product sends none and <c>hand_off_v2</c> stores its own clock sample plus one hour (U-16). Only a
    /// test sets this clock: the kernel then sends the host time plus one hour, as before task 4.1, so a host clock that
    /// is wrong moves the stored deadline and the case sees it.
    /// </summary>
    internal TimeProvider? CarrierDeadlineFromHostClock { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether kernel starts that find no free pool or tenant place become queued kernel
    /// run rows in <c>bifrost_server.workflow_queue</c> instead of spilling carrier intents to the allocator (#533 DR-6).
    /// </summary>
    internal bool QueueDeniedStarts { get; set; }

    /// <summary>
    /// The continuation lane commits a batch of continuations, each under its expected generation and revision. It takes
    /// its run rows in key order with <c>SKIP LOCKED</c>, so one run that another session holds never delays the other
    /// items of the batch (DR-7 rule 3). Each row of the result is an item ord and a code: 1 for applied, and 7 (Busy)
    /// for an item whose run still matches its claim in the snapshot of the statement but is held by another session, or
    /// moved between that snapshot and the lock, as a lease renewal does. The update goes by tuple id, so it cannot reach
    /// the moved version, but the next statement can. The lane sends a busy item again alone. An item with no row is not
    /// applied: its claim is stale.
    /// </summary>
    private const string BatchUpdateContinuationsUnnestSql = """
        WITH input AS MATERIALIZED (
            SELECT ord,
                   tenant COLLATE "C" AS tenant,
                   wf_name COLLATE "C" AS wf_name,
                   wf_ver,
                   scope COLLATE "C" AS scope,
                   expected_gen, expected_rev, next_rev,
                   status, next_node, state_json, loops_json, effect_scope, staged_json, req_work_id, req_lease_id
            FROM unnest(
                $1::int[], $2::text[], $3::text[], $4::int[], $5::text[], $6::bigint[], $7::int[], $8::int[],
                $9::text[], $10::text[], $11::text[], $12::text[], $13::text[], $14::text[], $15::uuid[], $16::uuid[])
                AS u(ord, tenant, wf_name, wf_ver, scope, expected_gen, expected_rev, next_rev,
                     status, next_node, state_json, loops_json, effect_scope, staged_json, req_work_id, req_lease_id)
            ORDER BY tenant COLLATE "C", wf_name COLLATE "C", wf_ver, scope COLLATE "C"
        ),
        locked_runs AS MATERIALIZED (
            SELECT inp.ord, held.tid
            FROM input AS inp
            CROSS JOIN LATERAL (
                SELECT wr.ctid AS tid
                FROM bifrost_server.workflow_run AS wr
                WHERE wr.tenant = inp.tenant
                  AND wr.workflow_name = inp.wf_name
                  AND wr.workflow_version = inp.wf_ver
                  AND wr.scope >= inp.scope
                  AND wr.scope <= inp.scope
                  AND wr.generation = inp.expected_gen
                  AND wr.revision = inp.expected_rev
                  AND wr.status IN ('Running', 'Waiting')
                ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                LIMIT 1
                FOR NO KEY UPDATE OF wr SKIP LOCKED
            ) AS held
        ),
        updated AS MATERIALIZED (
            UPDATE bifrost_server.workflow_run AS wr
            SET revision = inp.next_rev,
                status = inp.status,
                current_node = NULLIF(inp.next_node, ''),
                current_effect_scope = CASE WHEN inp.next_node <> '' THEN inp.effect_scope END,
                staged_dispatch = NULLIF(inp.staged_json, ''),
                active_work_id = CASE WHEN inp.next_node = '' THEN NULL ELSE wr.active_work_id END,
                lease_id = NULL,
                lease_expires_at = NULL,
                attempt = 0,
                updated_at = clock_timestamp()
            FROM input AS inp
            JOIN locked_runs AS lr ON lr.ord = inp.ord
            WHERE wr.ctid = lr.tid
              AND wr.tenant = inp.tenant
              AND wr.workflow_name = inp.wf_name
              AND wr.workflow_version = inp.wf_ver
              AND wr.scope = inp.scope
              AND wr.generation = inp.expected_gen
              AND wr.revision = inp.expected_rev
              AND wr.status IN ('Running', 'Waiting')
              AND (inp.req_work_id IS NULL
                   OR (wr.active_work_id = inp.req_work_id AND wr.lease_id = inp.req_lease_id
                       AND wr.lease_expires_at > clock_timestamp())
                   OR EXISTS (
                       SELECT 1 FROM bifrost_allocation.intent AS ai
                       WHERE ai.tenant = inp.tenant AND ai.work_id = inp.req_work_id
                         AND ai.lease_id = inp.req_lease_id AND ai.outcome_kind IS NULL
                         AND ai.lease_expires_at > clock_timestamp()
                         AND NOT EXISTS (
                             SELECT 1 FROM bifrost_effects.review_case AS rc
                             WHERE rc.tenant = ai.tenant AND rc.invocation_id = ai.invocation_id AND rc.work_id = ai.work_id
                               AND rc.kind = 1 AND (rc.observation IS NULL OR rc.observation = 1))
                       FOR SHARE OF ai))
            RETURNING inp.ord, wr.run_id
        ),
        continuation_checkpoints AS (
            INSERT INTO bifrost_server.workflow_checkpoint
                (run_id, revision, generation, node_key, effect_scope, state_envelope, loop_iterations, staged_dispatch, recorded_at)
            SELECT upd.run_id, inp.next_rev, inp.expected_gen,
                   NULLIF(inp.next_node, ''),
                   CASE WHEN inp.next_node <> '' THEN inp.effect_scope END,
                   inp.state_json, inp.loops_json, NULLIF(inp.staged_json, ''), clock_timestamp()
            FROM input AS inp
            JOIN updated AS upd ON upd.ord = inp.ord
            ON CONFLICT (run_id, revision) DO UPDATE
            SET generation = EXCLUDED.generation,
                node_key = EXCLUDED.node_key,
                effect_scope = EXCLUDED.effect_scope,
                state_envelope = EXCLUDED.state_envelope,
                loop_iterations = EXCLUDED.loop_iterations,
                staged_dispatch = EXCLUDED.staged_dispatch,
                recorded_at = EXCLUDED.recorded_at
        )
        SELECT upd.ord, 1::smallint FROM updated AS upd
        UNION ALL
        SELECT inp.ord, 7::smallint
        FROM input AS inp
        WHERE NOT EXISTS (
              SELECT 1
              FROM locked_runs AS lr
              JOIN bifrost_server.workflow_run AS seen ON seen.ctid = lr.tid
              WHERE lr.ord = inp.ord)
          AND EXISTS (
              SELECT 1
              FROM (
                  SELECT wr.generation, wr.revision, wr.status
                  FROM bifrost_server.workflow_run AS wr
                  WHERE wr.tenant = inp.tenant
                    AND wr.workflow_name = inp.wf_name
                    AND wr.workflow_version = inp.wf_ver
                    AND wr.scope >= inp.scope
                    AND wr.scope <= inp.scope
                  ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
                  LIMIT 1
              ) AS existing
              WHERE existing.generation = inp.expected_gen
                AND existing.revision = inp.expected_rev
                AND existing.status IN ('Running', 'Waiting'))
        """;

    /// <summary>
    /// The continuation-lane statement in wait mode: it waits for each held run. Only the broken control of a test uses
    /// it, through <see cref="LanesSkipHeldRuns"/>.
    /// </summary>
    private static readonly string WaitingContinuationsSql =
        BatchUpdateContinuationsUnnestSql.Replace(" SKIP LOCKED", string.Empty, StringComparison.Ordinal);

    private readonly Lock workflowPoolSlotGate = new();
    private readonly TenantRoundRobinStartQueue workflowStartQueue = new();
    private readonly Queue<PendingFusedTerminalStep> ordinaryTerminalQueue = new();
    private readonly Queue<PendingFusedTerminalStep> recoveryTerminalQueue = new();
    private readonly CompactHandoffBuffers compactHandoffBuffers = new();
    private bool workflowPoolSlotActive;
    private TaskCompletionSource<bool>? workflowPoolSlotWake;
    private int lastSlotLaneBatchCount;

    private readonly Lock continuationGate = new();
    private readonly Queue<PendingContinuationCas> ordinaryContinuationQueue = new();
    private readonly Queue<PendingContinuationCas> recoveryContinuationQueue = new();
    private bool continuationActive;
    private int lastContinuationBatchCount;

    private readonly Lock fusedHandoffGate = new();
    private readonly Queue<PendingFusedStepHandoff> ordinaryHandoffQueue = new();
    private readonly Queue<PendingFusedStepHandoff> recoveryHandoffQueue = new();
    private bool fusedHandoffActive;
    private int lastHandoffBatchCount;

    private readonly Lock crossPoolGate = new();
    private readonly Queue<PendingCrossPoolHandoff> ordinaryCrossPoolQueue = new();
    private readonly Queue<PendingCrossPoolHandoff> recoveryCrossPoolQueue = new();
    private bool crossPoolActive;
    private int lastCrossPoolBatchCount;

    /// <summary>
    /// The number of items that wait in the queues of the four lanes (slot, step, cross-pool and continuation). An
    /// enqueue adds one and a flush subtracts the items that it takes, so the depth test reads one number and takes no
    /// lane lock.
    /// </summary>
    private int laneDepth;

    private long busyRetryCount;

    /// <summary>
    /// Gets a value indicating whether the continuation lane and the carrier calls of the step and slot lanes skip a run
    /// that another session holds and send that item again alone. The product always skips. A test turns it off only to
    /// run the broken control, in which one held run stops the whole batch.
    /// </summary>
    protected internal virtual bool LanesSkipHeldRuns => true;

    /// <summary>Gets the number of items that wait in the queues of the four lanes.</summary>
    internal int QueuedLaneDepth => Volatile.Read(ref this.laneDepth);

    /// <summary>Gets the number of times a lane sent an item again because another session held its run.</summary>
    internal long BusyRetryCount => Interlocked.Read(ref this.busyRetryCount);

    /// <summary>
    /// Waits the busy delay of <paramref name="attempt"/>, unless the life of the kernel ends first.
    /// </summary>
    /// <returns>False when the life of the kernel ended. The caller then sends nothing and cancels the waiter.</returns>
    private async Task<bool> AwaitBusyRetryAsync(int attempt)
    {
        CancellationToken lifetime = this.LifetimeToken;
        if (lifetime.IsCancellationRequested)
        {
            return false;
        }

        try
        {
            await Task.Delay(BusyRetryDelay(attempt), lifetime);
        }
        catch (OperationCanceledException) when (lifetime.IsCancellationRequested)
        {
            return false;
        }

        return !lifetime.IsCancellationRequested;
    }

    /// <summary>
    /// The wait before a lane sends a busy item again: 2 ms after the first busy result, then twice as long each time,
    /// to at most 128 ms.
    /// </summary>
    private static TimeSpan BusyRetryDelay(int attempt) => TimeSpan.FromMilliseconds(1 << Math.Clamp(attempt, 1, 7));

    /// <summary>
    /// The result of one cross-pool step. The set is closed: a caller handles each case through
    /// <see cref="Match{TResult}"/>.
    /// </summary>
    [ClosedOutcome]
    internal abstract class CrossPoolHandoffOutcome
    {
        private CrossPoolHandoffOutcome()
        {
        }

        /// <summary>The successor has the lease of the target pool. It was granted in the commit of the step.</summary>
        internal static CrossPoolHandoffOutcome Admitted(FusedNextStepGrant next) => new AdmittedOutcome(next);

        /// <summary>The step is committed and the successor has a queue row in the target pool.</summary>
        internal static CrossPoolHandoffOutcome Queued { get; } = new QueuedOutcome();

        /// <summary>
        /// The step is committed and the successor has an allocator intent row in a pool that needs a carrier. The
        /// allocator grants its carrier lease after the commit (DR-8).
        /// </summary>
        internal static CrossPoolHandoffOutcome Carried(InvocationId successor) => new CarriedOutcome(successor);

        /// <summary>
        /// The claim of the caller is not the current one, or an intent of the successor already holds its operation key.
        /// Nothing is written.
        /// </summary>
        internal static CrossPoolHandoffOutcome NotApplied { get; } = new NotAppliedOutcome();

        /// <summary>
        /// The carrier intent of the successor failed the admission of the allocator: the target pool is configured in
        /// another way, or a pending ceiling is reached. Nothing is written, and the claim of the caller is still valid.
        /// </summary>
        internal static CrossPoolHandoffOutcome Refused(CarrierRefusal reason) => new RefusedOutcome(reason);

        internal abstract TResult Match<TResult>(
            Func<FusedNextStepGrant, TResult> admitted,
            Func<TResult> queued,
            Func<InvocationId, TResult> carried,
            Func<CarrierRefusal, TResult> refused,
            Func<TResult> notApplied);

        private sealed class AdmittedOutcome(FusedNextStepGrant next) : CrossPoolHandoffOutcome
        {
            internal override TResult Match<TResult>(
                Func<FusedNextStepGrant, TResult> admitted,
                Func<TResult> queued,
                Func<InvocationId, TResult> carried,
                Func<CarrierRefusal, TResult> refused,
                Func<TResult> notApplied) => admitted(next);
        }

        private sealed class QueuedOutcome : CrossPoolHandoffOutcome
        {
            internal override TResult Match<TResult>(
                Func<FusedNextStepGrant, TResult> admitted,
                Func<TResult> queued,
                Func<InvocationId, TResult> carried,
                Func<CarrierRefusal, TResult> refused,
                Func<TResult> notApplied) => queued();
        }

        private sealed class CarriedOutcome(InvocationId successor) : CrossPoolHandoffOutcome
        {
            internal override TResult Match<TResult>(
                Func<FusedNextStepGrant, TResult> admitted,
                Func<TResult> queued,
                Func<InvocationId, TResult> carried,
                Func<CarrierRefusal, TResult> refused,
                Func<TResult> notApplied) => carried(successor);
        }

        private sealed class RefusedOutcome(CarrierRefusal reason) : CrossPoolHandoffOutcome
        {
            internal override TResult Match<TResult>(
                Func<FusedNextStepGrant, TResult> admitted,
                Func<TResult> queued,
                Func<InvocationId, TResult> carried,
                Func<CarrierRefusal, TResult> refused,
                Func<TResult> notApplied) => refused(reason);
        }

        private sealed class NotAppliedOutcome : CrossPoolHandoffOutcome
        {
            internal override TResult Match<TResult>(
                Func<FusedNextStepGrant, TResult> admitted,
                Func<TResult> queued,
                Func<InvocationId, TResult> carried,
                Func<CarrierRefusal, TResult> refused,
                Func<TResult> notApplied) => notApplied();
        }
    }

    private sealed record PendingCrossPoolHandoff(
        AllocatedWorkGrant CurrentGrant,
        HandOffSource Source,
        Run Run,
        Transition Continuation,
        CrossPoolTarget Target,
        object? DirectRunToken,
        TaskCompletionSource<CrossPoolHandoffOutcome> Tcs,
        long EnqueuedTicks)
    {
        internal int BusyAttempts { get; set; }

        internal bool BusyPending { get; set; }
    }

    private sealed record PendingWorkflowStart(
        string Tenant,
        Run Run,
        string? OperationKey,
        Transition Continuation,
        TaskCompletionSource<TSnapshot> Tcs,
        CancellationToken CancellationToken,
        long EnqueuedTicks);

    private sealed record PendingFusedStepHandoff(
        AllocatedWorkGrant CurrentGrant,
        AllocationLease CurrentLease,
        Run Run,
        Transition Continuation,
        TaskCompletionSource<FusedNextStepGrant?> Tcs,
        long EnqueuedTicks)
    {
        /// <summary>Gets or sets the number of busy results that this hand-off had.</summary>
        internal int BusyAttempts { get; set; }

        /// <summary>
        /// Gets or sets a value indicating whether the lane sends this hand-off again. Such an item is not yet
        /// committed, and a failure of the flush that found it busy is not its result.
        /// </summary>
        internal bool BusyPending { get; set; }
    }

    private sealed record PendingFusedTerminalStep(
        AllocatedWorkGrant RootGrant,
        AllocatedWorkGrant CurrentGrant,
        AllocationLease CurrentLease,
        Run Run,
        string PreviousResultReference,
        Transition Continuation,
        bool FromDispatcherWorker,
        TaskCompletionSource<bool> Tcs,
        long EnqueuedTicks,
        int SettledAttempt = 0)
    {
        /// <summary>Gets or sets the number of busy results that this finish had.</summary>
        internal int BusyAttempts { get; set; }

        /// <summary>
        /// Gets or sets a value indicating whether the lane sends this finish again. Such an item is not yet committed,
        /// and a failure of the flush that found it busy is not its result.
        /// </summary>
        internal bool BusyPending { get; set; }
    }

    internal sealed record FusedNextStepGrant(
        AllocatedWorkGrant NextGrant,
        AllocationLease NextLease,
        TPayload NextPayload);

    private sealed record PendingContinuationCas(
        string Tenant,
        Run Run,
        int ExpectedRevision,
        Guid? RequiredWorkId,
        Guid? RequiredLeaseId,
        Transition Continuation,
        TaskCompletionSource<bool> Tcs,
        long EnqueuedTicks)
    {
        /// <summary>Gets or sets the number of busy results that this continuation had.</summary>
        internal int BusyAttempts { get; set; }

        /// <summary>
        /// Gets or sets a value indicating whether the lane sends this continuation again. Such an item is not yet
        /// committed, and a failure of the flush that found it busy is not its result.
        /// </summary>
        internal bool BusyPending { get; set; }
    }

    /// <summary>
    /// Length-indexed reusable parameter array pool for pure-kernel compact handoff flushes,
    /// eliminating steady-state per-flush parameter array allocations on the single lane leader.
    /// </summary>
    private sealed class CompactHandoffBuffers
    {
        private Slot? cached;

        internal Slot Rent(int count)
        {
            Slot? slot = Interlocked.Exchange(ref this.cached, null);
            if (slot is null || slot.Capacity < count)
            {
                return new Slot(Math.Max(count, MaxGroupCommitBatchSize));
            }

            return slot;
        }

        internal void Return(Slot slot, int count)
        {
            slot.ClearReferences(count);
            if (slot.Capacity == MaxGroupCommitBatchSize)
            {
                Interlocked.CompareExchange(ref this.cached, slot, null);
            }
        }

        internal sealed class Slot
        {
            internal readonly int Capacity;
            internal readonly int[] Ords;
            internal readonly string[] Tenants;
            internal readonly string[] WfNames;
            internal readonly int[] WfVers;
            internal readonly string[] Scopes;
            internal readonly long[] ExpectedGens;
            internal readonly int[] ExpectedRevs;
            internal readonly Guid[] CarrierWorkIds;
            internal readonly Guid[] PrevLeaseIds;
            internal readonly string[] NextNodes;
            internal readonly string[] StateJsons;
            internal readonly string[] LoopsJsons;
            internal readonly string[] NextEffectScopes;
            internal readonly string[] StagedJsons;
            internal readonly Guid[] NextLeaseIds;
            internal readonly TPayload[] NextPayloads;

            internal Slot(int capacity)
            {
                this.Capacity = capacity;
                this.Ords = new int[capacity];
                this.Tenants = new string[capacity];
                this.WfNames = new string[capacity];
                this.WfVers = new int[capacity];
                this.Scopes = new string[capacity];
                this.ExpectedGens = new long[capacity];
                this.ExpectedRevs = new int[capacity];
                this.CarrierWorkIds = new Guid[capacity];
                this.PrevLeaseIds = new Guid[capacity];
                this.NextNodes = new string[capacity];
                this.StateJsons = new string[capacity];
                this.LoopsJsons = new string[capacity];
                this.NextEffectScopes = new string[capacity];
                this.StagedJsons = new string[capacity];
                this.NextLeaseIds = new Guid[capacity];
                this.NextPayloads = new TPayload[capacity];
                for (int i = 0; i < capacity; i++)
                {
                    this.Ords[i] = i;
                }
            }

            internal void ClearReferences(int count)
            {
                int len = Math.Min(count, this.Capacity);
                if (len <= 0)
                {
                    return;
                }

                this.Tenants.AsSpan(0, len).Clear();
                this.WfNames.AsSpan(0, len).Clear();
                this.Scopes.AsSpan(0, len).Clear();
                this.NextNodes.AsSpan(0, len).Clear();
                this.StateJsons.AsSpan(0, len).Clear();
                this.LoopsJsons.AsSpan(0, len).Clear();
                this.NextEffectScopes.AsSpan(0, len).Clear();
                this.StagedJsons.AsSpan(0, len).Clear();
                this.NextPayloads.AsSpan(0, len).Clear();
            }
        }
    }
}

/// <summary>
/// Makes ordered row identities without a call to the random source for each one. The next value follows from the value
/// before it, so a lease id, which proves ownership, comes from <see cref="Guid.CreateVersion7()"/> instead.
/// </summary>
internal static class FastUuidV7
{
    [ThreadStatic]
    private static ThreadUuidState threadState;

    internal static Guid Create()
    {
        Span<byte> bytes = stackalloc byte[16];
        if (!TryFillBytes(bytes))
        {
            return Guid.CreateVersion7();
        }

        return new Guid(bytes, bigEndian: true);
    }

    internal static Guid CreateWithHex(out string hex32)
    {
        Span<byte> bytes = stackalloc byte[16];
        if (!TryFillBytes(bytes))
        {
            Guid fallback = Guid.CreateVersion7();
            hex32 = fallback.ToString("N");
            return fallback;
        }

        hex32 = Convert.ToHexStringLower(bytes);
        return new Guid(bytes, bigEndian: true);
    }

    internal static string CreateHex()
    {
        Span<byte> bytes = stackalloc byte[16];
        if (!TryFillBytes(bytes))
        {
            return Guid.CreateVersion7().ToString("N");
        }

        return Convert.ToHexStringLower(bytes);
    }

    private static bool TryFillBytes(Span<byte> destination)
    {
        long nowMsSigned = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        if (nowMsSigned < 0)
        {
            return false;
        }

        ulong unixMs = (ulong)nowMsSigned;
        ref ThreadUuidState state = ref threadState;
        if (!state.Initialized || unixMs != state.LastMs)
        {
            Span<byte> entropy = stackalloc byte[10];
            System.Security.Cryptography.RandomNumberGenerator.Fill(entropy);
            state.LastMs = unixMs;
            state.Seq = (ushort)(System.Buffers.Binary.BinaryPrimitives.ReadUInt16BigEndian(entropy) & 0x03FF);
            state.RandB = (System.Buffers.Binary.BinaryPrimitives.ReadUInt64BigEndian(entropy[2..]) & 0x3FFF_FFFF_FFFF_FFFFUL)
                | 0x8000_0000_0000_0000UL;
            state.Initialized = true;
        }
        else if (state.Seq >= 0x1000)
        {
            return false;
        }

        ushort seq = state.Seq++;
        ulong randB = state.RandB;
        state.RandB = 0x8000_0000_0000_0000UL | (((randB * 6364136223846793005UL) + 1442695040888963407UL) & 0x3FFF_FFFF_FFFF_FFFFUL);

        destination[0] = (byte)(unixMs >> 40);
        destination[1] = (byte)(unixMs >> 32);
        destination[2] = (byte)(unixMs >> 24);
        destination[3] = (byte)(unixMs >> 16);
        destination[4] = (byte)(unixMs >> 8);
        destination[5] = (byte)unixMs;
        ushort verAndSeq = (ushort)(0x7000 | (seq & 0x0FFF));
        System.Buffers.Binary.BinaryPrimitives.WriteUInt16BigEndian(destination[6..8], verAndSeq);
        System.Buffers.Binary.BinaryPrimitives.WriteUInt64BigEndian(destination[8..16], randB);
        return true;
    }

    private struct ThreadUuidState
    {
        public ulong LastMs;
        public ulong RandB;
        public ushort Seq;
        public bool Initialized;
    }
}
