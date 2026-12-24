// =============================================================================
// <copyright file="WorkflowKernel.Lanes.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Conventions;
using Bifrost.Durable.Allocation;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow.Kernel;

/// <summary>
/// The pool that takes the successor of a cross-pool step: its name, its limits, and whether the host holds a
/// reserved place there. Only with a reserved place can the store grant the lease of the successor in the same commit.
/// </summary>
internal readonly record struct CrossPoolTarget(
    string Pool,
    WorkflowPendingLimits PendingLimits,
    AllocationLimits AllocationLimits,
    bool Reserved);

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

    protected abstract void CacheResidentGrantPayload(Guid invocationId, TPayload payload);

    protected virtual void EvictResidentGrantPayload(Guid invocationId)
    {
    }

    protected abstract void RememberStart(string tenant, string workflowName, int workflowVersion, string scope, bool started);

    protected abstract void PulseAttachWaiters(string tenant, string workflowName, int workflowVersion, string scope);

    protected abstract ValueTask<TSnapshot?> QueryWorkflowStateAsync(
        string tenant, string workflowName, int workflowVersion, string scope, CancellationToken cancellationToken);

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
        internal abstract int ExpectedRunRevision { get; }

        internal abstract string? NextNode { get; }

        internal abstract bool HasDispatch { get; }

        internal abstract bool CanDirect { get; }

        internal abstract string? DeadlineUtc { get; }

        // Bounds admission only. The workflow's execution deadline remains independent.
        internal DateTimeOffset? AdmissionDeadline { get; init; }

        internal abstract string Status { get; }

        internal abstract bool IsSettled { get; }

        internal abstract string StateJson { get; }

        internal abstract string LoopsJson { get; }

        internal abstract string VisitedJson { get; }

        internal abstract string StagedJson { get; }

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
    /// Gets or sets a value indicating whether kernel starts that find no free pool or tenant place become queued kernel
    /// run rows in <c>bifrost_server.workflow_queue</c> instead of spilling carrier intents to the allocator (#533 DR-6).
    /// </summary>
    internal bool QueueDeniedStarts { get; set; }

    /// <summary>
    /// The continuation lane commits a batch of continuations, each under its expected generation and revision. It takes
    /// its run rows in key order with <c>SKIP LOCKED</c>, so one run that another session holds never delays the other
    /// items of the batch (DR-7 rule 3). Each row of the result is an item ord and a code: 1 for applied, and 7 (Busy)
    /// for an item whose run still matches its claim in the snapshot of the statement but is held by another session.
    /// The lane sends a busy item again alone. An item with no row is not applied: its claim is stale.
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
        ),
        locked_runs AS MATERIALIZED (
            SELECT inp.ord
            FROM bifrost_server.workflow_run AS wr
            JOIN input AS inp
              ON wr.tenant = inp.tenant
             AND wr.workflow_name = inp.wf_name
             AND wr.workflow_version = inp.wf_ver
             AND wr.scope = inp.scope
            WHERE wr.generation = inp.expected_gen
              AND wr.revision = inp.expected_rev
              AND wr.status IN ('Running', 'Waiting')
            ORDER BY wr.tenant COLLATE "C", wr.workflow_name COLLATE "C", wr.workflow_version, wr.scope COLLATE "C"
            FOR NO KEY UPDATE OF wr SKIP LOCKED
        ),
        updated AS MATERIALIZED (
            UPDATE bifrost_server.workflow_run AS wr
            SET revision = inp.next_rev,
                status = inp.status,
                current_node = NULLIF(inp.next_node, ''),
                current_effect_scope = CASE WHEN inp.next_node <> '' THEN inp.effect_scope END,
                staged_dispatch = NULLIF(inp.staged_json, '')::jsonb,
                active_work_id = CASE WHEN inp.next_node = '' THEN NULL ELSE wr.active_work_id END,
                lease_id = NULL,
                lease_expires_at = NULL,
                attempt = 0,
                updated_at = clock_timestamp()
            FROM input AS inp
            JOIN locked_runs AS lr ON lr.ord = inp.ord
            WHERE wr.tenant = inp.tenant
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
                   inp.state_json::jsonb, inp.loops_json::jsonb, NULLIF(inp.staged_json, '')::jsonb, clock_timestamp()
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
        WHERE NOT EXISTS (SELECT 1 FROM locked_runs AS lr WHERE lr.ord = inp.ord)
          AND EXISTS (
              SELECT 1
              FROM bifrost_server.workflow_run AS wr
              WHERE wr.tenant = inp.tenant
                AND wr.workflow_name = inp.wf_name
                AND wr.workflow_version = inp.wf_ver
                AND wr.scope = inp.scope
                AND wr.generation = inp.expected_gen
                AND wr.revision = inp.expected_rev
                AND wr.status IN ('Running', 'Waiting'))
        """;

    /// <summary>
    /// The continuation-lane statement in wait mode: it waits for each held run. Only the broken control of a test uses
    /// it, through <see cref="LanesSkipHeldRuns"/>.
    /// </summary>
    private static readonly string WaitingContinuationsSql =
        BatchUpdateContinuationsUnnestSql.Replace(" SKIP LOCKED", string.Empty, StringComparison.Ordinal);

    private readonly Lock workflowPoolSlotGate = new();
    private readonly Queue<PendingWorkflowStart> workflowStartQueue = new();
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
    /// Gets the token that ends the life of this kernel. A busy retry that waits when it is cancelled sends nothing: its
    /// waiter is cancelled, so no callback of a stopped host commits for the host that replaces it.
    /// </summary>
    protected virtual CancellationToken LifetimeToken => CancellationToken.None;

    /// <summary>
    /// Gives a detached task of this kernel (a lane drain or a busy retry) to the owner of the kernel, which waits for it
    /// when it stops. The default owns nothing.
    /// </summary>
    /// <param name="task">The detached task.</param>
    protected virtual void TrackDetached(Task task)
    {
    }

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

        /// <summary>The claim of the caller is not the current one. Nothing is written.</summary>
        internal static CrossPoolHandoffOutcome NotApplied { get; } = new NotAppliedOutcome();

        internal abstract TResult Match<TResult>(
            Func<FusedNextStepGrant, TResult> admitted,
            Func<TResult> queued,
            Func<TResult> notApplied);

        private sealed class AdmittedOutcome(FusedNextStepGrant next) : CrossPoolHandoffOutcome
        {
            internal override TResult Match<TResult>(
                Func<FusedNextStepGrant, TResult> admitted,
                Func<TResult> queued,
                Func<TResult> notApplied) => admitted(next);
        }

        private sealed class QueuedOutcome : CrossPoolHandoffOutcome
        {
            internal override TResult Match<TResult>(
                Func<FusedNextStepGrant, TResult> admitted,
                Func<TResult> queued,
                Func<TResult> notApplied) => queued();
        }

        private sealed class NotAppliedOutcome : CrossPoolHandoffOutcome
        {
            internal override TResult Match<TResult>(
                Func<FusedNextStepGrant, TResult> admitted,
                Func<TResult> queued,
                Func<TResult> notApplied) => notApplied();
        }
    }

    private sealed record PendingCrossPoolHandoff(
        AllocatedWorkGrant CurrentGrant,
        AllocationLease CurrentLease,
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
        private readonly Slot?[] slots = new Slot?[MaxGroupCommitBatchSize + 1];

        internal Slot Rent(int count)
        {
            Slot? slot = this.slots[count];
            if (slot is null)
            {
                slot = new Slot(count);
                this.slots[count] = slot;
            }

            return slot;
        }

        internal sealed class Slot
        {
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

            internal Slot(int count)
            {
                this.Ords = new int[count];
                this.Tenants = new string[count];
                this.WfNames = new string[count];
                this.WfVers = new int[count];
                this.Scopes = new string[count];
                this.ExpectedGens = new long[count];
                this.ExpectedRevs = new int[count];
                this.CarrierWorkIds = new Guid[count];
                this.PrevLeaseIds = new Guid[count];
                this.NextNodes = new string[count];
                this.StateJsons = new string[count];
                this.LoopsJsons = new string[count];
                this.NextEffectScopes = new string[count];
                this.StagedJsons = new string[count];
                this.NextLeaseIds = new Guid[count];
                this.NextPayloads = new TPayload[count];
                for (int i = 0; i < count; i++)
                {
                    this.Ords[i] = i;
                }
            }

            internal void ClearReferences()
            {
                Array.Clear(this.Tenants);
                Array.Clear(this.WfNames);
                Array.Clear(this.Scopes);
                Array.Clear(this.NextNodes);
                Array.Clear(this.StateJsons);
                Array.Clear(this.LoopsJsons);
                Array.Clear(this.NextEffectScopes);
                Array.Clear(this.StagedJsons);
                Array.Clear(this.NextPayloads);
            }
        }
    }
}
