// =============================================================================
// <copyright file="WorkflowKernel.Lanes.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Durable.Allocation;
using Npgsql;

namespace Bifrost.Durable.Workflow.Kernel;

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

        internal abstract TPayload CreatePayload(Run run, int revision, Guid invocationId, Guid effectId, string effectScope);

        internal abstract AllocationRequest BuildAllocation(string tenant, Run run, int revision, string effectScope);

        internal abstract TSnapshot Started(string tenant, Run run, Guid runId, DateTimeOffset startedAt);
    }

    private const int MaxGroupCommitBatchSize = 128;

    private TaskCompletionSource<bool>? slotRound;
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

    private int pendingQueuedStarts;

    internal void RecordQueuedStartsClaimed(int count)
    {
        if (count <= 0)
        {
            return;
        }

        while (true)
        {
            int current = Volatile.Read(ref this.pendingQueuedStarts);
            int next = count >= current ? 0 : current - count;
            if (Interlocked.CompareExchange(ref this.pendingQueuedStarts, next, current) == current)
            {
                return;
            }
        }
    }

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
            FOR NO KEY UPDATE OF wr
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
        SELECT upd.ord FROM updated AS upd
        """;

    private readonly Lock workflowPoolSlotGate = new();
    private readonly Queue<PendingWorkflowStart> workflowStartQueue = new();
    private readonly Queue<PendingFusedTerminalStep> fusedTerminalQueue = new();
    private bool workflowPoolSlotActive;
    private TaskCompletionSource<bool>? workflowPoolSlotWake;

    private readonly Lock continuationGate = new();
    private readonly Queue<PendingContinuationCas> continuationQueue = new();
    private bool continuationActive;

    private readonly Lock fusedHandoffGate = new();
    private readonly Queue<PendingFusedStepHandoff> fusedHandoffQueue = new();
    private bool fusedHandoffActive;

    private sealed record PendingWorkflowStart(
        string Tenant,
        Run Run,
        string? OperationKey,
        Transition Continuation,
        TaskCompletionSource<TSnapshot> Tcs,
        CancellationToken CancellationToken);

    private sealed record PendingFusedStepHandoff(
        AllocatedWorkGrant CurrentGrant,
        AllocationLease CurrentLease,
        Run Run,
        Transition Continuation,
        TaskCompletionSource<FusedNextStepGrant?> Tcs);

    private sealed record PendingFusedTerminalStep(
        AllocatedWorkGrant RootGrant,
        AllocatedWorkGrant CurrentGrant,
        AllocationLease CurrentLease,
        Run Run,
        string PreviousResultReference,
        Transition Continuation,
        bool FromDispatcherWorker,
        TaskCompletionSource<bool> Tcs);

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
        TaskCompletionSource<bool> Tcs);
}
