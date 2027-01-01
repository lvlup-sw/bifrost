// =============================================================================
// <copyright file="WorkflowKernel.FusedTransitions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Buffers;
using Bifrost.Durable.Allocation;
using Bifrost.Postgres;
using Npgsql;
using NpgsqlTypes;

namespace Bifrost.Durable.Workflow.Kernel;

internal abstract partial class WorkflowKernel
{
    private const short FoldedParallelRowKindHeader = 1;
    private const short FoldedParallelRowKindArm = 2;

    /// <summary>One settled arm outcome returned tabularly by <c>finish_parallel_arms_and_fold_joins_batch_v1</c>.</summary>
    internal readonly record struct FoldedParallelArmOutcome(
        int ArmIndex,
        string Outcome,
        int FinalRevision,
        string StateJson);

    /// <summary>Result of a fused late-signal or approval wake-and-claim transaction (#770 PR 4.2).</summary>
    internal readonly record struct FusedWaitClaimResult(
        WaitInputCode Code,
        int Revision,
        DateTimeOffset Now,
        DateTimeOffset? LeaseExpiresAt,
        bool Admitted);

    /// <summary>Result of completing a parallel arm with optional inline same-pool parent join folding (#770 PR 4.2).</summary>
    internal sealed record FoldedParallelArmResult(
        bool ArmApplied,
        bool JoinFolded,
        Guid? ParentRunId,
        string? ParentTenant,
        string? ParentWorkflowName,
        int? ParentWorkflowVersion,
        string? ParentScope,
        long? ParentGeneration,
        int? ParentRevision,
        string? ParentNode,
        string? ParentStateJson,
        string? ParentLoopsJson,
        DateTimeOffset? ParentLeaseExpiresAt,
        IReadOnlyList<FoldedParallelArmOutcome>? ArmOutcomes);

    /// <summary>Parameters for <see cref="DeliverSignalAndClaimAsync"/>.</summary>
    internal sealed record FusedSignalClaimRequest(
        string Pool,
        RunKey Run,
        long ExpectedGeneration,
        int ExpectedRevision,
        Guid CursorId,
        string DeduplicationId,
        string SignalName,
        string PayloadSchema,
        string PayloadSha256,
        string PayloadJson,
        string? Actor,
        string NextStatus,
        string? NextNode,
        string? NextEffectScope,
        string StateJson,
        string LoopsJson,
        string? StagedJson,
        Guid? NextInvocationId,
        Guid? NextWorkId,
        Guid? NextLeaseId,
        bool GrantLease,
        int PoolCap = 0,
        int PerTenantCap = 0);

    /// <summary>Parameters for <see cref="RecordApprovalAndClaimAsync"/>.</summary>
    internal sealed record FusedApprovalClaimRequest(
        string Pool,
        RunKey Run,
        long ExpectedGeneration,
        int ExpectedRevision,
        Guid ApprovalId,
        Guid DecisionId,
        string DecisionStatus,
        string? Actor,
        string? Reason,
        string NextStatus,
        string? NextNode,
        string? NextEffectScope,
        string StateJson,
        string LoopsJson,
        string? StagedJson,
        Guid? NextInvocationId,
        Guid? NextWorkId,
        Guid? NextLeaseId,
        bool GrantLease,
        int PoolCap = 0,
        int PerTenantCap = 0);

    /// <summary>Parameters for <see cref="FinishParallelArmAndFoldJoinAsync"/>.</summary>
    internal sealed record FinishParallelArmRequest(
        string Pool,
        RunKey ArmRun,
        long ExpectedGeneration,
        int ExpectedRevision,
        Guid ArmWorkId,
        Guid ArmLeaseId,
        string ArmStatus,
        string ArmStateJson,
        string ArmLoopsJson,
        Guid BarrierId,
        int ArmIndex,
        Guid ParentWorkId,
        Guid ParentLeaseId);

    /// <summary>Gets the default allocation limits for this kernel when a pool has no explicit registered override.</summary>
    protected virtual AllocationLimits? DefaultAllocationLimits => null;

    /// <summary>Gets the optional host-owned group-commit lane for fused signal delivery and claim.</summary>
    protected virtual GroupCommitLane<FusedSignalClaimRequest, FusedWaitClaimResult>? FusedSignalClaimLane => null;

    /// <summary>Gets the optional host-owned group-commit lane for fused approval decision and claim.</summary>
    protected virtual GroupCommitLane<FusedApprovalClaimRequest, FusedWaitClaimResult>? FusedApprovalClaimLane => null;

    /// <summary>Gets the optional host-owned group-commit lane for parallel arm finish and inline join fold.</summary>
    protected virtual GroupCommitLane<FinishParallelArmRequest, FoldedParallelArmResult>? ParallelArmFoldLane => null;

    /// <summary>Creates a host-owned <see cref="GroupCommitLane{TIn, TOut}"/> bound to <c>deliver_signals_and_claim_batch_v1</c>.</summary>
    internal GroupCommitLane<FusedSignalClaimRequest, FusedWaitClaimResult> CreateFusedSignalClaimLane() =>
        new(
            this.ExecuteDeliverSignalAndClaimBatchAsync,
            maxBatchSize: 64,
            maxConcurrency: 2,
            minLinger: TimeSpan.Zero,
            maxLinger: TimeSpan.FromMicroseconds(150),
            lifetimeToken: this.LifetimeToken,
            isolateItemAsync: this.ExecuteSingleDeliverSignalAndClaimAsync,
            isItemFault: IsBatchIsolatableFault);

    /// <summary>Creates a host-owned <see cref="GroupCommitLane{TIn, TOut}"/> bound to <c>record_approvals_and_claim_batch_v1</c>.</summary>
    internal GroupCommitLane<FusedApprovalClaimRequest, FusedWaitClaimResult> CreateFusedApprovalClaimLane() =>
        new(
            this.ExecuteRecordApprovalAndClaimBatchAsync,
            maxBatchSize: 64,
            maxConcurrency: 2,
            minLinger: TimeSpan.Zero,
            maxLinger: TimeSpan.FromMicroseconds(150),
            lifetimeToken: this.LifetimeToken,
            isolateItemAsync: this.ExecuteSingleRecordApprovalAndClaimAsync,
            isItemFault: IsBatchIsolatableFault);

    /// <summary>Creates a host-owned <see cref="GroupCommitLane{TIn, TOut}"/> bound to <c>finish_parallel_arms_and_fold_joins_batch_v1</c>.</summary>
    internal GroupCommitLane<FinishParallelArmRequest, FoldedParallelArmResult> CreateParallelArmFoldLane() =>
        new(
            this.ExecuteFinishParallelArmBatchAsync,
            maxBatchSize: 64,
            maxConcurrency: 2,
            minLinger: TimeSpan.Zero,
            maxLinger: TimeSpan.FromMicroseconds(150),
            lifetimeToken: this.LifetimeToken,
            isolateItemAsync: this.ExecuteSingleFinishParallelArmAsync,
            isItemFault: IsBatchIsolatableFault);

    /// <summary>Delivers a late signal and grants the post-wait step lease in one SQL commit (coalesced when lane-backed).</summary>
    internal ValueTask<FusedWaitClaimResult> DeliverSignalAndClaimAsync(
        FusedSignalClaimRequest request,
        CancellationToken cancellationToken) =>
        this.FusedSignalClaimLane is { } lane
            ? lane.EnqueueAsync(request, cancellationToken)
            : this.ExecuteSingleDeliverSignalAndClaimAsync(request, cancellationToken);

    /// <summary>Records an approval decision and grants the post-wait step lease in one SQL commit (coalesced when lane-backed).</summary>
    internal ValueTask<FusedWaitClaimResult> RecordApprovalAndClaimAsync(
        FusedApprovalClaimRequest request,
        CancellationToken cancellationToken) =>
        this.FusedApprovalClaimLane is { } lane
            ? lane.EnqueueAsync(request, cancellationToken)
            : this.ExecuteSingleRecordApprovalAndClaimAsync(request, cancellationToken);

    /// <summary>
    /// Completes a parallel arm and, when it is the final arm on the same pool, transfers its pool slot
    /// directly to the parent join lease in the same transaction with zero <c>QueueKindRunReady</c> rows.
    /// </summary>
    internal ValueTask<FoldedParallelArmResult> FinishParallelArmAndFoldJoinAsync(
        FinishParallelArmRequest request,
        CancellationToken cancellationToken) =>
        this.ParallelArmFoldLane is { } lane
            ? lane.EnqueueAsync(request, cancellationToken)
            : this.ExecuteSingleFinishParallelArmAsync(request, cancellationToken);

    private static bool IsBatchIsolatableFault(Exception exception) =>
        exception is PostgresException { InvariantSeverity: "ERROR" } or BucketEpochFenceException;

    private async ValueTask<FusedWaitClaimResult> ExecuteSingleDeliverSignalAndClaimAsync(
        FusedSignalClaimRequest request,
        CancellationToken cancellationToken)
    {
        using var input = PooledArrayLease<FusedSignalClaimRequest>.Rent(1);
        using var output = PooledArrayLease<FusedWaitClaimResult>.Rent(1);
        input.Span[0] = request;
        var (poolCap, tenantCap) = this.ResolveFusedAllocationCaps(request.Pool, request.PoolCap, request.PerTenantCap);
        await this.ExecuteDeliverSignalSubBatchAsync(
            request.Pool, poolCap, tenantCap, input.Memory[..1], output.Memory[..1], cancellationToken);
        return output.Span[0];
    }

    private async ValueTask ExecuteDeliverSignalAndClaimBatchAsync(
        ReadOnlyMemory<FusedSignalClaimRequest> inputs,
        Memory<FusedWaitClaimResult> outputs,
        CancellationToken cancellationToken)
    {
        if (inputs.IsEmpty)
        {
            return;
        }

        if (this.AllSameSignalCaps(inputs.Span, out string pool, out int poolCap, out int tenantCap))
        {
            await this.ExecuteDeliverSignalSubBatchAsync(pool, poolCap, tenantCap, inputs, outputs, cancellationToken);
            return;
        }

        await this.ExecuteGroupedSignalSubBatchesAsync(inputs, outputs, cancellationToken);
    }

    private bool AllSameSignalCaps(
        ReadOnlySpan<FusedSignalClaimRequest> items,
        out string pool,
        out int poolCap,
        out int tenantCap)
    {
        pool = items[0].Pool;
        (poolCap, tenantCap) = this.ResolveFusedAllocationCaps(pool, items[0].PoolCap, items[0].PerTenantCap);
        for (int i = 1; i < items.Length; i++)
        {
            var caps = this.ResolveFusedAllocationCaps(items[i].Pool, items[i].PoolCap, items[i].PerTenantCap);
            if (!string.Equals(items[i].Pool, pool, StringComparison.Ordinal) || caps.PoolCap != poolCap || caps.TenantCap != tenantCap)
            {
                return false;
            }
        }

        return true;
    }

    private async ValueTask ExecuteGroupedSignalSubBatchesAsync(
        ReadOnlyMemory<FusedSignalClaimRequest> inputs,
        Memory<FusedWaitClaimResult> outputs,
        CancellationToken cancellationToken)
    {
        var groups = new Dictionary<(string Pool, int PoolCap, int TenantCap), List<int>>();
        for (int i = 0; i < inputs.Length; i++)
        {
            var req = inputs.Span[i];
            var (poolCap, tenantCap) = this.ResolveFusedAllocationCaps(req.Pool, req.PoolCap, req.PerTenantCap);
            AddGroupIndex(groups, (req.Pool, poolCap, tenantCap), i);
        }

        ulong committed = 0;
        try
        {
            foreach (var pair in groups)
            {
                await this.ExecuteIndexedSignalGroupAsync(pair.Key, pair.Value, inputs, outputs, cancellationToken);
                committed |= CommittedSlots(pair.Value);
            }
        }
        catch (Exception error) when (committed != 0 && error is not OutOfMemoryException)
        {
            throw new PartialBatchException(committed, error);
        }
    }

    private async ValueTask ExecuteIndexedSignalGroupAsync(
        (string Pool, int PoolCap, int TenantCap) key,
        List<int> indexes,
        ReadOnlyMemory<FusedSignalClaimRequest> inputs,
        Memory<FusedWaitClaimResult> outputs,
        CancellationToken cancellationToken)
    {
        using var subIn = PooledArrayLease<FusedSignalClaimRequest>.Rent(indexes.Count);
        using var subOut = PooledArrayLease<FusedWaitClaimResult>.Rent(indexes.Count);
        CopyIndexed(inputs.Span, indexes, subIn.Span);
        await this.ExecuteDeliverSignalSubBatchAsync(
            key.Pool, key.PoolCap, key.TenantCap, subIn.Memory[..indexes.Count], subOut.Memory[..indexes.Count], cancellationToken);
        ScatterIndexed(subOut.Span[..indexes.Count], indexes, outputs.Span);
    }

    private async ValueTask ExecuteDeliverSignalSubBatchAsync(
        string pool,
        int poolCap,
        int tenantCap,
        ReadOnlyMemory<FusedSignalClaimRequest> inputs,
        Memory<FusedWaitClaimResult> outputs,
        CancellationToken cancellationToken)
    {
        int count = inputs.Length;
        using var columns = PooledUnnestBatch.Open();
        using var ords = columns.Rent<int>(count);
        using var tenants = columns.Rent<string>(count);
        using var wfNames = columns.Rent<string>(count);
        using var wfVers = columns.Rent<int>(count);
        using var scopes = columns.Rent<string>(count);
        using var gens = columns.Rent<long>(count);
        using var revs = columns.Rent<int>(count);
        using var cursorIds = columns.Rent<Guid>(count);
        using var dedupIds = columns.Rent<string>(count);
        using var signalNames = columns.Rent<string>(count);
        using var schemas = columns.Rent<string>(count);
        using var shas = columns.Rent<string>(count);
        using var payloads = columns.Rent<string>(count);
        using var actors = columns.Rent<string?>(count);
        using var nextStatuses = columns.Rent<string>(count);
        using var nextNodes = columns.Rent<string?>(count);
        using var nextEffectScopes = columns.Rent<string?>(count);
        using var states = columns.Rent<string>(count);
        using var loops = columns.Rent<string>(count);
        using var staged = columns.Rent<string?>(count);
        using var nextInvocations = columns.Rent<Guid?>(count);
        using var nextWorks = columns.Rent<Guid?>(count);
        using var nextLeases = columns.Rent<Guid?>(count);
        using var grantLeases = columns.Rent<bool>(count);

        PopulateFusedSignalColumns(
            inputs.Span, ords.Span, tenants.Span, wfNames.Span, wfVers.Span, scopes.Span, gens.Span, revs.Span,
            cursorIds.Span, dedupIds.Span, signalNames.Span, schemas.Span, shas.Span, payloads.Span, actors.Span,
            nextStatuses.Span, nextNodes.Span, nextEffectScopes.Span, states.Span, loops.Span, staged.Span,
            nextInvocations.Span, nextWorks.Span, nextLeases.Span, grantLeases.Span);

        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(DeliverSignalsAndClaimBatchCallSql, connScope.Connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(this.ServiceSchema)
            .Text(pool)
            .Array(NpgsqlDbType.Integer, ords)
            .Array(NpgsqlDbType.Text, tenants)
            .Array(NpgsqlDbType.Text, wfNames)
            .Array(NpgsqlDbType.Integer, wfVers)
            .Array(NpgsqlDbType.Text, scopes)
            .Array(NpgsqlDbType.Bigint, gens)
            .Array(NpgsqlDbType.Integer, revs)
            .Array(NpgsqlDbType.Uuid, cursorIds)
            .Array(NpgsqlDbType.Text, dedupIds)
            .Array(NpgsqlDbType.Text, signalNames)
            .Array(NpgsqlDbType.Text, schemas)
            .Array(NpgsqlDbType.Text, shas)
            .Array(NpgsqlDbType.Text, payloads)
            .Array(NpgsqlDbType.Text, actors)
            .Array(NpgsqlDbType.Text, nextStatuses)
            .Array(NpgsqlDbType.Text, nextNodes)
            .Array(NpgsqlDbType.Text, nextEffectScopes)
            .Array(NpgsqlDbType.Text, states)
            .Array(NpgsqlDbType.Text, loops)
            .Array(NpgsqlDbType.Text, staged)
            .Array(NpgsqlDbType.Uuid, nextInvocations)
            .Array(NpgsqlDbType.Uuid, nextWorks)
            .Array(NpgsqlDbType.Uuid, nextLeases)
            .Array(NpgsqlDbType.Boolean, grantLeases)
            .Interval(this.StepLeaseDuration)
            .Int(poolCap)
            .Int(tenantCap)
            .Text(null)
            .BigInt(null);

        await using var call = await this.EnterFenceAsync(cancellationToken, tenants.Segment, scopes.Segment);
        await using var fenced = await call.ReadFunctionAsync(cmd, cancellationToken);
        await this.ReadFusedWaitClaimBatchAsync(fenced.Reader, outputs, cancellationToken);
    }

    private static void PopulateFusedSignalColumns(
        ReadOnlySpan<FusedSignalClaimRequest> items,
        Span<int> ords,
        Span<string> tenants,
        Span<string> wfNames,
        Span<int> wfVers,
        Span<string> scopes,
        Span<long> gens,
        Span<int> revs,
        Span<Guid> cursorIds,
        Span<string> dedupIds,
        Span<string> signalNames,
        Span<string> schemas,
        Span<string> shas,
        Span<string> payloads,
        Span<string?> actors,
        Span<string> nextStatuses,
        Span<string?> nextNodes,
        Span<string?> nextEffectScopes,
        Span<string> states,
        Span<string> loops,
        Span<string?> staged,
        Span<Guid?> nextInvocations,
        Span<Guid?> nextWorks,
        Span<Guid?> nextLeases,
        Span<bool> grantLeases)
    {
        for (int i = 0; i < items.Length; i++)
        {
            var r = items[i];
            ords[i] = i;
            tenants[i] = r.Run.Tenant;
            wfNames[i] = r.Run.WorkflowName;
            wfVers[i] = r.Run.WorkflowVersion;
            scopes[i] = r.Run.Scope;
            gens[i] = r.ExpectedGeneration;
            revs[i] = r.ExpectedRevision;
            cursorIds[i] = r.CursorId;
            dedupIds[i] = r.DeduplicationId;
            signalNames[i] = r.SignalName;
            schemas[i] = r.PayloadSchema;
            shas[i] = r.PayloadSha256;
            payloads[i] = r.PayloadJson;
            actors[i] = r.Actor;
            nextStatuses[i] = r.NextStatus;
            nextNodes[i] = r.NextNode;
            nextEffectScopes[i] = r.NextEffectScope;
            states[i] = r.StateJson;
            loops[i] = r.LoopsJson;
            staged[i] = r.StagedJson;
            nextInvocations[i] = r.NextInvocationId;
            nextWorks[i] = r.NextWorkId;
            nextLeases[i] = r.NextLeaseId;
            grantLeases[i] = r.GrantLease;
        }
    }

    private async ValueTask<FusedWaitClaimResult> ExecuteSingleRecordApprovalAndClaimAsync(
        FusedApprovalClaimRequest request,
        CancellationToken cancellationToken)
    {
        using var input = PooledArrayLease<FusedApprovalClaimRequest>.Rent(1);
        using var output = PooledArrayLease<FusedWaitClaimResult>.Rent(1);
        input.Span[0] = request;
        var (poolCap, tenantCap) = this.ResolveFusedAllocationCaps(request.Pool, request.PoolCap, request.PerTenantCap);
        await this.ExecuteRecordApprovalSubBatchAsync(
            request.Pool, poolCap, tenantCap, input.Memory[..1], output.Memory[..1], cancellationToken);
        return output.Span[0];
    }

    private async ValueTask ExecuteRecordApprovalAndClaimBatchAsync(
        ReadOnlyMemory<FusedApprovalClaimRequest> inputs,
        Memory<FusedWaitClaimResult> outputs,
        CancellationToken cancellationToken)
    {
        if (inputs.IsEmpty)
        {
            return;
        }

        if (this.AllSameApprovalCaps(inputs.Span, out string pool, out int poolCap, out int tenantCap))
        {
            await this.ExecuteRecordApprovalSubBatchAsync(pool, poolCap, tenantCap, inputs, outputs, cancellationToken);
            return;
        }

        await this.ExecuteGroupedApprovalSubBatchesAsync(inputs, outputs, cancellationToken);
    }

    private bool AllSameApprovalCaps(
        ReadOnlySpan<FusedApprovalClaimRequest> items,
        out string pool,
        out int poolCap,
        out int tenantCap)
    {
        pool = items[0].Pool;
        (poolCap, tenantCap) = this.ResolveFusedAllocationCaps(pool, items[0].PoolCap, items[0].PerTenantCap);
        for (int i = 1; i < items.Length; i++)
        {
            var caps = this.ResolveFusedAllocationCaps(items[i].Pool, items[i].PoolCap, items[i].PerTenantCap);
            if (!string.Equals(items[i].Pool, pool, StringComparison.Ordinal) || caps.PoolCap != poolCap || caps.TenantCap != tenantCap)
            {
                return false;
            }
        }

        return true;
    }

    private async ValueTask ExecuteGroupedApprovalSubBatchesAsync(
        ReadOnlyMemory<FusedApprovalClaimRequest> inputs,
        Memory<FusedWaitClaimResult> outputs,
        CancellationToken cancellationToken)
    {
        var groups = new Dictionary<(string Pool, int PoolCap, int TenantCap), List<int>>();
        for (int i = 0; i < inputs.Length; i++)
        {
            var req = inputs.Span[i];
            var (poolCap, tenantCap) = this.ResolveFusedAllocationCaps(req.Pool, req.PoolCap, req.PerTenantCap);
            AddGroupIndex(groups, (req.Pool, poolCap, tenantCap), i);
        }

        ulong committed = 0;
        try
        {
            foreach (var pair in groups)
            {
                await this.ExecuteIndexedApprovalGroupAsync(pair.Key, pair.Value, inputs, outputs, cancellationToken);
                committed |= CommittedSlots(pair.Value);
            }
        }
        catch (Exception error) when (committed != 0 && error is not OutOfMemoryException)
        {
            throw new PartialBatchException(committed, error);
        }
    }

    private async ValueTask ExecuteIndexedApprovalGroupAsync(
        (string Pool, int PoolCap, int TenantCap) key,
        List<int> indexes,
        ReadOnlyMemory<FusedApprovalClaimRequest> inputs,
        Memory<FusedWaitClaimResult> outputs,
        CancellationToken cancellationToken)
    {
        using var subIn = PooledArrayLease<FusedApprovalClaimRequest>.Rent(indexes.Count);
        using var subOut = PooledArrayLease<FusedWaitClaimResult>.Rent(indexes.Count);
        CopyIndexed(inputs.Span, indexes, subIn.Span);
        await this.ExecuteRecordApprovalSubBatchAsync(
            key.Pool, key.PoolCap, key.TenantCap, subIn.Memory[..indexes.Count], subOut.Memory[..indexes.Count], cancellationToken);
        ScatterIndexed(subOut.Span[..indexes.Count], indexes, outputs.Span);
    }

    private async ValueTask ExecuteRecordApprovalSubBatchAsync(
        string pool,
        int poolCap,
        int tenantCap,
        ReadOnlyMemory<FusedApprovalClaimRequest> inputs,
        Memory<FusedWaitClaimResult> outputs,
        CancellationToken cancellationToken)
    {
        int count = inputs.Length;
        using var columns = PooledUnnestBatch.Open();
        using var ords = columns.Rent<int>(count);
        using var tenants = columns.Rent<string>(count);
        using var wfNames = columns.Rent<string>(count);
        using var wfVers = columns.Rent<int>(count);
        using var scopes = columns.Rent<string>(count);
        using var gens = columns.Rent<long>(count);
        using var revs = columns.Rent<int>(count);
        using var approvalIds = columns.Rent<Guid>(count);
        using var decisionIds = columns.Rent<Guid>(count);
        using var decisionStatuses = columns.Rent<string>(count);
        using var actors = columns.Rent<string?>(count);
        using var reasons = columns.Rent<string?>(count);
        using var nextStatuses = columns.Rent<string>(count);
        using var nextNodes = columns.Rent<string?>(count);
        using var nextEffectScopes = columns.Rent<string?>(count);
        using var states = columns.Rent<string>(count);
        using var loops = columns.Rent<string>(count);
        using var staged = columns.Rent<string?>(count);
        using var nextInvocations = columns.Rent<Guid?>(count);
        using var nextWorks = columns.Rent<Guid?>(count);
        using var nextLeases = columns.Rent<Guid?>(count);
        using var grantLeases = columns.Rent<bool>(count);

        PopulateFusedApprovalColumns(
            inputs.Span, ords.Span, tenants.Span, wfNames.Span, wfVers.Span, scopes.Span, gens.Span, revs.Span,
            approvalIds.Span, decisionIds.Span, decisionStatuses.Span, actors.Span, reasons.Span, nextStatuses.Span,
            nextNodes.Span, nextEffectScopes.Span, states.Span, loops.Span, staged.Span, nextInvocations.Span,
            nextWorks.Span, nextLeases.Span, grantLeases.Span);

        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(RecordApprovalsAndClaimBatchCallSql, connScope.Connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(pool)
            .Array(NpgsqlDbType.Integer, ords)
            .Array(NpgsqlDbType.Text, tenants)
            .Array(NpgsqlDbType.Text, wfNames)
            .Array(NpgsqlDbType.Integer, wfVers)
            .Array(NpgsqlDbType.Text, scopes)
            .Array(NpgsqlDbType.Bigint, gens)
            .Array(NpgsqlDbType.Integer, revs)
            .Array(NpgsqlDbType.Uuid, approvalIds)
            .Array(NpgsqlDbType.Uuid, decisionIds)
            .Array(NpgsqlDbType.Text, decisionStatuses)
            .Array(NpgsqlDbType.Text, actors)
            .Array(NpgsqlDbType.Text, reasons)
            .Array(NpgsqlDbType.Text, nextStatuses)
            .Array(NpgsqlDbType.Text, nextNodes)
            .Array(NpgsqlDbType.Text, nextEffectScopes)
            .Array(NpgsqlDbType.Text, states)
            .Array(NpgsqlDbType.Text, loops)
            .Array(NpgsqlDbType.Text, staged)
            .Array(NpgsqlDbType.Uuid, nextInvocations)
            .Array(NpgsqlDbType.Uuid, nextWorks)
            .Array(NpgsqlDbType.Uuid, nextLeases)
            .Array(NpgsqlDbType.Boolean, grantLeases)
            .Interval(this.StepLeaseDuration)
            .Int(poolCap)
            .Int(tenantCap)
            .Text(null)
            .BigInt(null);

        await using var call = await this.EnterFenceAsync(cancellationToken, tenants.Segment, scopes.Segment);
        await using var fenced = await call.ReadFunctionAsync(cmd, cancellationToken);
        await this.ReadFusedWaitClaimBatchAsync(fenced.Reader, outputs, cancellationToken);
    }

    private static void PopulateFusedApprovalColumns(
        ReadOnlySpan<FusedApprovalClaimRequest> items,
        Span<int> ords,
        Span<string> tenants,
        Span<string> wfNames,
        Span<int> wfVers,
        Span<string> scopes,
        Span<long> gens,
        Span<int> revs,
        Span<Guid> approvalIds,
        Span<Guid> decisionIds,
        Span<string> decisionStatuses,
        Span<string?> actors,
        Span<string?> reasons,
        Span<string> nextStatuses,
        Span<string?> nextNodes,
        Span<string?> nextEffectScopes,
        Span<string> states,
        Span<string> loops,
        Span<string?> staged,
        Span<Guid?> nextInvocations,
        Span<Guid?> nextWorks,
        Span<Guid?> nextLeases,
        Span<bool> grantLeases)
    {
        for (int i = 0; i < items.Length; i++)
        {
            var r = items[i];
            ords[i] = i;
            tenants[i] = r.Run.Tenant;
            wfNames[i] = r.Run.WorkflowName;
            wfVers[i] = r.Run.WorkflowVersion;
            scopes[i] = r.Run.Scope;
            gens[i] = r.ExpectedGeneration;
            revs[i] = r.ExpectedRevision;
            approvalIds[i] = r.ApprovalId;
            decisionIds[i] = r.DecisionId;
            decisionStatuses[i] = r.DecisionStatus;
            actors[i] = r.Actor;
            reasons[i] = r.Reason;
            nextStatuses[i] = r.NextStatus;
            nextNodes[i] = r.NextNode;
            nextEffectScopes[i] = r.NextEffectScope;
            states[i] = r.StateJson;
            loops[i] = r.LoopsJson;
            staged[i] = r.StagedJson;
            nextInvocations[i] = r.NextInvocationId;
            nextWorks[i] = r.NextWorkId;
            nextLeases[i] = r.NextLeaseId;
            grantLeases[i] = r.GrantLease;
        }
    }

    private async ValueTask ReadFusedWaitClaimBatchAsync(
        NpgsqlDataReader reader,
        Memory<FusedWaitClaimResult> outputs,
        CancellationToken cancellationToken)
    {
        outputs.Span.Fill(new FusedWaitClaimResult(WaitInputCode.NotFound, 0, DateTimeOffset.MinValue, null, false));
        while (await reader.ReadAsync(cancellationToken))
        {
            var row = PgRowReader.Over(reader);
            int ord = row.Int32(0);
            DateTimeOffset now = row.DateTimeOffset(3);
            this.ObserveDatabaseTime(now);
            outputs.Span[ord] = new FusedWaitClaimResult(
                (WaitInputCode)row.Int16(1),
                row.Int32(2),
                now,
                row.DateTimeOffsetOrNull(4),
                row.Boolean(5));
        }
    }

    private async ValueTask<FoldedParallelArmResult> ExecuteSingleFinishParallelArmAsync(
        FinishParallelArmRequest request,
        CancellationToken cancellationToken)
    {
        using var input = PooledArrayLease<FinishParallelArmRequest>.Rent(1);
        using var output = PooledArrayLease<FoldedParallelArmResult>.Rent(1);
        input.Span[0] = request;
        await this.ExecuteFinishParallelArmSubBatchAsync(request.Pool, input.Memory[..1], output.Memory[..1], cancellationToken);
        return output.Span[0];
    }

    private async ValueTask ExecuteFinishParallelArmBatchAsync(
        ReadOnlyMemory<FinishParallelArmRequest> inputs,
        Memory<FoldedParallelArmResult> outputs,
        CancellationToken cancellationToken)
    {
        if (inputs.IsEmpty)
        {
            return;
        }

        if (AllSameParallelPool(inputs.Span, out string pool))
        {
            await this.ExecuteFinishParallelArmSubBatchAsync(pool, inputs, outputs, cancellationToken);
            return;
        }

        await this.ExecuteGroupedParallelSubBatchesAsync(inputs, outputs, cancellationToken);
    }

    private static bool AllSameParallelPool(ReadOnlySpan<FinishParallelArmRequest> items, out string pool)
    {
        pool = items[0].Pool;
        for (int i = 1; i < items.Length; i++)
        {
            if (!string.Equals(items[i].Pool, pool, StringComparison.Ordinal))
            {
                return false;
            }
        }

        return true;
    }

    private async ValueTask ExecuteGroupedParallelSubBatchesAsync(
        ReadOnlyMemory<FinishParallelArmRequest> inputs,
        Memory<FoldedParallelArmResult> outputs,
        CancellationToken cancellationToken)
    {
        var groups = new Dictionary<string, List<int>>(StringComparer.Ordinal);
        for (int i = 0; i < inputs.Length; i++)
        {
            AddGroupIndex(groups, inputs.Span[i].Pool, i);
        }

        ulong committed = 0;
        try
        {
            foreach (var pair in groups)
            {
                await this.ExecuteIndexedParallelGroupAsync(pair.Key, pair.Value, inputs, outputs, cancellationToken);
                committed |= CommittedSlots(pair.Value);
            }
        }
        catch (Exception error) when (committed != 0 && error is not OutOfMemoryException)
        {
            throw new PartialBatchException(committed, error);
        }
    }

    private async ValueTask ExecuteIndexedParallelGroupAsync(
        string pool,
        List<int> indexes,
        ReadOnlyMemory<FinishParallelArmRequest> inputs,
        Memory<FoldedParallelArmResult> outputs,
        CancellationToken cancellationToken)
    {
        using var subIn = PooledArrayLease<FinishParallelArmRequest>.Rent(indexes.Count);
        using var subOut = PooledArrayLease<FoldedParallelArmResult>.Rent(indexes.Count);
        CopyIndexed(inputs.Span, indexes, subIn.Span);
        await this.ExecuteFinishParallelArmSubBatchAsync(pool, subIn.Memory[..indexes.Count], subOut.Memory[..indexes.Count], cancellationToken);
        ScatterIndexed(subOut.Span[..indexes.Count], indexes, outputs.Span);
    }

    private async ValueTask ExecuteFinishParallelArmSubBatchAsync(
        string pool,
        ReadOnlyMemory<FinishParallelArmRequest> inputs,
        Memory<FoldedParallelArmResult> outputs,
        CancellationToken cancellationToken)
    {
        int count = inputs.Length;
        using var columns = PooledUnnestBatch.Open();
        using var ords = columns.Rent<int>(count);
        using var tenants = columns.Rent<string>(count);
        using var wfNames = columns.Rent<string>(count);
        using var wfVers = columns.Rent<int>(count);
        using var scopes = columns.Rent<string>(count);
        using var gens = columns.Rent<long>(count);
        using var revs = columns.Rent<int>(count);
        using var armWorkIds = columns.Rent<Guid>(count);
        using var armLeaseIds = columns.Rent<Guid>(count);
        using var armStatuses = columns.Rent<string>(count);
        using var armStates = columns.Rent<string>(count);
        using var armLoops = columns.Rent<string>(count);
        using var barrierIds = columns.Rent<Guid>(count);
        using var armIndexes = columns.Rent<int>(count);
        using var parentWorkIds = columns.Rent<Guid>(count);
        using var parentLeaseIds = columns.Rent<Guid>(count);

        PopulateFinishParallelColumns(
            inputs.Span, ords.Span, tenants.Span, wfNames.Span, wfVers.Span, scopes.Span, gens.Span, revs.Span,
            armWorkIds.Span, armLeaseIds.Span, armStatuses.Span, armStates.Span, armLoops.Span,
            barrierIds.Span, armIndexes.Span, parentWorkIds.Span, parentLeaseIds.Span);

        await using var connScope = await WorkflowConnectionScope.OpenAsync(this.DataSource, cancellationToken);
        await using var cmd = new NpgsqlCommand(FinishParallelArmsAndFoldJoinsBatchCallSql, connScope.Connection);
        PgParamBuilder.For(cmd.Parameters)
            .Text(pool)
            .Array(NpgsqlDbType.Integer, ords)
            .Array(NpgsqlDbType.Text, tenants)
            .Array(NpgsqlDbType.Text, wfNames)
            .Array(NpgsqlDbType.Integer, wfVers)
            .Array(NpgsqlDbType.Text, scopes)
            .Array(NpgsqlDbType.Bigint, gens)
            .Array(NpgsqlDbType.Integer, revs)
            .Array(NpgsqlDbType.Uuid, armWorkIds)
            .Array(NpgsqlDbType.Uuid, armLeaseIds)
            .Array(NpgsqlDbType.Text, armStatuses)
            .Array(NpgsqlDbType.Text, armStates)
            .Array(NpgsqlDbType.Text, armLoops)
            .Array(NpgsqlDbType.Uuid, barrierIds)
            .Array(NpgsqlDbType.Integer, armIndexes)
            .Array(NpgsqlDbType.Uuid, parentWorkIds)
            .Array(NpgsqlDbType.Uuid, parentLeaseIds)
            .Interval(this.StepLeaseDuration)
            .Text(null)
            .BigInt(null);

        await using var call = await this.EnterFenceAsync(cancellationToken, tenants.Segment, scopes.Segment);
        await using var fenced = await call.ReadFunctionAsync(cmd, cancellationToken);
        await ReadFinishParallelBatchAsync(fenced.Reader, outputs, cancellationToken);
    }

    private static void PopulateFinishParallelColumns(
        ReadOnlySpan<FinishParallelArmRequest> items,
        Span<int> ords,
        Span<string> tenants,
        Span<string> wfNames,
        Span<int> wfVers,
        Span<string> scopes,
        Span<long> gens,
        Span<int> revs,
        Span<Guid> armWorkIds,
        Span<Guid> armLeaseIds,
        Span<string> armStatuses,
        Span<string> armStates,
        Span<string> armLoops,
        Span<Guid> barrierIds,
        Span<int> armIndexes,
        Span<Guid> parentWorkIds,
        Span<Guid> parentLeaseIds)
    {
        for (int i = 0; i < items.Length; i++)
        {
            var r = items[i];
            ords[i] = i;
            tenants[i] = r.ArmRun.Tenant;
            wfNames[i] = r.ArmRun.WorkflowName;
            wfVers[i] = r.ArmRun.WorkflowVersion;
            scopes[i] = r.ArmRun.Scope;
            gens[i] = r.ExpectedGeneration;
            revs[i] = r.ExpectedRevision;
            armWorkIds[i] = r.ArmWorkId;
            armLeaseIds[i] = r.ArmLeaseId;
            armStatuses[i] = r.ArmStatus;
            armStates[i] = r.ArmStateJson;
            armLoops[i] = r.ArmLoopsJson;
            barrierIds[i] = r.BarrierId;
            armIndexes[i] = r.ArmIndex;
            parentWorkIds[i] = r.ParentWorkId;
            parentLeaseIds[i] = r.ParentLeaseId;
        }
    }

    private static async ValueTask ReadFinishParallelBatchAsync(
        NpgsqlDataReader reader,
        Memory<FoldedParallelArmResult> outputs,
        CancellationToken cancellationToken)
    {
        int count = outputs.Length;
        var emptyResult = new FoldedParallelArmResult(false, false, null, null, null, null, null, null, null, null, null, null, null, null);
        outputs.Span.Fill(emptyResult);
        List<FoldedParallelArmOutcome>?[]? armsByOrd = null;
        while (await reader.ReadAsync(cancellationToken))
        {
            var row = PgRowReader.Over(reader);
            short kind = row.Int16(0);
            int ord = row.Int32(1);
            if (kind == FoldedParallelRowKindHeader)
            {
                outputs.Span[ord] = ReadFoldedParallelHeader(row);
                continue;
            }

            if (kind != FoldedParallelRowKindArm)
            {
                continue;
            }

            armsByOrd ??= new List<FoldedParallelArmOutcome>?[count];
            var list = armsByOrd[ord] ??= [];
            list.Add(new FoldedParallelArmOutcome(
                row.Int32(15),
                row.String(16),
                row.Int32(17),
                row.String(18)));
        }

        AttachFoldedParallelArms(outputs.Span, armsByOrd);
    }

    private static FoldedParallelArmResult ReadFoldedParallelHeader(PgRowReader row) =>
        new(
            row.Boolean(2),
            row.Boolean(3),
            row.GuidOrNull(4),
            row.StringOrNull(5),
            row.StringOrNull(6),
            row.Int32OrNull(7),
            row.StringOrNull(8),
            row.Int64OrNull(9),
            row.Int32OrNull(10),
            row.StringOrNull(11),
            row.StringOrNull(12),
            row.StringOrNull(13),
            row.DateTimeOffsetOrNull(14),
            null);

    private static void AttachFoldedParallelArms(
        Span<FoldedParallelArmResult> outputs,
        List<FoldedParallelArmOutcome>?[]? armsByOrd)
    {
        if (armsByOrd is null)
        {
            return;
        }

        for (int i = 0; i < armsByOrd.Length; i++)
        {
            if (armsByOrd[i] is { } arms)
            {
                outputs[i] = outputs[i] with { ArmOutcomes = arms };
            }
        }
    }

    private static ulong CommittedSlots(List<int> indexes)
    {
        ulong mask = 0;
        foreach (int index in indexes)
        {
            mask |= 1UL << index;
        }

        return mask;
    }

    private static void AddGroupIndex<TKey>(Dictionary<TKey, List<int>> groups, TKey key, int index)
        where TKey : notnull
    {
        if (!groups.TryGetValue(key, out var list))
        {
            list = [];
            groups[key] = list;
        }

        list.Add(index);
    }

    private static void CopyIndexed<T>(ReadOnlySpan<T> source, List<int> indexes, Span<T> destination)
    {
        for (int i = 0; i < indexes.Count; i++)
        {
            destination[i] = source[indexes[i]];
        }
    }

    private static void ScatterIndexed<T>(ReadOnlySpan<T> source, List<int> indexes, Span<T> destination)
    {
        for (int i = 0; i < indexes.Count; i++)
        {
            destination[indexes[i]] = source[i];
        }
    }

    /// <summary>Parameters for lock-free caller-transaction run admission (<c>PG010</c>).</summary>
    internal sealed record CallerTxRunRequest(
        string Pool,
        RunKey Run,
        Guid RunId,
        string DeploymentId,
        string GraphDigest,
        short Format,
        string Status,
        string? NextNode,
        string? OperationKey,
        string? EffectScope,
        string StateJson,
        string LoopsJson,
        string? StagedJson,
        string? OriginJson,
        Guid InvocationId,
        KernelSideRecord? Emission = null,
        string? InitialStateJson = null);

    /// <summary>Result of lock-free caller-transaction run admission.</summary>
    internal readonly record struct CallerTxRunResult(bool Admitted, Guid? RunId, DateTimeOffset StartedAt);

    /// <summary>
    /// Enqueues a new workflow run inside a caller-owned <see cref="NpgsqlTransaction"/> without locking
    /// shared allocator pool or pending-count rows (<c>PG010</c>).
    /// </summary>
    internal async Task<CallerTxRunResult> EnqueueCallerTxRunAsync(
        NpgsqlTransaction callerTransaction,
        CallerTxRunRequest request,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(callerTransaction);
        await using var cmd = new NpgsqlCommand(EnqueueCallerTxRunCallSql, callerTransaction.Connection, callerTransaction);
        PgParamBuilder.For(cmd.Parameters)
            .Text(this.ServiceSchema)
            .Text(request.Pool)
            .Text(request.Run.Tenant)
            .Text(request.Run.WorkflowName)
            .Int(request.Run.WorkflowVersion)
            .Text(request.Run.Scope)
            .Uuid(request.RunId)
            .Text(request.DeploymentId)
            .Text(request.GraphDigest)
            .SmallInt(request.Format)
            .Text(request.Status)
            .Text(request.NextNode)
            .Text(request.OperationKey)
            .Text(request.EffectScope)
            .Text(request.StateJson)
            .Text(request.LoopsJson)
            .Text(request.StagedJson)
            .Text(request.OriginJson)
            .Uuid(request.InvocationId)
            .Bool(this.PrefixGenerationScope)
            .Uuid(request.Emission?.Uuid1)
            .Text(request.Emission?.Text1)
            .Text(request.Emission?.Text2)
            .Int(request.Emission?.Int)
            .Text(request.Emission?.Text3)
            .Text(request.Emission?.Text4)
            .Text(request.Emission?.Text5)
            .Text(request.InitialStateJson);

        await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);
        if (!await reader.ReadAsync(cancellationToken))
        {
            return new CallerTxRunResult(false, null, DateTimeOffset.MinValue);
        }

        var row = PgRowReader.Over(reader);
        return new CallerTxRunResult(row.Boolean(0), row.GuidOrNull(1), row.DateTimeOffset(2));
    }

    private (int PoolCap, int TenantCap) ResolveFusedAllocationCaps(string pool, int requestedPoolCap, int requestedTenantCap)
    {
        if (requestedPoolCap > 0 && requestedTenantCap > 0)
        {
            return (requestedPoolCap, requestedTenantCap);
        }

        if (this.TryGetRegisteredPoolLimits(pool, out _, out var registered))
        {
            return (registered.Pool, registered.PerTenant);
        }

        if (this.DefaultAllocationLimits is { } defaults)
        {
            return (defaults.Pool, defaults.PerTenant);
        }

        return (int.MaxValue, int.MaxValue);
    }
}
